"""Runtime side of discovery: announce a robot so clients can find it.

Publishes presence, declares a **queryable** and holds a **liveliness token**.
All three, because each covers a case the others cannot:

- publish alone reaches only clients already listening (v1.3 §15.4: "one-time
  advertisements are insufficient");
- a queryable alone means a client learns nothing until it asks again;
- liveliness alone says a robot exists but not what it is.
"""

from __future__ import annotations

import json
import logging
import threading
from typing import Any, Optional

from arp_sdk.discovery.descriptors import PresenceDescriptor, ProviderDescriptor
from arp_sdk.discovery.keys import capability_key, host_presence_key, presence_key

logger = logging.getLogger(__name__)


def scout_config(*, multicast: bool = True, connect: Optional[list] = None) -> Any:
    """A Zenoh config that finds peers instead of being told where they are.

    The transport's default disables multicast and gossip, which is right for an
    endpoint-addressed session and wrong for discovery.
    """
    import zenoh
    settings: dict = {
        "scouting": {
            "multicast": {"enabled": bool(multicast)},
            "gossip": {"enabled": True},
        },
    }
    # Only set `connect` when the caller actually supplies endpoints. Writing
    # empty endpoint lists does not mean "use the defaults" -- it overrides
    # them, leaving the session unable to listen or connect, so scouting finds
    # peers that can never be reached.
    if connect:
        settings["connect"] = {"endpoints": list(connect)}
    return zenoh.Config.from_json5(json.dumps(settings))


class Announcer:
    """Announces one logical robot, optionally from several hosts."""

    def __init__(self, presence: PresenceDescriptor, *, config: Any = None,
                 session: Any = None) -> None:
        self._presence = presence
        self._config = config
        self._session = session
        self._own_session = session is None
        self._liveliness = None
        self._queryable = None
        self._providers: dict[str, ProviderDescriptor] = {}
        self._lock = threading.Lock()

    @property
    def presence(self) -> PresenceDescriptor:
        return self._presence

    def __enter__(self) -> "Announcer":
        self.start()
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def start(self) -> None:
        import zenoh
        if self._session is None:
            self._session = zenoh.open(self._config if self._config is not None
                                       else scout_config())
        key = presence_key(self._presence.robot_id)
        payload = json.dumps(self._presence.to_wire())

        # Queryable first: a client that queries between publish and declare
        # would otherwise get nothing back and conclude the robot is absent.
        self._queryable = self._session.declare_queryable(key, self._on_query)
        self._liveliness = self._session.liveliness().declare_token(key)
        self._session.put(key, payload)
        self._session.put(
            host_presence_key(self._presence.robot_id, self._presence.host_id),
            payload,
        )
        logger.debug("announced %s on %s", self._presence.robot_id, key)

    def _on_query(self, query) -> None:
        """Reply on *this robot's* key, never on the query's key expression.

        Discovery queries are wildcards (`.../robots/*/presence`). Replying
        with `query.key_expr` echoes the wildcard back, so every robot answers
        under one identical key and the client keeps a single reply -- making
        several robots look like one. That is the exact condition §15.5 says to
        fail closed on, silently inverted into a false selection.
        """
        try:
            query.reply(presence_key(self._presence.robot_id),
                        json.dumps(self._presence.to_wire()))
        except Exception:  # pragma: no cover - zenoh callback must not raise
            logger.exception("failed to reply to presence query")

    def add_provider(self, provider: ProviderDescriptor) -> None:
        """Advertise a provider's capabilities under this robot."""
        with self._lock:
            self._providers[provider.provider_id] = provider
        for capability in provider.capabilities:
            capability_id = capability.get("id") if isinstance(capability, dict) else capability
            self._session.put(
                capability_key(provider.robot_id, capability_id, provider.provider_id),
                json.dumps(provider.to_wire()),
            )

    def bump_epoch(self, provider_id: str) -> int:
        """Republish a provider under a new epoch, as a restart would.

        A consumer that caches resolution must re-resolve when this changes;
        §15.5 requires exactly that before the next invocation.
        """
        with self._lock:
            provider = self._providers[provider_id]
            provider.epoch += 1
        self.add_provider(provider)
        return provider.epoch

    def close(self) -> None:
        for handle in (self._queryable, self._liveliness):
            try:
                if handle is not None:
                    handle.undeclare()
            except Exception:
                logger.debug("undeclare failed", exc_info=True)
        self._queryable = self._liveliness = None
        if self._own_session and self._session is not None:
            try:
                self._session.close()
            except Exception:
                # zenoh raises ZError("close operation timed out") under
                # session churn. The tokens are already undeclared, so peers
                # see the departure either way; failing teardown here would
                # mask whatever the caller was actually doing.
                logger.debug("zenoh session close failed", exc_info=True)
            finally:
                self._session = None
