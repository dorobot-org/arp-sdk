"""Client side of discovery: find robots without being told where they are.

Queries the queryables *and* subscribes for updates. Either alone leaves a race:
a query only sees what already exists, a subscription only sees what happens
next, and a client that starts while a robot is announcing needs both.
"""

from __future__ import annotations

import json
import logging
import threading
import time
from typing import Any, Optional

from arp_sdk.discovery.descriptors import PresenceDescriptor
from arp_sdk.discovery.keys import (
    robot_id_from_presence_key,
    robot_presence_pattern,
)

logger = logging.getLogger(__name__)


class DuplicateRobotsError(RuntimeError):
    """More than one logical robot answered (v1.3 §15.5).

    Not a warning. Choosing one of two robots means commanding a robot the
    caller did not choose, so discovery fails closed and asks for an explicit
    ``robot_id``.
    """

    def __init__(self, robot_ids) -> None:
        self.robot_ids = sorted(robot_ids)
        super().__init__(
            f"{len(self.robot_ids)} logical robots discovered: {self.robot_ids}. "
            "Refusing to choose; pass an explicit robot_id."
        )


class NoRobotsFoundError(TimeoutError):
    """Nothing answered before the deadline, with diagnostics attached."""

    def __init__(self, timeout_s: float, diagnostics: dict) -> None:
        self.diagnostics = diagnostics
        super().__init__(
            f"no robot discovered within {timeout_s}s. {diagnostics.get('hint', '')}"
        )


class DiscoveryBrowser:
    """Maintains a live view of which robots are reachable."""

    def __init__(self, *, config: Any = None, session: Any = None) -> None:
        self._config = config
        self._session = session
        self._own_session = session is None
        self._lock = threading.Lock()
        self._robots: dict[str, PresenceDescriptor] = {}
        self._departed: set = set()
        self._evictions: list = []
        self._subs: list = []

    def __enter__(self) -> "DiscoveryBrowser":
        self.start()
        return self

    def __exit__(self, *exc) -> None:
        self.close()

    def start(self) -> None:
        import zenoh
        from arp_sdk.discovery.announcer import scout_config
        if self._session is None:
            self._session = zenoh.open(self._config if self._config is not None
                                       else scout_config())
        pattern = robot_presence_pattern()
        self._subs.append(self._session.declare_subscriber(pattern, self._on_presence))
        self._subs.append(
            self._session.liveliness().declare_subscriber(pattern, self._on_liveliness))
        self._query_once(pattern)

    # ---- ingest ----

    def _query_once(self, pattern: str, timeout_s: float = 1.0) -> None:
        """Ask what already exists. This is what serves a late joiner."""
        try:
            replies = self._session.get(pattern, timeout=timeout_s)
        except TypeError:      # older bindings take no timeout kwarg
            replies = self._session.get(pattern)
        for reply in replies:
            sample = getattr(reply, "ok", None) or getattr(reply, "result", None)
            if sample is None:
                continue
            self._ingest(sample)

    def _on_presence(self, sample) -> None:
        self._ingest(sample)

    def _ingest(self, sample) -> None:
        try:
            payload = bytes(sample.payload).decode("utf-8")
            descriptor = PresenceDescriptor.from_wire(json.loads(payload))
        except Exception:
            logger.debug("undecodable presence sample", exc_info=True)
            return
        with self._lock:
            previous = self._robots.get(descriptor.robot_id)
            if previous is not None and previous.boot_id != descriptor.boot_id:
                # §15.5: a new boot_id means the process restarted. Replace the
                # instance rather than keeping both; a stale entry would route
                # calls to a runtime that no longer exists.
                self._evictions.append((descriptor.robot_id, previous.boot_id,
                                        descriptor.boot_id))
                logger.info("evicting stale instance of %s (boot_id %s -> %s)",
                            descriptor.robot_id, previous.boot_id, descriptor.boot_id)
            self._robots[descriptor.robot_id] = descriptor
            self._departed.discard(descriptor.robot_id)

    def _on_liveliness(self, sample) -> None:
        kind = str(getattr(sample, "kind", "")).upper()
        robot_id = robot_id_from_presence_key(str(sample.key_expr))
        if robot_id is None:
            return
        if "DELETE" in kind:
            with self._lock:
                self._departed.add(robot_id)
                self._robots.pop(robot_id, None)
            logger.info("robot %s departed (liveliness lost)", robot_id)

    # ---- query ----

    def robots(self) -> list:
        with self._lock:
            return sorted(self._robots)

    def presence(self, robot_id: str) -> Optional[PresenceDescriptor]:
        with self._lock:
            return self._robots.get(robot_id)

    def evictions(self) -> list:
        with self._lock:
            return list(self._evictions)

    def departed(self) -> set:
        with self._lock:
            return set(self._departed)

    def wait_for_single_robot(self, timeout_s: float = 5.0) -> str:
        """Block until exactly one robot is discovered, then return its id.

        Fails closed on more than one (§15.5). Waits the full timeout before
        concluding singularity, so a second robot that is merely slower to
        answer is not silently ignored -- returning early would make the
        outcome depend on announcement order.
        """
        deadline = time.monotonic() + float(timeout_s)
        while time.monotonic() < deadline:
            time.sleep(0.05)
        found = self.robots()
        if len(found) == 1:
            return found[0]
        if len(found) > 1:
            raise DuplicateRobotsError(found)
        raise NoRobotsFoundError(timeout_s, self.diagnostics())

    # ---- diagnostics (v1.3 §15.9, programmatic; the CLI wraps this) ----

    def diagnostics(self) -> dict:
        found = self.robots()
        report = {
            "robots_found": found,
            "departed": sorted(self.departed()),
            "evictions": self.evictions(),
            "multicast_enabled": self._multicast_enabled(),
        }
        if not found:
            report["hint"] = (
                "No presence on the LAN. Check that the runtime is running, that "
                "multicast scouting is enabled on both ends, and that both are on "
                "the same interface; otherwise configure a fallback endpoint."
                if report["multicast_enabled"] else
                "Multicast scouting is disabled in this session's config, so "
                "nothing can be found by scouting. Configure a router or an "
                "explicit fallback endpoint."
            )
        elif len(found) > 1:
            report["hint"] = (
                f"{len(found)} logical robots answered ({found}). v1.3 §15.1 "
                "expects exactly one on a trusted LAN; pass an explicit robot_id."
            )
        return report

    def _multicast_enabled(self) -> bool:
        try:
            return "true" in str(self._config or "").lower() or self._config is None
        except Exception:
            return True

    def close(self) -> None:
        for sub in self._subs:
            try:
                sub.undeclare()
            except Exception:
                logger.debug("undeclare failed", exc_info=True)
        self._subs = []
        if self._own_session and self._session is not None:
            try:
                self._session.close()
            except Exception:
                logger.debug("zenoh session close failed", exc_info=True)
            finally:
                self._session = None
