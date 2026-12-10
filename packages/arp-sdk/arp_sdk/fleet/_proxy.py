"""Per-robot proxy.

Constructed by :class:`FleetClient`; holds a reference to the client
for shared zenoh session + subscriber state. The proxy is light --
it does not own resources, the client does. Invalid robot IDs raise
:class:`RobotNotFoundError` at construction (via the client's catalog
lookup), not on each call.
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Iterator, Optional

from arp_sdk.fleet._envelope import build_request_envelope
from arp_sdk.errors import VerbNotAdvertisedError
from arp_sdk.fleet._types import Capabilities

if TYPE_CHECKING:  # pragma: no cover -- type-checker only
    from arp_sdk.fleet._client import FleetClient


class RobotProxy:
    """Typed dispatch for a single robot in the fleet."""

    def __init__(self, client: "FleetClient", robot_id: str) -> None:
        self._client = client
        self._robot_id = robot_id

    @property
    def robot_id(self) -> str:
        return self._robot_id

    @property
    def capabilities(self) -> Capabilities:
        """Snapshot of the robot's most-recent capabilities advert."""
        return self._client._get_capabilities(self._robot_id)

    # ---- common verbs (spec §8.1) ----

    def get_capabilities(self) -> dict:
        """Spec §8.1.1 -- round-trip via the wire.

        NOT a local lookup; for the local-cached version use the
        :attr:`capabilities` property.
        """
        return self.invoke("robot.get_capabilities")

    def heartbeat(self) -> dict:
        """Spec §8.1.2 -- refresh the controller deadman."""
        return self.invoke("robot.heartbeat")

    def estop(self) -> dict:
        """Apply the vendor-defined emergency stop.

        Bypasses capability-advert validation, and MUST keep doing so.
        open-robot-stack v1.3 §8.2: capability discovery, advertisement
        freshness, provider selection and version negotiation must not gate
        stopping the robot. Validating here would raise
        :class:`RobotNotFoundError` during a late join, a provider restart, or
        any stale-catalog window -- exactly the moments an e-stop is most
        likely to be needed.

        SPEC-VENDOR-NODE-V2 defines no client-side conformance profile, so
        nothing upstream would catch a regression here; the ClientSuite in
        arp_sdk.conformance.suites.client does.
        """
        return self.invoke("robot.estop", validate=False)

    def release_control(self) -> dict:
        """Release the motion slot, applying the safe default if necessary.

        Bypasses validation for the same reason as :meth:`estop`: it is
        safety-directional, and a caller that cannot release control cannot
        bring the robot to its safe default.

        :meth:`heartbeat` deliberately still validates -- failing a heartbeat
        triggers safe-stop, so it is already fail-safe.
        """
        return self.invoke("robot.release_control", validate=False)

    # ---- generic verb dispatch ----

    def invoke(
        self,
        verb: str,
        *,
        cmd_token: Optional[str] = None,
        timeout_s: float = 5.0,
        validate: bool = True,
        **params,
    ) -> dict:
        """Send ``verb`` with ``params``; block until the response arrives.

        Returns ``response.data`` on success; raises
        :class:`RobotResponseError` on ``ok=False``.

        ``validate=True`` (default) checks the verb against the robot's
        capabilities advert and raises :class:`VerbNotAdvertisedError`
        if it is not there. Set ``validate=False`` to bypass (useful
        for testing).

        ``timeout_s`` -- wait for response. Raises
        :class:`FleetTimeoutError` on timeout. Note: spec §6.1 silent
        drop is treated as a timeout by this layer (no response means
        no response, by design).
        """
        if validate:
            caps = self.capabilities  # raises RobotNotFoundError if absent
            if not caps.has_verb(verb):
                raise VerbNotAdvertisedError(
                    f"{verb!r} not in {self._robot_id!r} capabilities "
                    f"(advertised: {sorted(caps.verb_names())})"
                )
        envelope = build_request_envelope(
            verb=verb,
            target=self._robot_id,
            params=params,
            cmd_token=cmd_token,
        )
        return self._client._send_and_wait(envelope, timeout_s=timeout_s)

    # ---- streams ----

    def subscribe_state(
        self, *, timeout_s: Optional[float] = None, stop=None
    ) -> Iterator[dict]:
        """Yield state envelopes (§7.3 wrap) for this robot as they arrive.

        Blocks while waiting; if ``timeout_s`` is given, stops yielding
        when the timeout elapses with no new envelope. Pass ``None``
        (default) to yield until the iterator is broken externally.
        """
        return self._client._subscribe_stream(
            self._robot_id, "state", timeout_s=timeout_s, stop=stop
        )

    def subscribe_safety_events(
        self, *, timeout_s: Optional[float] = None, stop=None
    ) -> Iterator[dict]:
        """Yield safety-event envelopes (§7.3, §11) as they arrive."""
        return self._client._subscribe_stream(
            self._robot_id, "safety_event", timeout_s=timeout_s, stop=stop
        )

    def __repr__(self) -> str:  # pragma: no cover -- trivial
        return f"RobotProxy({self._robot_id!r})"
