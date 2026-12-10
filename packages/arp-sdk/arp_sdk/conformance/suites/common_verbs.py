"""CommonVerbsSuite — verifies the four common verbs (SPEC-VENDOR-NODE-V1 §8.1).

Six assertions:
  - get_capabilities.returns_required_fields
  - heartbeat.returns_deadline_ms
  - heartbeat.idempotent
  - estop.returns_applied
  - estop.idempotent
  - release_control.noop_when_not_holder
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Any

from arp_sdk.conformance.runner import SuiteAssertion


_REQUIRED_CAPABILITIES_FIELDS = ("spec_version", "robot_id", "vendor", "model", "node_version", "commands")


class CommonVerbsSuite:
    name = "common_verbs"

    def run(self, transport: Any, target: str) -> list[SuiteAssertion]:
        return [
            self._check_get_capabilities(transport, target),
            self._check_heartbeat_returns_deadline(transport, target),
            self._check_heartbeat_idempotent(transport, target),
            # Controller exclusion runs BEFORE the e-stop assertions. V2 §10.3
            # makes e-stop terminal until an explicit vendor re-arm, so a node
            # that genuinely holds state refuses motion afterwards with
            # NOT_READY -- correctly. Ordering this after e-stop tested the
            # suite's luck rather than the node.
            self._check_controller_exclusion(transport, target),
            self._check_estop_returns_applied(transport, target),
            self._check_estop_idempotent(transport, target),
            self._check_release_control_noop(transport, target),
        ]

    # ---- assertions ----

    def _check_get_capabilities(self, transport, target) -> SuiteAssertion:
        response = transport.send(_request(target, "robot.get_capabilities"))
        if not response.get("ok"):
            return SuiteAssertion(
                "get_capabilities.returns_required_fields",
                False,
                f"non-OK response: code={response.get('code')!r} msg={response.get('msg')!r}",
            )
        data = response.get("data") or {}
        missing = [field for field in _REQUIRED_CAPABILITIES_FIELDS if field not in data]
        if missing:
            return SuiteAssertion(
                "get_capabilities.returns_required_fields",
                False,
                f"missing required fields: {missing}",
            )
        return SuiteAssertion("get_capabilities.returns_required_fields", True)

    def _check_heartbeat_returns_deadline(self, transport, target) -> SuiteAssertion:
        response = transport.send(_request(target, "robot.heartbeat"))
        if not response.get("ok"):
            return SuiteAssertion(
                "heartbeat.returns_deadline_ms",
                False,
                f"non-OK response: code={response.get('code')!r}",
            )
        data = response.get("data") or {}
        if "deadline_ms" not in data:
            return SuiteAssertion(
                "heartbeat.returns_deadline_ms",
                False,
                "missing required field: deadline_ms",
            )
        if not isinstance(data["deadline_ms"], int) or isinstance(data["deadline_ms"], bool):
            return SuiteAssertion(
                "heartbeat.returns_deadline_ms",
                False,
                f"deadline_ms must be int, got {type(data['deadline_ms']).__name__}",
            )
        return SuiteAssertion("heartbeat.returns_deadline_ms", True)

    def _check_heartbeat_idempotent(self, transport, target) -> SuiteAssertion:
        first = transport.send(_request(target, "robot.heartbeat"))
        second = transport.send(_request(target, "robot.heartbeat"))
        if not (first.get("ok") and second.get("ok")):
            return SuiteAssertion(
                "heartbeat.idempotent",
                False,
                f"first.ok={first.get('ok')!r}, second.ok={second.get('ok')!r}",
            )
        return SuiteAssertion("heartbeat.idempotent", True)

    def _check_controller_exclusion(self, transport, target) -> SuiteAssertion:
        """V2 §15.1-15.2: the motion slot is exclusive to one principal.

        The first accepted motion command claims the slot; a conflicting
        principal must receive CONTROLLER_BUSY rather than silently sharing
        control of a moving robot. This was the only §23.2 check group with no
        assertion behind it.

        Skipped rather than failed when the node advertises no motion verb: a
        sensor-only robot is legitimately unable to demonstrate exclusion, and
        failing it would make the suite unusable for conformant hardware.
        """
        name = "controller_exclusion.conflicting_principal_rejected"
        verb = self._motion_verb(transport, target)
        if verb is None:
            return SuiteAssertion(name, True, "skipped: node advertises no motion verb")

        first = transport.send(_request(target, verb, principal="conformance-a"))
        if not first.get("ok"):
            return SuiteAssertion(
                name, False,
                f"first motion command was refused: code={first.get('code')!r}",
            )
        second = transport.send(_request(target, verb, principal="conformance-b"))
        if second.get("ok"):
            return SuiteAssertion(
                name, False,
                "a second principal was granted motion while the slot was held",
            )
        if second.get("code") != "CONTROLLER_BUSY":
            return SuiteAssertion(
                name, False,
                f"expected CONTROLLER_BUSY, got {second.get('code')!r}",
            )
        # Leave the slot as we found it, so ordering between suites cannot
        # change the outcome of a later assertion.
        transport.send(_request(target, "robot.release_control", principal="conformance-a"))
        return SuiteAssertion(name, True)

    def _motion_verb(self, transport, target) -> str | None:
        """First advertised verb carrying a motion safety tier."""
        response = transport.send(_request(target, "robot.get_capabilities"))
        for command in (response.get("data") or {}).get("commands") or []:
            if command.get("safety_tier") in ("safe_motion", "full_actuation"):
                return command.get("verb")
        return None

    def _check_estop_returns_applied(self, transport, target) -> SuiteAssertion:
        response = transport.send(_request(target, "robot.estop"))
        if not response.get("ok"):
            return SuiteAssertion(
                "estop.returns_applied",
                False,
                f"non-OK response: code={response.get('code')!r}",
            )
        data = response.get("data") or {}
        if data.get("applied") is not True:
            return SuiteAssertion(
                "estop.returns_applied",
                False,
                f"expected data.applied=True, got {data.get('applied')!r}",
            )
        return SuiteAssertion("estop.returns_applied", True)

    def _check_estop_idempotent(self, transport, target) -> SuiteAssertion:
        first = transport.send(_request(target, "robot.estop"))
        second = transport.send(_request(target, "robot.estop"))
        if not (first.get("ok") and second.get("ok")):
            return SuiteAssertion(
                "estop.idempotent",
                False,
                f"first.ok={first.get('ok')!r}, second.ok={second.get('ok')!r}",
            )
        return SuiteAssertion("estop.idempotent", True)

    def _check_release_control_noop(self, transport, target) -> SuiteAssertion:
        response = transport.send(_request(target, "robot.release_control"))
        if not response.get("ok"):
            return SuiteAssertion(
                "release_control.noop_when_not_holder",
                False,
                f"non-OK response: code={response.get('code')!r}",
            )
        data = response.get("data") or {}
        if data.get("applied") is not True:
            return SuiteAssertion(
                "release_control.noop_when_not_holder",
                False,
                f"expected data.applied=True, got {data.get('applied')!r}",
            )
        return SuiteAssertion("release_control.noop_when_not_holder", True)


def _request(target: str, verb: str, *, principal: str | None = None,
             params: dict | None = None) -> dict[str, Any]:
    envelope: dict[str, Any] = {
        "envelope_version": "1.0",
        "spec_version": "1.0.0",
        "verb": verb,
        "target": target,
        "request_id": str(uuid.uuid4()),
        "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "auth": {},
        "params": params or {},
    }
    # V2 §9.1: principal is optional at the Core boundary but MUST be preserved
    # when present. Omit rather than send null so a node that keys on presence
    # sees the same envelope it would from a client that never authenticates.
    if principal is not None:
        envelope["principal"] = principal
    return envelope
