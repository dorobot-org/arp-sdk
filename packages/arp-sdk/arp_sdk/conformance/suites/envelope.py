"""EnvelopeSuite — verifies envelope-layer behaviour (SPEC-VENDOR-NODE-V2 §9).

Six assertions:
  - spec_major_mismatch_rejected
  - unknown_verb_rejected
  - target_mismatch_ignored
  - duplicate_request_id_deduplicated
  - invalid_params_rejected
  - version_coherence
"""

from __future__ import annotations

import time
import uuid
from datetime import datetime, timezone
from typing import Any

from arp_sdk.conformance.runner import SuiteAssertion


class EnvelopeSuite:
    name = "envelope"

    def run(self, transport: Any, target: str) -> list[SuiteAssertion]:
        return [
            self._check_spec_major_mismatch(transport, target),
            self._check_unknown_verb(transport, target),
            self._check_target_mismatch(transport, target),
            self._check_dedup(transport, target),
            self._check_invalid_params(transport, target),
            self._check_version_coherence(transport, target),
        ]

    def _check_version_coherence(self, transport: Any, target: str) -> SuiteAssertion:
        """A node must accept requests bearing the version it advertises.

        Revised after testing two independently developed V2 nodes. Both the
        AgiBot X2 and the Aegis Ultra advertise `spec_version: "2.0.0"` while
        emitting 1.x envelopes, and the Aegis node documents the stance
        explicitly: "the deployed wire is 1.x and this node is 2.x".

        That is not a defect, it is a reading V2 does not rule out. §6.1 says
        the umbrella version is not injected into *envelopes* and says nothing
        about the advert; §12.1 inherits `spec_version` from the V1 advert
        without saying what it becomes under V2. An earlier version of this
        check required advert and envelope majors to match, which would have
        failed both nodes for an ambiguity in the specification rather than a
        fault in the robot. See change-register item F8.

        What is unambiguous is the contradiction: a node that advertises a
        version it will not itself accept cannot be talked to by a client that
        believes its advert.
        """
        name = "envelope.version_coherence"
        response = transport.send(_request(target, "robot.get_capabilities"))
        advert = response.get("data") or {}
        advert_version = advert.get("spec_version")
        envelope_version = response.get("spec_version")
        if not advert_version or not envelope_version:
            return SuiteAssertion(
                name, False,
                f"missing spec_version (advert={advert_version!r} envelope={envelope_version!r})")

        # §6.1: the umbrella protocol_version is not injected into Core
        # envelopes. This part is stated plainly and stays enforced.
        for where, blob in (("advert", advert), ("envelope", response)):
            if "protocol_version" in blob:
                return SuiteAssertion(
                    name, False,
                    f"umbrella protocol_version present in the Core {where} (V2 §6.1)")

        # The real test: send a request bearing the node's own advertised
        # version. A node that refuses it contradicts its advert.
        echoed = transport.send(
            _request(target, "robot.heartbeat", spec_version=advert_version))
        if echoed.get("code") == "SPEC_MAJOR_MISMATCH":
            return SuiteAssertion(
                name, False,
                f"node advertises spec_version {advert_version!r} but rejects a "
                f"request carrying it with SPEC_MAJOR_MISMATCH; a client that "
                f"believes the advert cannot talk to this robot")
        return SuiteAssertion(name, True)

    def _check_spec_major_mismatch(self, transport: Any, target: str) -> SuiteAssertion:
        envelope = _request(target, "robot.heartbeat", spec_version="2.0.0")
        response = transport.send(envelope)
        if response.get("code") != "SPEC_MAJOR_MISMATCH":
            return SuiteAssertion(
                "envelope.spec_major_mismatch_rejected",
                False,
                f"expected code=SPEC_MAJOR_MISMATCH, got code={response.get('code')!r}",
            )
        return SuiteAssertion("envelope.spec_major_mismatch_rejected", True)

    def _check_unknown_verb(self, transport: Any, target: str) -> SuiteAssertion:
        envelope = _request(target, "definitely.not.a.real.verb")
        response = transport.send(envelope)
        if response.get("code") != "VERB_UNSUPPORTED":
            return SuiteAssertion(
                "envelope.unknown_verb_rejected",
                False,
                f"expected code=VERB_UNSUPPORTED, got code={response.get('code')!r}",
            )
        return SuiteAssertion("envelope.unknown_verb_rejected", True)

    def _check_target_mismatch(self, transport: Any, target: str) -> SuiteAssertion:
        foreign_target = f"NOT-{target}-{uuid.uuid4()}"
        envelope = _request(foreign_target, "robot.heartbeat")
        response = transport.send(envelope)
        code = response.get("code", "")
        # Per spec §6.1 + §9: response is either silently dropped (transport-dependent)
        # or returns ok=false with code=TARGET_MISMATCH. The handler MUST NOT have run.
        if response.get("ok"):
            return SuiteAssertion(
                "envelope.target_mismatch_ignored",
                False,
                f"expected ok=False (target mismatch); got ok=True",
            )
        if code != "TARGET_MISMATCH":
            return SuiteAssertion(
                "envelope.target_mismatch_ignored",
                False,
                f"expected code=TARGET_MISMATCH, got code={code!r}",
            )
        return SuiteAssertion("envelope.target_mismatch_ignored", True)

    def _check_dedup(self, transport: Any, target: str) -> SuiteAssertion:
        req_id = str(uuid.uuid4())
        envelope = _request(target, "robot.heartbeat", request_id=req_id)
        first = transport.send(envelope)
        # Sleep 2 ms between sends so the response `ts` would necessarily
        # differ without dedup. Without this delay, both sends can land in
        # the same millisecond and the equality check passes by coincidence,
        # masking nodes that have NO dedup at all.
        time.sleep(0.002)
        second = transport.send(envelope)
        # Dedup means second response is identical to first
        if first != second:
            return SuiteAssertion(
                "envelope.duplicate_request_id_deduplicated",
                False,
                f"duplicate request_id produced different responses; "
                f"first.data={first.get('data')!r}, second.data={second.get('data')!r}",
            )
        return SuiteAssertion("envelope.duplicate_request_id_deduplicated", True)

    def _check_invalid_params(self, transport: Any, target: str) -> SuiteAssertion:
        # Vendors expose `invalid_params_probe()` as a (verb, params) pair that
        # is GUARANTEED to fail param validation on their node. Fall back to
        # the fixture's vendor.test.echo (which requires params.field) when no
        # probe is provided — kept for backward compatibility with the
        # built-in fake conformant transport.
        probe = getattr(transport, "invalid_params_probe", None)
        if callable(probe):
            verb, params = probe()
        else:
            verb, params = ("vendor.test.echo", {})
        envelope = _request(target, verb, params=params)
        response = transport.send(envelope)
        code = response.get("code", "")
        if code != "INVALID_PARAMS":
            return SuiteAssertion(
                "envelope.invalid_params_rejected",
                False,
                f"expected code=INVALID_PARAMS, got code={code!r} (INTERNAL means the node "
                f"didn't validate params — it crashed instead; that is not spec-conformant)",
            )
        return SuiteAssertion("envelope.invalid_params_rejected", True)


def _request(
    target: str,
    verb: str,
    *,
    spec_version: str = "1.0.0",
    request_id: str | None = None,
    params: dict | None = None,
) -> dict[str, Any]:
    return {
        "envelope_version": "1.0",
        "spec_version": spec_version,
        "verb": verb,
        "target": target,
        "request_id": request_id or str(uuid.uuid4()),
        "ts": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "auth": {},
        "params": params if params is not None else {},
    }
