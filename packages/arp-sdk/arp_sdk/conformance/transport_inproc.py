"""In-process Transport implementation — for Phase 1 conformance testing.

Holds a registry of verb→handler callables and a per-stream message buffer.
Conforms to the Transport Protocol (see transport.py). Used by Phase 1A
suites to exercise vendor-node behavior without booting dora.

Phase 4 will add Zenoh and dora-daemon transports that implement the same
Protocol; suites won't need to change.
"""

from __future__ import annotations

import time
from collections import defaultdict
from datetime import datetime, timezone
from typing import Any, Callable, Iterator


Handler = Callable[[dict[str, Any], dict[str, Any]], dict[str, Any]]
"""Verb handler: (params, full_envelope) -> data dict."""


class VerbError(Exception):
    """Handler can raise this to return any structured error code from §18.

    Without it a handler could only produce INVALID_PARAMS or INTERNAL, and §18
    reserves INTERNAL for implementation defects -- so a node with no way to say
    CONTROLLER_BUSY would have to report a correct refusal as a bug.
    """

    def __init__(self, code: str, msg: str = "") -> None:
        super().__init__(msg or code)
        self.code = code
        self.msg = msg or code


class InvalidParamsError(VerbError):
    """Handler can raise this to signal a spec INVALID_PARAMS error.

    Raising this from a verb handler causes InProcessTransport to return
    code=INVALID_PARAMS rather than code=INTERNAL. This is the correct
    spec-conformant behaviour; contrast with raising an arbitrary exception
    (e.g. ValueError), which produces INTERNAL and will therefore fail the
    EnvelopeSuite.invalid_params_rejected assertion.
    """

    def __init__(self, msg: str = "") -> None:
        super().__init__("INVALID_PARAMS", msg)


class InProcessTransport:
    """Transport that dispatches in-process via registered handlers.

    Conforms to arp_sdk.conformance.transport.Transport (structural).
    """

    def __init__(self) -> None:
        self._handlers: dict[str, Handler] = {}
        self._streams: dict[str, list[dict[str, Any]]] = defaultdict(list)
        self._robot_id: str | None = None
        self._dedup_window_s: float | None = None
        self._dedup_cache: dict[str, tuple[float, dict]] = {}

    # ---- registration (test fixture API; not part of the Transport Protocol) ----

    def register_verb(self, verb: str, handler: Handler) -> None:
        """Register a handler for a verb. Last registration wins."""
        self._handlers[verb] = handler

    def register_robot_id(self, robot_id: str) -> None:
        """Enable target filtering: requests whose target != robot_id return TARGET_MISMATCH."""
        self._robot_id = robot_id

    def enable_request_id_dedup(self, window_s: float = 300.0) -> None:
        """Cache responses by request_id for `window_s` seconds (test convenience)."""
        self._dedup_window_s = window_s
        self._dedup_cache = {}

    def publish(self, stream: str, message: dict[str, Any]) -> None:
        """Append a message to a stream buffer; readable via subscribe()."""
        self._streams[stream].append(message)

    # ---- Transport Protocol ----

    def send(self, envelope: dict[str, Any]) -> dict[str, Any]:
        # 1. Target filtering (opt-in via register_robot_id)
        if self._robot_id is not None and envelope.get("target") != self._robot_id:
            return self._error(
                envelope,
                "TARGET_MISMATCH",
                f"envelope target {envelope.get('target')!r} does not match node {self._robot_id!r}",
            )

        # Spec_version major check is unconditional — it's a hard correctness
        # rule per spec §7.1, not opt-in behavior. Any conformant transport
        # MUST reject spec_version with major != 1.
        # 2. Spec_version major mismatch check
        spec_version = envelope.get("spec_version", "1.0.0")
        try:
            major = int(str(spec_version).split(".")[0])
        except (ValueError, AttributeError):
            major = -1
        if major != 1:
            return self._error(
                envelope,
                "SPEC_MAJOR_MISMATCH",
                f"spec_version {spec_version!r} is not compatible with 1.x.x",
            )

        # 3. Request_id deduplication (opt-in via enable_request_id_dedup)
        if self._dedup_window_s is not None:
            req_id = envelope.get("request_id", "")
            now = time.monotonic()
            # Purge expired entries
            self._dedup_cache = {
                k: (ts, resp)
                for k, (ts, resp) in self._dedup_cache.items()
                if now - ts < self._dedup_window_s
            }
            cached = self._dedup_cache.get(req_id)
            if cached is not None:
                _, response = cached
                return response

        # 4. Verb dispatch
        verb = envelope.get("verb", "")
        handler = self._handlers.get(verb)
        if handler is None:
            response = self._error(envelope, "VERB_UNSUPPORTED", f"no handler for verb {verb!r}")
        else:
            try:
                data = handler(envelope.get("params") or {}, envelope)
            except VerbError as exc:
                response = self._error(envelope, exc.code, exc.msg)
            except Exception as exc:  # noqa: BLE001 — intentional broad catch
                response = self._error(envelope, "INTERNAL", f"{type(exc).__name__}: {exc}")
            else:
                response = self._ok(envelope, data)

        # 5. Cache the response if dedup is enabled
        if self._dedup_window_s is not None:
            req_id = envelope.get("request_id", "")
            self._dedup_cache[req_id] = (time.monotonic(), response)

        return response

    def subscribe(self, stream: str) -> Iterator[dict[str, Any]]:
        """Yield buffered messages on the named stream once, then stop."""
        for message in list(self._streams.get(stream, [])):
            yield message

    # ---- envelope helpers ----

    def _ok(self, request: dict[str, Any], data: dict[str, Any]) -> dict[str, Any]:
        response = {
            "envelope_version": "1.0",
            "spec_version": request.get("spec_version", "1.0.0"),
            "request_id": request.get("request_id", ""),
            "ok": True,
            "code": "0",
            "msg": "",
            "ts": _now_iso(),
            "data": data,
        }
        if request.get("trace_id") is not None:
            response["trace_id"] = request["trace_id"]
        return response

    def _error(self, request: dict[str, Any], code: str, msg: str) -> dict[str, Any]:
        response = {
            "envelope_version": "1.0",
            "spec_version": request.get("spec_version", "1.0.0"),
            "request_id": request.get("request_id", ""),
            "ok": False,
            "code": code,
            "msg": msg,
            "ts": _now_iso(),
            "data": {},
        }
        if request.get("trace_id") is not None:
            response["trace_id"] = request["trace_id"]
        return response


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")
