"""Strict vendor-spec/1 profile parsing and gateway provider/RPC authority.

Bridges SPEC-VENDOR-NODE-V1 robots (via Zenoh / arp_sdk.fleet.FleetClient) into
the robot-gateway authorization, safety-tier, latch, heartbeat, and audit
surface without modifying the frozen robot-exec/2 contract.
"""

from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

VENDOR_SPEC_SCHEMA = "vendor-spec/1"

SAFETY_TIER_ORDER: dict[str, int] = {
    "observe": 0,
    "safe_motion": 1,
    "full_actuation": 2,
}

_TOP_REQUIRED = frozenset({
    "schema",
    "robot_id",
    "vendor",
    "model",
    "simulation",
    "endpoint",
    "heartbeat_interval_s",
    "heartbeat_timeout_s",
    "call_timeout_s",
    "max_safety_tier",
})
_ENDPOINT_REQUIRED = frozenset({"transport", "key_prefix"})
_ENDPOINT_OPTIONAL = frozenset({"connect_to", "listen"})
_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "[::1]", "::1"})


def _fail(where: str, detail: str) -> None:
    raise ValueError(f"vendor profile {where}: {detail}")


def _check_keys(value: Any, where: str, required: frozenset[str],
                optional: frozenset[str] = frozenset()) -> dict[str, Any]:
    if not isinstance(value, dict):
        _fail(where, "must be an object")
    keys = set(value)
    missing = required - keys
    unknown = keys - required - optional
    if missing:
        _fail(where, f"missing {sorted(missing)}")
    if unknown:
        _fail(where, f"unknown {sorted(unknown)}")
    return value


def _nonempty_str(value: Any, where: str) -> str:
    if not isinstance(value, str) or not value.strip():
        _fail(where, "must be a non-empty string")
    return value


def _pos_seconds(value: Any, where: str) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        _fail(where, "must be a positive finite number of seconds")
    return float(value)


def _endpoint_list(value: Any, where: str) -> tuple[str, ...]:
    if not isinstance(value, list) or not all(isinstance(v, str) and v.strip() for v in value):
        _fail(where, "must be a list of non-empty endpoint strings")
    return tuple(value)


def _extract_zenoh_host(locator: str) -> str:
    # Expected Zenoh locator form: "<proto>/<host>:<port>" (e.g. tcp/127.0.0.1:17447 or tcp/[::1]:17447)
    if "/" not in locator:
        return ""
    _, rest = locator.split("/", 1)
    if rest.startswith("["):
        end = rest.find("]")
        return rest[: end + 1] if end != -1 else ""
    host, _, _ = rest.rpartition(":")
    return host if host else rest


@dataclass(frozen=True)
class VendorSpecEndpoint:
    transport: str
    connect_to: tuple[str, ...]
    listen: tuple[str, ...]
    key_prefix: str


@dataclass(frozen=True)
class VendorSpecProfile:
    schema: str
    robot_id: str
    vendor: str
    model: str
    simulation: bool
    endpoint: VendorSpecEndpoint
    heartbeat_interval_s: float
    heartbeat_timeout_s: float
    call_timeout_s: float
    max_safety_tier: str

    @classmethod
    def parse(cls, raw: Any) -> "VendorSpecProfile":
        obj = _check_keys(raw, "", _TOP_REQUIRED)
        schema = _nonempty_str(obj["schema"], "schema")
        if schema != VENDOR_SPEC_SCHEMA:
            _fail("schema", f"expected {VENDOR_SPEC_SCHEMA!r}, got {schema!r}")
        robot_id = _nonempty_str(obj["robot_id"], "robot_id")
        vendor = _nonempty_str(obj["vendor"], "vendor")
        model = _nonempty_str(obj["model"], "model")
        simulation = obj["simulation"]
        if not isinstance(simulation, bool):
            _fail("simulation", "must be a boolean")

        ep = _check_keys(obj["endpoint"], "endpoint", _ENDPOINT_REQUIRED, _ENDPOINT_OPTIONAL)
        transport = _nonempty_str(ep["transport"], "endpoint.transport")
        if transport != "zenoh":
            _fail("endpoint.transport", 'must be "zenoh"')
        key_prefix = _nonempty_str(ep["key_prefix"], "endpoint.key_prefix").rstrip("/")
        connect_to = _endpoint_list(ep["connect_to"], "endpoint.connect_to") if "connect_to" in ep else ()
        listen = _endpoint_list(ep["listen"], "endpoint.listen") if "listen" in ep else ()
        if bool(connect_to) == bool(listen):
            _fail("endpoint", "exactly one of connect_to or listen must be a non-empty list")
        if simulation:
            for loc in connect_to + listen:
                if _extract_zenoh_host(loc) not in _LOOPBACK_HOSTS:
                    _fail("endpoint", f"simulation profiles require loopback endpoints, got {loc!r}")

        hb_interval = _pos_seconds(obj["heartbeat_interval_s"], "heartbeat_interval_s")
        hb_timeout = _pos_seconds(obj["heartbeat_timeout_s"], "heartbeat_timeout_s")
        if hb_interval >= hb_timeout:
            _fail("heartbeat_interval_s", "must be strictly less than heartbeat_timeout_s")
        call_timeout = _pos_seconds(obj["call_timeout_s"], "call_timeout_s")
        max_tier = _nonempty_str(obj["max_safety_tier"], "max_safety_tier")
        if max_tier not in SAFETY_TIER_ORDER:
            _fail("max_safety_tier", f"must be one of {sorted(SAFETY_TIER_ORDER)}")

        return cls(
            schema=schema,
            robot_id=robot_id,
            vendor=vendor,
            model=model,
            simulation=simulation,
            endpoint=VendorSpecEndpoint(
                transport=transport,
                connect_to=connect_to,
                listen=listen,
                key_prefix=key_prefix,
            ),
            heartbeat_interval_s=hb_interval,
            heartbeat_timeout_s=hb_timeout,
            call_timeout_s=call_timeout,
            max_safety_tier=max_tier,
        )
