"""Strict vendor-spec/1 profile parsing and gateway provider/RPC authority.

Bridges SPEC-VENDOR-NODE-V1 robots (via Zenoh / arp_sdk.fleet.FleetClient) into
the robot-gateway authorization, safety-tier, latch, heartbeat, and audit
surface without modifying the frozen robot-exec/2 contract.
"""

from __future__ import annotations

import asyncio
import contextlib
import logging
import math
import threading
import time
from dataclasses import dataclass
from typing import Any, Callable, Optional, Union

from arp_sdk.errors import FleetTimeoutError, RobotNotFoundError, RobotResponseError
from arp_sdk.fleet import FleetClient
from arp_sdk.fleet._envelope import build_request_envelope
from arp_sdk.fleet._zenoh_transport import ZenohTransport
from robot_gateway.audit import AuditLog
from robot_gateway.authz import ExecutionAuthContext, Principal, StaticTokenVerifier
from robot_gateway.errors import AuthnError
from robot_gateway.execution.store import fail
from robot_gateway.policy import Policy
from robot_gateway.ratelimit import RateLimiter

_log = logging.getLogger(__name__)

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


def _as_principal(auth: Union[ExecutionAuthContext, Principal]) -> Principal:
    return auth.principal if isinstance(auth, ExecutionAuthContext) else auth


def _caller_identity(auth: Union[ExecutionAuthContext, Principal]) -> str:
    if isinstance(auth, ExecutionAuthContext):
        return auth.identity
    return ExecutionAuthContext(auth).identity


class VendorSpecProvider:
    """Owns one FleetClient connection, stream cache, software latch, and heartbeat lease
    for a single SPEC-VENDOR-NODE-V1 robot."""

    def __init__(
        self,
        profile: VendorSpecProfile,
        *,
        transport_factory: Optional[Callable[[VendorSpecProfile], Any]] = None,
        monotonic: Callable[[], float] = time.monotonic,
    ) -> None:
        self.profile = profile
        self._transport_factory = transport_factory
        self._monotonic = monotonic
        self._client: Optional[FleetClient] = None
        self._stop_evt = threading.Event()
        self._stream_threads: list[threading.Thread] = []
        self._lock = threading.Lock()
        self._state: Optional[dict[str, Any]] = None
        self._safety_event: Optional[dict[str, Any]] = None
        self._latched: bool = True
        self._latch_reason: Optional[str] = "startup_latch"
        self._latch_seq: int = 0
        self._last_heartbeat_mono: Optional[float] = None
        self._hb_task: Optional[asyncio.Task] = None
        self._hb_caller: str = "gateway"
        self._started = False
        self._closed = False

    @property
    def latched(self) -> bool:
        with self._lock:
            return self._latched

    def _build_client(self) -> FleetClient:
        if self._transport_factory is not None:
            transport = self._transport_factory(self.profile)
        else:
            ep = self.profile.endpoint
            transport = ZenohTransport.from_endpoint(
                connect_to=list(ep.connect_to) or None,
                zenoh_endpoint=ep.listen[0] if ep.listen else None,
                key_prefix=ep.key_prefix,
            )
        return FleetClient(transport=transport, key_prefix=self.profile.endpoint.key_prefix)

    async def start(self) -> None:
        if self._started:
            return
        self._closed = False
        self._stop_evt.clear()
        self._client = self._build_client()
        await asyncio.to_thread(self._client.__enter__)
        for stream_name in ("state", "safety_event"):
            t = threading.Thread(
                target=self._watch_stream,
                args=(stream_name,),
                name=f"vendor-{self.profile.robot_id}-{stream_name}",
                daemon=True,
            )
            t.start()
            self._stream_threads.append(t)
        self._started = True

    def _watch_stream(self, stream_name: str) -> None:
        assert self._client is not None
        try:
            for env in self._client._subscribe_stream(
                self.profile.robot_id, stream_name, timeout_s=None, stop=self._stop_evt
            ):
                if self._stop_evt.is_set():
                    return
                if not isinstance(env, dict):
                    continue
                if isinstance(env.get("payload"), dict):
                    payload = env["payload"]
                elif isinstance(env.get("data"), dict):
                    payload = env["data"]
                else:
                    payload = env
                with self._lock:
                    if stream_name == "state":
                        self._state = dict(payload)
                    else:
                        self._safety_event = dict(payload)
        except Exception:  # noqa: BLE001
            if not self._stop_evt.is_set():
                _log.debug("vendor stream %s/%s ended", self.profile.robot_id, stream_name, exc_info=True)

    def _capabilities(self):
        if self._client is None:
            return None
        try:
            return self._client._get_capabilities(self.profile.robot_id)
        except RobotNotFoundError:
            return None

    def is_online(self) -> bool:
        return self._capabilities() is not None

    def verb_tier(self, verb: str) -> Optional[str]:
        caps = self._capabilities()
        if caps is None:
            return None
        for cmd in caps.commands:
            if isinstance(cmd, dict) and cmd.get("verb") == verb:
                if "safety_tier" not in cmd or cmd["safety_tier"] is None:
                    return "safe_motion"
                tier = cmd["safety_tier"]
                if not isinstance(tier, str) or not tier:
                    return "__invalid__"
                return tier
        return None

    def snapshot(self) -> dict[str, Any]:
        caps = self._capabilities()
        online = caps is not None
        commands = []
        if caps is not None:
            for cmd in caps.commands:
                if isinstance(cmd, dict) and cmd.get("verb"):
                    commands.append({
                        "verb": cmd["verb"],
                        "safety_tier": cmd.get("safety_tier") or "safe_motion",
                    })
        with self._lock:
            latched = self._latched
            latch_reason = self._latch_reason
            state = dict(self._state) if self._state is not None else None
            safety_event = dict(self._safety_event) if self._safety_event is not None else None
            hb_age = (
                round(max(0.0, self._monotonic() - self._last_heartbeat_mono), 4)
                if self._last_heartbeat_mono is not None
                else None
            )
        return {
            "robot_id": self.profile.robot_id,
            "vendor": self.profile.vendor,
            "model": self.profile.model,
            "simulation": self.profile.simulation,
            "online": online,
            "latched": latched,
            "latch_reason": latch_reason,
            "max_safety_tier": self.profile.max_safety_tier,
            "commands": commands,
            "state": state,
            "last_heartbeat_age_s": hb_age,
            "last_safety_event": safety_event,
        }

    async def _send_raw(self, verb: str, params: dict[str, Any], *, caller: str, timeout_s: float) -> dict[str, Any]:
        if self._client is None or self._closed:
            raise fail("ROBOT_OFFLINE", f"vendor robot {self.profile.robot_id!r} transport is closed")
        envelope = build_request_envelope(
            verb=verb,
            target=self.profile.robot_id,
            params=dict(params or {}),
            cmd_token=caller,
        )
        try:
            return await asyncio.to_thread(self._client._send_and_wait, envelope, timeout_s=timeout_s)
        except FleetTimeoutError as exc:
            raise fail("TIMEOUT", str(exc)) from exc
        except RobotResponseError as exc:
            raise fail(exc.code or "VENDOR_ERROR", exc.msg or str(exc)) from exc
        except Exception as exc:  # noqa: BLE001
            raise fail("INTERNAL", f"{type(exc).__name__}: {exc}") from exc

    async def _stop_heartbeat(self) -> None:
        task, self._hb_task = self._hb_task, None
        if task is not None and not task.done():
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await task

    def _ensure_heartbeat(self, caller: str) -> None:
        if self._hb_task is None or self._hb_task.done():
            self._hb_caller = caller
            self._hb_task = asyncio.get_running_loop().create_task(
                self._heartbeat_loop(), name=f"vendor-hb-{self.profile.robot_id}"
            )

    async def _heartbeat_loop(self) -> None:
        hb_timeout = min(self.profile.call_timeout_s, self.profile.heartbeat_timeout_s)
        try:
            while not self._closed:
                await asyncio.sleep(self.profile.heartbeat_interval_s)
                if self._closed or self.latched:
                    return
                try:
                    await self._send_raw("robot.heartbeat", {}, caller=self._hb_caller, timeout_s=hb_timeout)
                    with self._lock:
                        self._last_heartbeat_mono = self._monotonic()
                except Exception as exc:  # noqa: BLE001
                    _log.warning("vendor heartbeat failed for %s: %s — latching & stopping", self.profile.robot_id, exc)
                    with self._lock:
                        self._latched = True
                        self._latch_reason = "heartbeat_lost"
                        self._latch_seq += 1
                    stop_timeout = min(1.5, self.profile.call_timeout_s)
                    for stop_verb, stop_params in (
                        ("robot.estop", {"reason": "heartbeat_lost"}),
                        ("robot.release_control", {}),
                    ):
                        with contextlib.suppress(Exception):
                            await self._send_raw(stop_verb, stop_params, caller=self._hb_caller, timeout_s=stop_timeout)
                    return
        except asyncio.CancelledError:
            return

    async def invoke(self, verb: str, params: dict[str, Any], *, caller: str, tier: str) -> dict[str, Any]:
        if tier != "observe":
            self._ensure_heartbeat(caller)
        return await self._send_raw(verb, params, caller=caller, timeout_s=self.profile.call_timeout_s)

    async def estop(self, reason: str, *, caller: str) -> dict[str, Any]:
        with self._lock:
            self._latched = True
            self._latch_reason = reason or "estop"
            self._latch_seq += 1
            release_caller = self._hb_caller if self._hb_caller != "gateway" else caller
        await self._stop_heartbeat()
        warnings: list[str] = []
        stop_timeout = min(2.0, self.profile.call_timeout_s)
        if self._started and not self._closed:
            for verb, payload, who in (
                ("robot.estop", {"reason": reason or "estop"}, caller),
                ("robot.release_control", {}, release_caller),
            ):
                try:
                    await self._send_raw(verb, payload, caller=who, timeout_s=stop_timeout)
                except Exception as exc:  # noqa: BLE001
                    warnings.append(f"{verb}: {exc}")
        return {
            "robot_id": self.profile.robot_id,
            "latched": True,
            "reason": reason or "estop",
            "warnings": warnings,
        }

    async def rearm(self, reason: str, *, caller: str) -> dict[str, Any]:
        if not self.is_online():
            raise fail("ROBOT_OFFLINE", f"vendor robot {self.profile.robot_id!r} has not advertised capabilities")
        await self._stop_heartbeat()
        with self._lock:
            if self._closed:
                raise fail("STOP_LATCHED", f"vendor robot {self.profile.robot_id!r} is closing")
            seq_before = self._latch_seq
        hb_timeout = min(self.profile.call_timeout_s, self.profile.heartbeat_timeout_s)
        try:
            await self._send_raw("robot.heartbeat", {}, caller=caller, timeout_s=hb_timeout)
        except Exception as exc:  # noqa: BLE001
            raise fail("ROBOT_OFFLINE", f"rearm heartbeat probe failed: {exc}") from exc
        with self._lock:
            if self._closed or self._latch_seq != seq_before:
                raise fail(
                    "STOP_LATCHED",
                    f"rearm aborted for {self.profile.robot_id!r}: intervening stop or shutdown",
                )
            self._latched = False
            self._latch_reason = None
            self._last_heartbeat_mono = self._monotonic()
        return {
            "robot_id": self.profile.robot_id,
            "latched": False,
            "reason": reason or "operator_rearm",
        }

    async def halt(self) -> None:
        if self._closed:
            return
        with self._lock:
            self._latched = True
            self._latch_reason = "host_shutdown"
            self._latch_seq += 1
            release_caller = self._hb_caller
        await self._stop_heartbeat()
        if self._started and self._client is not None:
            stop_timeout = min(1.5, self.profile.call_timeout_s)
            for verb, payload, who in (
                ("robot.estop", {"reason": "host_shutdown"}, "host_shutdown"),
                ("robot.release_control", {}, release_caller),
            ):
                with contextlib.suppress(Exception):
                    await self._send_raw(verb, payload, caller=who, timeout_s=stop_timeout)
        await self.close()

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._stop_evt.set()
        await self._stop_heartbeat()
        client, self._client = self._client, None
        if client is not None:
            with contextlib.suppress(Exception):
                await asyncio.to_thread(client.__exit__, None, None, None)
        for t in self._stream_threads:
            t.join(timeout=1.0)
        self._stream_threads.clear()
        self._started = False


class VendorSpecRpc:
    """Gateway RPC authority for vendor-spec/1 robots sharing StaticTokenVerifier,
    strict Policy.decide_vendor, RateLimiter, and AuditLog."""

    def __init__(
        self,
        providers: dict[str, VendorSpecProvider],
        verifier: StaticTokenVerifier,
        policy: Policy,
        *,
        audit: Optional[AuditLog] = None,
        rate_limiter: Optional[RateLimiter] = None,
    ) -> None:
        self._providers = dict(providers)
        self._verifier = verifier
        self._policy = policy
        self._audit = audit or AuditLog()
        self._rl = rate_limiter or RateLimiter(rate_per_s=10.0, burst=20)

    def authenticate(self, token: Optional[str]) -> ExecutionAuthContext:
        if not token:
            raise fail("AUTHN_FAILED", "missing bearer token")
        try:
            principal = self._verifier.verify(token)
        except AuthnError as exc:
            raise fail("AUTHN_FAILED", str(exc)) from exc
        return ExecutionAuthContext(principal)

    def _provider(self, robot_id: str) -> VendorSpecProvider:
        provider = self._providers.get(robot_id)
        if provider is None:
            raise fail("ROBOT_NOT_FOUND", f"unknown vendor robot {robot_id!r}")
        return provider

    def _has_any_grant(self, principal: Principal, robot_id: str) -> bool:
        return any(
            g.tenant == principal.tenant
            for g in self._policy.matching_grants(principal.subject, robot_id)
        )

    async def discover(self, auth: Union[ExecutionAuthContext, Principal]) -> list[dict[str, Any]]:
        principal = _as_principal(auth)
        result: list[dict[str, Any]] = []
        for robot_id in sorted(self._providers):
            if not self._has_any_grant(principal, robot_id):
                continue
            snap = self._providers[robot_id].snapshot()
            allowed_cmds = [
                cmd
                for cmd in snap["commands"]
                if self._policy.decide_vendor(
                    principal.subject, robot_id, cmd["verb"], tenant=principal.tenant
                ).allowed
            ]
            result.append({
                "robot_id": snap["robot_id"],
                "schema": VENDOR_SPEC_SCHEMA,
                "vendor": snap["vendor"],
                "model": snap["model"],
                "simulation": snap["simulation"],
                "online": snap["online"],
                "latched": snap["latched"],
                "latch_reason": snap["latch_reason"],
                "max_safety_tier": snap["max_safety_tier"],
                "commands": allowed_cmds,
            })
        return result

    def _decide_vendor_or_exec(
        self, principal: Principal, robot_id: str, vendor_verb: str, exec_op: str
    ) -> bool:
        """Allow via vendor_verb or execution.<exec_op>, while honoring explicit verb_deny on EITHER."""
        v_dec = self._policy.decide_vendor(principal.subject, robot_id, vendor_verb, tenant=principal.tenant)
        if "explicitly denied" in v_dec.reason:
            return False
        e_dec = self._policy.decide_execution(principal.subject, robot_id, exec_op, tenant=principal.tenant)
        if "explicitly denied" in e_dec.reason:
            return False
        return v_dec.allowed or e_dec.allowed

    async def read_state(self, auth: Union[ExecutionAuthContext, Principal], robot_id: str) -> dict[str, Any]:
        principal = _as_principal(auth)
        allowed = self._decide_vendor_or_exec(principal, robot_id, "robot.state", "read")
        if not allowed:
            self._audit.authz(
                principal=principal.subject, robot_id=robot_id, verb="robot.state",
                allowed=False, reason="state read denied",
            )
            raise fail("AUTHZ_DENIED", f"state read denied for {robot_id!r}")
        snap = self._provider(robot_id).snapshot()
        return {
            "robot_id": snap["robot_id"],
            "online": snap["online"],
            "latched": snap["latched"],
            "latch_reason": snap["latch_reason"],
            "state": snap["state"],
            "last_heartbeat_age_s": snap["last_heartbeat_age_s"],
            "last_safety_event": snap["last_safety_event"],
        }

    async def invoke(
        self,
        auth: Union[ExecutionAuthContext, Principal],
        robot_id: str,
        verb: str,
        params: dict[str, Any],
    ) -> dict[str, Any]:
        principal = _as_principal(auth)
        caller = _caller_identity(auth)
        if not isinstance(verb, str) or not verb:
            raise fail("INVALID_ARGUMENT", "verb must be a non-empty string")
        if not isinstance(params, dict):
            raise fail("INVALID_ARGUMENT", "params must be an object")

        decision = self._policy.decide_vendor(principal.subject, robot_id, verb, tenant=principal.tenant)
        self._audit.authz(
            principal=principal.subject, robot_id=robot_id, verb=verb,
            allowed=decision.allowed, reason=decision.reason,
        )
        if not decision.allowed:
            raise fail("AUTHZ_DENIED", decision.reason)

        provider = self._provider(robot_id)
        if verb == "robot.estop":
            reason = str(params.get("reason", "estop"))
            return await provider.estop(reason, caller=caller)

        if not provider.is_online():
            raise fail("ROBOT_OFFLINE", f"vendor robot {robot_id!r} is offline")

        tier = provider.verb_tier(verb)
        if tier is None:
            raise fail("VERB_UNSUPPORTED", f"verb {verb!r} is not advertised by {robot_id!r}")

        if tier not in SAFETY_TIER_ORDER:
            raise fail("SAFETY_TIER_DENIED", f"verb {verb!r} tier {tier!r} cannot be invoked via invoke")
        if SAFETY_TIER_ORDER[tier] > SAFETY_TIER_ORDER[provider.profile.max_safety_tier]:
            raise fail(
                "SAFETY_TIER_DENIED",
                f"verb {verb!r} tier {tier!r} exceeds max_safety_tier {provider.profile.max_safety_tier!r}",
            )

        if not self._rl.allow(f"{principal.tenant or ''}:{principal.subject}:{robot_id}"):
            raise fail("RATE_LIMITED", f"rate limit exceeded for {robot_id!r}")

        if tier != "observe" and provider.latched:
            raise fail(
                "STOP_LATCHED",
                f"vendor robot {robot_id!r} is latched; call robot_vendor_rearm before non-observe verbs",
            )

        return await provider.invoke(verb, params, caller=caller, tier=tier)

    async def estop(
        self,
        auth: Union[ExecutionAuthContext, Principal],
        robot_id: str,
        reason: str = "estop",
    ) -> dict[str, Any]:
        principal = _as_principal(auth)
        caller = _caller_identity(auth)
        allowed = self._decide_vendor_or_exec(principal, robot_id, "robot.estop", "stop")
        self._audit.authz(
            principal=principal.subject, robot_id=robot_id, verb="robot.estop",
            allowed=allowed, reason="estop" if allowed else "estop denied",
        )
        if not allowed:
            raise fail("AUTHZ_DENIED", f"estop denied for {robot_id!r}")
        provider = self._provider(robot_id)
        return await provider.estop(reason, caller=caller)

    async def rearm(
        self,
        auth: Union[ExecutionAuthContext, Principal],
        robot_id: str,
        reason: str = "operator_rearm",
    ) -> dict[str, Any]:
        principal = _as_principal(auth)
        caller = _caller_identity(auth)
        allowed = self._decide_vendor_or_exec(principal, robot_id, "robot.rearm", "rearm")
        self._audit.authz(
            principal=principal.subject, robot_id=robot_id, verb="robot.rearm",
            allowed=allowed, reason="rearm" if allowed else "rearm denied",
        )
        if not allowed:
            raise fail("AUTHZ_DENIED", f"rearm denied for {robot_id!r}")
        provider = self._provider(robot_id)
        return await provider.rearm(reason, caller=caller)

    async def halt_all(self) -> None:
        await asyncio.gather(*(p.halt() for p in self._providers.values()), return_exceptions=True)


async def build_vendor_rpc(
    raw_profiles: list[dict[str, Any]],
    *,
    verifier: StaticTokenVerifier,
    policy: Policy,
    transport_factory: Optional[Callable[[VendorSpecProfile], Any]] = None,
    audit: Optional[AuditLog] = None,
    rate_limiter: Optional[RateLimiter] = None,
) -> VendorSpecRpc:
    providers: dict[str, VendorSpecProvider] = {}
    try:
        for raw in raw_profiles:
            profile = VendorSpecProfile.parse(raw)
            if profile.robot_id in providers:
                raise ValueError(f"duplicate vendor profile robot_id {profile.robot_id!r}")
            provider = VendorSpecProvider(profile, transport_factory=transport_factory)
            await provider.start()
            providers[profile.robot_id] = provider
    except BaseException:
        await asyncio.gather(*(p.close() for p in providers.values()), return_exceptions=True)
        raise
    return VendorSpecRpc(
        providers,
        verifier=verifier,
        policy=policy,
        audit=audit,
        rate_limiter=rate_limiter,
    )
