"""Unit tests for VendorSpecProvider and VendorSpecRpc (TDD)."""

from __future__ import annotations

import asyncio
import threading
import time
from collections import defaultdict, deque
from typing import Any, Callable, Iterator, Optional

import pytest

from arp_sdk.errors import SdkError
from arp_sdk.transport import TransportTimeout
from robot_gateway.audit import AuditLog
from robot_gateway.authz import ExecutionAuthContext, Principal, StaticTokenVerifier
from robot_gateway.policy import Grant, Policy
from robot_gateway.providers.vendor_spec import (
    VendorSpecProfile,
    VendorSpecProvider,
    VendorSpecRpc,
    build_vendor_rpc,
)
from robot_gateway.ratelimit import RateLimiter


class FakeFleetTransport:
    """In-memory Transport implementing arp_sdk.transport.Transport."""

    def __init__(self, handler: Optional[Callable[[dict], dict]] = None) -> None:
        self._handler = handler
        self._lock = threading.Lock()
        self._buffers: dict[str, deque] = defaultdict(lambda: deque(maxlen=128))
        self._counts: dict[str, int] = defaultdict(int)
        self._conds: dict[str, threading.Condition] = defaultdict(threading.Condition)
        self.sent: list[dict] = []
        self.connected = False
        self.closed = False
        self.fail_verb: Optional[str] = None
        self.timeout_verb: Optional[str] = None
        self.vendor_error: Optional[tuple[str, str]] = None

    def connect(self) -> None:
        self.connected = True
        self.closed = False

    def close(self) -> None:
        self.closed = True
        for cond in list(self._conds.values()):
            with cond:
                cond.notify_all()

    def push(self, stream: str, envelope: dict) -> None:
        cond = self._conds[stream]
        with self._lock:
            self._buffers[stream].append(envelope)
            self._counts[stream] += 1
        with cond:
            cond.notify_all()

    def send(self, envelope: dict, *, timeout_s: float) -> dict:
        self.sent.append(dict(envelope))
        verb = envelope["verb"]
        if self.timeout_verb == verb:
            raise TransportTimeout(f"timeout on {verb}")
        if self.vendor_error is not None and self.fail_verb == verb:
            code, msg = self.vendor_error
            return {
                "envelope_version": "1.0",
                "spec_version": "1.0.0",
                "request_id": envelope["request_id"],
                "ok": False,
                "code": code,
                "msg": msg,
                "data": {},
            }
        if self._handler is not None:
            data = self._handler(envelope)
        else:
            data = {"echo_verb": verb, "params": envelope.get("params") or {}}
        return {
            "envelope_version": "1.0",
            "spec_version": "1.0.0",
            "request_id": envelope["request_id"],
            "ok": True,
            "code": "OK",
            "msg": "",
            "data": data,
        }

    def subscribe(
        self, stream: str, *, timeout_s: Optional[float] = None, stop: Optional[Any] = None
    ) -> Iterator[dict]:
        def stopped() -> bool:
            return stop is not None and stop.is_set()

        cond = self._conds[stream]
        with self._lock:
            already = list(self._buffers[stream])
            seen = self._counts[stream]
        for env in already:
            yield env
        while not self.closed and not stopped():
            new: list[dict] = []
            with cond:
                while not self.closed and not stopped():
                    with self._lock:
                        total = self._counts[stream]
                        if total > seen:
                            delta = total - seen
                            buf = self._buffers[stream]
                            new = list(buf)[-delta:] if delta < len(buf) else list(buf)
                            seen = total
                            break
                    cond.wait(timeout=0.05)
            for env in new:
                yield env


def _profile_dict(
    robot_id: str = "sim-bot-001",
    *,
    hb_interval: float = 0.05,
    hb_timeout: float = 0.2,
    max_tier: str = "safe_motion",
) -> dict:
    return {
        "schema": "vendor-spec/1",
        "robot_id": robot_id,
        "vendor": "acme",
        "model": "h1",
        "simulation": True,
        "endpoint": {
            "transport": "zenoh",
            "connect_to": ["tcp/127.0.0.1:17447"],
            "key_prefix": f"robot/{robot_id}",
        },
        "heartbeat_interval_s": hb_interval,
        "heartbeat_timeout_s": hb_timeout,
        "call_timeout_s": 2.0,
        "max_safety_tier": max_tier,
    }


def _capabilities_advert(robot_id: str = "sim-bot-001") -> dict:
    return {
        "envelope_version": "1.0",
        "spec_version": "1.0.0",
        "robot_id": robot_id,
        "vendor": "acme",
        "model": "h1",
        "sdk_version": "1.0.0",
        "node_version": "0.1.0",
        "commands": [
            {"verb": "robot.get_capabilities", "safety_tier": "observe"},
            {"verb": "robot.heartbeat", "safety_tier": "observe"},
            {"verb": "robot.estop", "safety_tier": "emergency_override"},
            {"verb": "robot.release_control", "safety_tier": "emergency_override"},
            {"verb": "vendor.acme.h1.diagnostics.ping", "safety_tier": "observe"},
            {"verb": "vendor.acme.h1.motion.step", "safety_tier": "safe_motion"},
            {"verb": "vendor.acme.h1.joint.raw_torque", "safety_tier": "full_actuation"},
        ],
    }


async def _wait_online(rpc: VendorSpecRpc, principal: Principal, robot_id: str, timeout: float = 1.0) -> None:
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        st = await rpc.read_state(principal, robot_id)
        if st["online"]:
            return
        await asyncio.sleep(0.02)
    raise AssertionError("robot did not come online")


def test_offline_robot_discover_state_and_fail_closed_invoke_rearm():
    async def _run():
        transport = FakeFleetTransport()
        verifier = StaticTokenVerifier({"tok": Principal("op")})
        policy = Policy([Grant("op", "sim-*", verb_allow=("robot.*", "vendor.acme.h1.*"))])
        rpc = await build_vendor_rpc(
            [_profile_dict()],
            verifier=verifier,
            policy=policy,
            transport_factory=lambda _p: transport,
        )
        try:
            auth = rpc.authenticate("tok")
            assert isinstance(auth, ExecutionAuthContext)
            robots = await rpc.discover(auth)
            assert len(robots) == 1
            assert robots[0]["robot_id"] == "sim-bot-001"
            assert robots[0]["online"] is False
            assert robots[0]["latched"] is True
            assert robots[0]["commands"] == []

            state = await rpc.read_state(auth, "sim-bot-001")
            assert state["online"] is False
            assert state["latched"] is True
            assert state["state"] is None

            with pytest.raises(SdkError) as exc:
                await rpc.invoke(auth, "sim-bot-001", "vendor.acme.h1.diagnostics.ping", {})
            assert exc.value.code == "ROBOT_OFFLINE"

            with pytest.raises(SdkError) as exc:
                await rpc.rearm(auth, "sim-bot-001", "try")
            assert exc.value.code == "ROBOT_OFFLINE"
        finally:
            await rpc.halt_all()


    asyncio.run(_run())

def test_initial_latch_allows_observe_blocks_motion_until_rearm_and_enforces_tier():
    async def _run():
        transport = FakeFleetTransport()
        audit_rows: list[dict] = []
        verifier = StaticTokenVerifier({"tok": Principal("op")})
        policy = Policy([Grant("op", "sim-*", verb_allow=("robot.*", "vendor.acme.h1.*"))])
        provider = VendorSpecProvider(
            VendorSpecProfile.parse(_profile_dict(max_tier="safe_motion")),
            transport_factory=lambda _p: transport,
        )
        await provider.start()
        rpc = VendorSpecRpc(
            {"sim-bot-001": provider},
            verifier=verifier,
            policy=policy,
            audit=AuditLog(audit_rows.append),
        )
        try:
            transport.push("capabilities", _capabilities_advert())
            transport.push("sim-bot-001/state", {"source": "sim-bot-001", "data": {"mode": "STAND"}})
            auth = rpc.authenticate("tok")
            await _wait_online(rpc, auth, "sim-bot-001")

            # Observe verb allowed while latched
            res = await rpc.invoke(auth, "sim-bot-001", "vendor.acme.h1.diagnostics.ping", {"echo": "hi"})
            assert res["echo_verb"] == "vendor.acme.h1.diagnostics.ping"

            # Motion verb blocked while latched
            with pytest.raises(SdkError) as exc:
                await rpc.invoke(auth, "sim-bot-001", "vendor.acme.h1.motion.step", {})
            assert exc.value.code == "STOP_LATCHED"

            # Rearm verifies heartbeat and clears latch
            rearm_res = await rpc.rearm(auth, "sim-bot-001", "operator_ok")
            assert rearm_res["latched"] is False

            # Safe motion now succeeds
            step_res = await rpc.invoke(auth, "sim-bot-001", "vendor.acme.h1.motion.step", {"dx": 0.1})
            assert step_res["echo_verb"] == "vendor.acme.h1.motion.step"

            # Higher tier still blocked
            with pytest.raises(SdkError) as exc:
                await rpc.invoke(auth, "sim-bot-001", "vendor.acme.h1.joint.raw_torque", {})
            assert exc.value.code == "SAFETY_TIER_DENIED"
            assert any(r["kind"] == "authz" for r in audit_rows)
        finally:
            await rpc.halt_all()


    asyncio.run(_run())

def test_grant_enforcement_and_estop_bypasses_rate_limit_and_latch():
    async def _run():
        transport = FakeFleetTransport()
        verifier = StaticTokenVerifier({"tok": Principal("op"), "bad": Principal("observer")})
        policy = Policy([
            Grant("op", "sim-*", verb_allow=("robot.state", "robot.estop", "vendor.acme.h1.diagnostics.*")),
            Grant("observer", "sim-*", verb_allow=("robot.state",)),
        ])
        provider = VendorSpecProvider(
            VendorSpecProfile.parse(_profile_dict()),
            transport_factory=lambda _p: transport,
        )
        await provider.start()
        # Exhaustable burst=1 rate limiter
        rpc = VendorSpecRpc(
            {"sim-bot-001": provider},
            verifier=verifier,
            policy=policy,
            rate_limiter=RateLimiter(rate_per_s=0.001, burst=1),
        )
        try:
            transport.push("capabilities", _capabilities_advert())
            op = rpc.authenticate("tok")
            obs = rpc.authenticate("bad")
            await _wait_online(rpc, op, "sim-bot-001")

            # Unknown token rejected
            with pytest.raises(SdkError) as exc:
                rpc.authenticate("nope")
            assert exc.value.code == "AUTHN_FAILED"

            # Unpermitted verb rejected
            with pytest.raises(SdkError) as exc:
                await rpc.invoke(op, "sim-bot-001", "vendor.acme.h1.motion.step", {})
            assert exc.value.code == "AUTHZ_DENIED"

            # Observer cannot estop
            with pytest.raises(SdkError) as exc:
                await rpc.estop(obs, "sim-bot-001", "nope")
            assert exc.value.code == "AUTHZ_DENIED"

            # Consume the single rate-limit token
            await rpc.invoke(op, "sim-bot-001", "vendor.acme.h1.diagnostics.ping", {})
            with pytest.raises(SdkError) as exc:
                await rpc.invoke(op, "sim-bot-001", "vendor.acme.h1.diagnostics.ping", {})
            assert exc.value.code == "RATE_LIMITED"

            # E-stop MUST bypass rate limit and latch, sending estop + release_control
            res = await rpc.estop(op, "sim-bot-001", "urgent")
            assert res["latched"] is True
            sent_verbs = [e["verb"] for e in transport.sent]
            assert "robot.estop" in sent_verbs
            assert "robot.release_control" in sent_verbs
        finally:
            await rpc.halt_all()


    asyncio.run(_run())

def test_invoke_robot_estop_engages_gateway_latch():
    async def _run():
        transport = FakeFleetTransport()
        verifier = StaticTokenVerifier({"tok": Principal("op")})
        policy = Policy([Grant("op", "sim-*", verb_allow=("robot.*", "vendor.acme.h1.*"))])
        rpc = await build_vendor_rpc(
            [_profile_dict()],
            verifier=verifier,
            policy=policy,
            transport_factory=lambda _p: transport,
        )
        try:
            transport.push("capabilities", _capabilities_advert())
            auth = rpc.authenticate("tok")
            await _wait_online(rpc, auth, "sim-bot-001")
            await rpc.rearm(auth, "sim-bot-001", "go")

            await rpc.invoke(auth, "sim-bot-001", "robot.estop", {"reason": "via_invoke"})
            state = await rpc.read_state(auth, "sim-bot-001")
            assert state["latched"] is True

            with pytest.raises(SdkError) as exc:
                await rpc.invoke(auth, "sim-bot-001", "vendor.acme.h1.motion.step", {})
            assert exc.value.code == "STOP_LATCHED"
        finally:
            await rpc.halt_all()


    asyncio.run(_run())

def test_heartbeat_failure_relatches_and_stops():
    async def _run():
        transport = FakeFleetTransport()
        verifier = StaticTokenVerifier({"tok": Principal("op")})
        policy = Policy([Grant("op", "sim-*", verb_allow=("robot.*", "vendor.acme.h1.*"))])
        rpc = await build_vendor_rpc(
            [_profile_dict(hb_interval=0.03, hb_timeout=0.12)],
            verifier=verifier,
            policy=policy,
            transport_factory=lambda _p: transport,
        )
        try:
            transport.push("capabilities", _capabilities_advert())
            auth = rpc.authenticate("tok")
            await _wait_online(rpc, auth, "sim-bot-001")
            await rpc.rearm(auth, "sim-bot-001", "go")
            await rpc.invoke(auth, "sim-bot-001", "vendor.acme.h1.motion.step", {})

            # Break heartbeats -> gateway must re-latch immediately and send estop + release_control
            transport.timeout_verb = "robot.heartbeat"
            deadline = asyncio.get_running_loop().time() + 1.0
            while asyncio.get_running_loop().time() < deadline:
                st = await rpc.read_state(auth, "sim-bot-001")
                sent_verbs = [e["verb"] for e in transport.sent]
                if st["latched"] and "robot.release_control" in sent_verbs:
                    break
                await asyncio.sleep(0.02)
            st = await rpc.read_state(auth, "sim-bot-001")
            assert st["latched"] is True
            sent_verbs = [e["verb"] for e in transport.sent]
            assert "robot.estop" in sent_verbs
            assert "robot.release_control" in sent_verbs

            with pytest.raises(SdkError) as exc:
                await rpc.invoke(auth, "sim-bot-001", "vendor.acme.h1.motion.step", {})
            assert exc.value.code == "STOP_LATCHED"
        finally:
            await rpc.halt_all()


    asyncio.run(_run())

def test_halt_all_sends_estop_release_and_closes_transport():
    async def _run():
        transport = FakeFleetTransport()
        verifier = StaticTokenVerifier({"tok": Principal("op")})
        policy = Policy([Grant("op", "sim-*", verb_allow=("robot.*", "vendor.acme.h1.*"))])
        rpc = await build_vendor_rpc(
            [_profile_dict()],
            verifier=verifier,
            policy=policy,
            transport_factory=lambda _p: transport,
        )
        transport.push("capabilities", _capabilities_advert())
        auth = rpc.authenticate("tok")
        await _wait_online(rpc, auth, "sim-bot-001")

        await rpc.halt_all()
        sent_verbs = [e["verb"] for e in transport.sent]
        assert "robot.estop" in sent_verbs
        assert "robot.release_control" in sent_verbs
        assert transport.closed is True


    asyncio.run(_run())

def test_vendor_response_error_propagates_typed_code():
    async def _run():
        transport = FakeFleetTransport()
        transport.fail_verb = "vendor.acme.h1.motion.step"
        transport.vendor_error = ("NOT_IMPLEMENTED_IN_1_0", "not wired")
        verifier = StaticTokenVerifier({"tok": Principal("op")})
        policy = Policy([Grant("op", "sim-*", verb_allow=("robot.*", "vendor.acme.h1.*"))])
        rpc = await build_vendor_rpc(
            [_profile_dict()],
            verifier=verifier,
            policy=policy,
            transport_factory=lambda _p: transport,
        )
        try:
            transport.push("capabilities", _capabilities_advert())
            auth = rpc.authenticate("tok")
            await _wait_online(rpc, auth, "sim-bot-001")
            await rpc.rearm(auth, "sim-bot-001", "go")
            with pytest.raises(SdkError) as exc:
                await rpc.invoke(auth, "sim-bot-001", "vendor.acme.h1.motion.step", {})
            assert exc.value.code == "NOT_IMPLEMENTED_IN_1_0"
        finally:
            await rpc.halt_all()


    asyncio.run(_run())

def test_stream_envelope_unwraps_spec_v1_payload_field():
    async def _run():
        transport = FakeFleetTransport()
        verifier = StaticTokenVerifier({"tok": Principal("op")})
        policy = Policy([Grant("op", "sim-*", verb_allow=("robot.*", "vendor.acme.h1.*"))])
        rpc = await build_vendor_rpc(
            [_profile_dict()],
            verifier=verifier,
            policy=policy,
            transport_factory=lambda _p: transport,
        )
        try:
            transport.push("capabilities", _capabilities_advert())
            transport.push(
                "sim-bot-001/state",
                {
                    "envelope_version": "1.0",
                    "source": "sim-bot-001",
                    "stream": "robot.state",
                    "seq": 1,
                    "payload": {"action": "STAND_DEFAULT", "pmu": {"battery_pct": 91.5}},
                },
            )
            auth = rpc.authenticate("tok")
            await _wait_online(rpc, auth, "sim-bot-001")
            st = None
            for _ in range(30):
                st = await rpc.read_state(auth, "sim-bot-001")
                if st["state"] is not None:
                    break
                await asyncio.sleep(0.02)
            assert st is not None
            assert st["state"]["action"] == "STAND_DEFAULT"
            assert st["state"]["pmu"]["battery_pct"] == 91.5
        finally:
            await rpc.halt_all()


    asyncio.run(_run())

def test_rearm_aborts_if_estop_intervenes_during_heartbeat_probe():
    """Critical #1: concurrent estop during rearm's heartbeat await must NOT be overwritten."""
    async def _run():
        entered_hb = threading.Event()
        release_hb = threading.Event()

        def slow_hb(env: dict) -> dict:
            if env["verb"] == "robot.heartbeat":
                entered_hb.set()
                release_hb.wait(timeout=2.0)
            return {"ok": True}

        transport = FakeFleetTransport(handler=slow_hb)
        verifier = StaticTokenVerifier({"tok": Principal("op")})
        policy = Policy([Grant("op", "sim-*", verb_allow=("robot.*", "vendor.acme.h1.*"))])
        rpc = await build_vendor_rpc(
            [_profile_dict()], verifier=verifier, policy=policy, transport_factory=lambda _p: transport
        )
        try:
            transport.push("capabilities", _capabilities_advert())
            auth = rpc.authenticate("tok")
            await _wait_online(rpc, auth, "sim-bot-001")

            rearm_task = asyncio.create_task(rpc.rearm(auth, "sim-bot-001", "try_rearm"))
            assert await asyncio.to_thread(entered_hb.wait, 2.0)
            # Intervening e-stop happens while rearm is awaiting robot.heartbeat
            await rpc.estop(auth, "sim-bot-001", "concurrent_estop")
            release_hb.set()

            with pytest.raises(SdkError) as exc:
                await rearm_task
            assert exc.value.code == "STOP_LATCHED"
            st = await rpc.read_state(auth, "sim-bot-001")
            assert st["latched"] is True
        finally:
            release_hb.set()
            await rpc.halt_all()

    asyncio.run(_run())


def test_zenoh_transport_subscribe_does_not_stall_after_128_messages():
    """Important #1: ZenohTransport.subscribe must continue delivering beyond deque maxlen (128)."""
    from arp_sdk.fleet._zenoh_transport import ZenohTransport

    zt = ZenohTransport(config=None, key_prefix="robot/sim-bot-001")
    stop = threading.Event()
    got_128 = threading.Event()
    received: list[int] = []

    def reader() -> None:
        for env in zt.subscribe("sim-bot-001/state", timeout_s=1.0, stop=stop):
            received.append(env["seq"])
            if env["seq"] == 128:
                got_128.set()
            if env["seq"] >= 135:
                stop.set()
                break

    t = threading.Thread(target=reader, daemon=True)
    t.start()
    for seq in range(1, 129):
        zt._push("sim-bot-001/state", {"source": "sim-bot-001", "seq": seq})
    assert got_128.wait(timeout=2.0)
    # Now deque is full (len == 128 == seen); pushing 129..135 must still be delivered!
    for seq in range(129, 136):
        zt._push("sim-bot-001/state", {"source": "sim-bot-001", "seq": seq})
    t.join(timeout=2.0)
    assert received[-1] == 135


def test_halt_preserves_slot_holder_caller_for_release_control():
    """Important #3: halt() sends release_control using the active motion caller's cmd_token."""
    async def _run():
        transport = FakeFleetTransport()
        verifier = StaticTokenVerifier({"tok_a": Principal("op_a"), "tok_b": Principal("op_b")})
        policy = Policy([
            Grant("op_a", "sim-*", verb_allow=("robot.*", "vendor.acme.h1.*")),
            Grant("op_b", "sim-*", verb_allow=("robot.*", "vendor.acme.h1.*")),
        ])
        rpc = await build_vendor_rpc(
            [_profile_dict()], verifier=verifier, policy=policy, transport_factory=lambda _p: transport
        )
        transport.push("capabilities", _capabilities_advert())
        auth_a = rpc.authenticate("tok_a")
        await _wait_online(rpc, auth_a, "sim-bot-001")
        await rpc.rearm(auth_a, "sim-bot-001", "go")
        await rpc.invoke(auth_a, "sim-bot-001", "vendor.acme.h1.motion.step", {})
        await rpc.halt_all()

        rel_envs = [e for e in transport.sent if e["verb"] == "robot.release_control"]
        assert rel_envs
        assert rel_envs[-1]["auth"]["cmd_token"] == auth_a.identity

    asyncio.run(_run())


def test_authz_read_state_accepts_execution_read_respects_deny_and_isolates_tenant_ratelimit():
    """Important #4: execution.read works on read_state; verb_deny is never bypassed by or; RL isolates tenant."""
    async def _run():
        transport = FakeFleetTransport()
        verifier = StaticTokenVerifier({
            "t1_op": Principal("op", tenant="t1"),
            "t2_op": Principal("op", tenant="t2"),
            "denied_stop": Principal("no_stop"),
        })
        policy = Policy([
            Grant("op", "sim-*", verb_allow=("execution.read", "vendor.acme.h1.diagnostics.*"), tenant="t1"),
            Grant("op", "sim-*", verb_allow=("execution.read", "vendor.acme.h1.diagnostics.*"), tenant="t2"),
            Grant("no_stop", "sim-*", verb_allow=("execution.*",), verb_deny=("robot.estop",)),
        ])
        provider = VendorSpecProvider(
            VendorSpecProfile.parse(_profile_dict()), transport_factory=lambda _p: transport
        )
        await provider.start()
        rpc = VendorSpecRpc(
            {"sim-bot-001": provider},
            verifier=verifier,
            policy=policy,
            rate_limiter=RateLimiter(rate_per_s=0.001, burst=1),
        )
        try:
            transport.push("capabilities", _capabilities_advert())
            a1 = rpc.authenticate("t1_op")
            a2 = rpc.authenticate("t2_op")
            a_deny = rpc.authenticate("denied_stop")
            await _wait_online(rpc, a1, "sim-bot-001")

            # execution.read allows robot_vendor_state
            st = await rpc.read_state(a1, "sim-bot-001")
            assert st["online"] is True

            # Explicit verb_deny("robot.estop") MUST win over verb_allow("execution.*")
            with pytest.raises(SdkError) as exc:
                await rpc.estop(a_deny, "sim-bot-001", "should_deny")
            assert exc.value.code == "AUTHZ_DENIED"

            # Rate limiter bucket is isolated per tenant (t1 consuming burst=1 must not block t2)
            await rpc.invoke(a1, "sim-bot-001", "vendor.acme.h1.diagnostics.ping", {})
            with pytest.raises(SdkError) as exc:
                await rpc.invoke(a1, "sim-bot-001", "vendor.acme.h1.diagnostics.ping", {})
            assert exc.value.code == "RATE_LIMITED"
            res2 = await rpc.invoke(a2, "sim-bot-001", "vendor.acme.h1.diagnostics.ping", {})
            assert res2["echo_verb"] == "vendor.acme.h1.diagnostics.ping"
        finally:
            await rpc.halt_all()

    asyncio.run(_run())


def test_non_string_safety_tier_fails_closed():
    """Important #5: malformed non-string safety_tier in capabilities must fail closed."""
    async def _run():
        transport = FakeFleetTransport()
        verifier = StaticTokenVerifier({"tok": Principal("op")})
        policy = Policy([Grant("op", "sim-*", verb_allow=("robot.*", "vendor.acme.h1.*"))])
        rpc = await build_vendor_rpc(
            [_profile_dict(max_tier="full_actuation")],
            verifier=verifier,
            policy=policy,
            transport_factory=lambda _p: transport,
        )
        try:
            bad_advert = _capabilities_advert()
            bad_advert["commands"].append({"verb": "vendor.acme.h1.weird.op", "safety_tier": 123})
            transport.push("capabilities", bad_advert)
            auth = rpc.authenticate("tok")
            await _wait_online(rpc, auth, "sim-bot-001")
            await rpc.rearm(auth, "sim-bot-001", "go")
            with pytest.raises(SdkError) as exc:
                await rpc.invoke(auth, "sim-bot-001", "vendor.acme.h1.weird.op", {})
            assert exc.value.code == "SAFETY_TIER_DENIED"
        finally:
            await rpc.halt_all()

    asyncio.run(_run())
