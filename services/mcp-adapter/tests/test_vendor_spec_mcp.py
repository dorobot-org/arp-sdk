"""Unit & HTTP integration tests for vendor-spec/1 MCP tools and Host integration."""

from __future__ import annotations

import asyncio
import json
import sys
from pathlib import Path

import httpx
import pytest
from mcp.client.session import ClientSession
from mcp.client.streamable_http import streamable_http_client

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / "services/robot-gateway/tests"))

from test_vendor_spec_rpc import FakeFleetTransport, _capabilities_advert, _profile_dict  # noqa: E402
from mcp_adapter.connection import ExecutionConnectionV2  # noqa: E402
from mcp_adapter.host import Host, parse_config, run  # noqa: E402
from mcp_adapter.tools import execution_tools_v2, vendor_tools  # noqa: E402
from robot_gateway.authz import ExecutionAuthContext, Principal, StaticTokenVerifier  # noqa: E402
from robot_gateway.policy import Grant, Policy  # noqa: E402
from robot_gateway.providers.vendor_spec import build_vendor_rpc  # noqa: E402


class _DummyExecRpc:
    def __init__(self) -> None:
        self._verifier = StaticTokenVerifier({"tok": Principal("op")})

    def authenticate(self, token: str) -> ExecutionAuthContext:
        return ExecutionAuthContext(self._verifier.verify(token))

    async def handle(self, auth, request, *, route_robot=None, schema=None):
        return json.dumps({"outcome": {"status": "ok", "value": {"dummy": True}}})


def _vendor_only_host_raw(tmp_path: Path, *, allow_rearm: bool = True) -> dict:
    (tmp_path / "sim.profile.json").write_text(json.dumps(_profile_dict("sim-bot-001")))
    return {
        "vendor_profiles": ["sim.profile.json"],
        "principals": [{"subject": "op", "token_env": "VENDOR_TEST_TOKEN"}],
        "grants": [
            {
                "principal": "op",
                "robot_glob": "sim-*",
                "verb_allow": ["robot.*", "vendor.acme.h1.*"],
            }
        ],
        "mcp": {
            "transport": "http",
            "host": "127.0.0.1",
            "port": 0,
            "mount_path": "/mcp",
            "allow_rearm": allow_rearm,
            "keepalive_idle_s": None,
        },
    }


def test_zero_regression_no_vendor_profiles_exposes_only_v2_tools():
    conn = ExecutionConnectionV2(_DummyExecRpc(), token="tok", allow_rearm=True)
    names = [t.name for t in conn.list_tools()]
    expected = [t.name for t in execution_tools_v2(allow_rearm=True, keeper=False)]
    assert names == expected
    assert not any(n.startswith("robot_vendor_") for n in names)


def test_vendor_tools_rearm_gating():
    without_rearm = {t.name for t in vendor_tools(allow_rearm=False)}
    assert without_rearm == {
        "robot_vendor_discover",
        "robot_vendor_state",
        "robot_vendor_invoke",
        "robot_vendor_estop",
    }
    with_rearm = {t.name for t in vendor_tools(allow_rearm=True)}
    assert with_rearm == without_rearm | {"robot_vendor_rearm"}


def test_host_config_rejects_both_profiles_and_vendor_profiles_empty(tmp_path: Path):
    raw = _vendor_only_host_raw(tmp_path)
    raw["vendor_profiles"] = []
    with pytest.raises(ValueError):
        parse_config(raw, base=tmp_path)

    raw2 = _vendor_only_host_raw(tmp_path)
    del raw2["vendor_profiles"]
    with pytest.raises(ValueError):
        parse_config(raw2, base=tmp_path)


def test_mixed_host_exposes_both_v2_and_vendor_tools():
    async def _run():
        transport = FakeFleetTransport()
        verifier = StaticTokenVerifier({"tok": Principal("op")})
        policy = Policy([Grant("op", "sim-*", verb_allow=("robot.*", "vendor.acme.h1.*"))])
        vendor_rpc = await build_vendor_rpc(
            [_profile_dict("sim-bot-001")],
            verifier=verifier,
            policy=policy,
            transport_factory=lambda _p: transport,
        )
        try:
            conn = ExecutionConnectionV2(_DummyExecRpc(), token="tok", allow_rearm=True, vendor_rpc=vendor_rpc)
            names = {t.name for t in conn.list_tools()}
            assert "robot_v2_discover" in names
            assert "robot_vendor_discover" in names
            assert "robot_vendor_rearm" in names
            res = await conn.call("robot_vendor_discover", {})
            assert res.isError is False
            assert res.structuredContent["status"] == "ok"
            assert res.structuredContent["value"][0]["robot_id"] == "sim-bot-001"
        finally:
            await vendor_rpc.halt_all()

    asyncio.run(_run())


def test_vendor_only_host_http_full_lifecycle_and_shutdown(tmp_path: Path):
    asyncio.run(_run_vendor_only_http(tmp_path))


async def _run_vendor_only_http(tmp_path: Path) -> None:
    transport = FakeFleetTransport()
    config = parse_config(_vendor_only_host_raw(tmp_path, allow_rearm=True), base=tmp_path)
    ready_url: asyncio.Future[str] = asyncio.get_running_loop().create_future()
    started_host: list[Host] = []

    def on_ready(url: str) -> None:
        if not ready_url.done():
            ready_url.set_result(url)

    server_task = asyncio.create_task(
        run(
            config,
            environ={"VENDOR_TEST_TOKEN": "secret-tok"},
            vendor_transport_factory=lambda _p: transport,
            ready=on_ready,
            started=started_host.append,
        )
    )
    try:
        url = await asyncio.wait_for(ready_url, timeout=5.0)
        transport.push("capabilities", _capabilities_advert("sim-bot-001"))
        transport.push("sim-bot-001/state", {"source": "sim-bot-001", "data": {"mode": "STAND"}})

        async with httpx.AsyncClient(headers={"Authorization": "Bearer secret-tok"}) as http:
            async with streamable_http_client(url, http_client=http) as (read, write, _):
                async with ClientSession(read, write) as session:
                    await session.initialize()
                    tools = await session.list_tools()
                    tool_names = {t.name for t in tools.tools}
                    assert tool_names == {
                        "robot_vendor_discover",
                        "robot_vendor_state",
                        "robot_vendor_invoke",
                        "robot_vendor_estop",
                        "robot_vendor_rearm",
                    }

                    # Poll until capabilities advert processed
                    for _ in range(30):
                        disc = await session.call_tool("robot_vendor_discover", {})
                        assert disc.isError is False
                        if disc.structuredContent["value"][0]["online"]:
                            break
                        await asyncio.sleep(0.02)
                    assert disc.structuredContent["value"][0]["online"] is True
                    assert disc.structuredContent["value"][0]["latched"] is True

                    # Read state
                    st = await session.call_tool("robot_vendor_state", {"robot_id": "sim-bot-001"})
                    assert st.isError is False
                    assert st.structuredContent["value"]["state"]["mode"] == "STAND"

                    # Motion blocked while latched
                    blocked = await session.call_tool(
                        "robot_vendor_invoke",
                        {
                            "robot_id": "sim-bot-001",
                            "verb": "vendor.acme.h1.motion.step",
                            "params": {"dx": 0.1},
                        },
                    )
                    assert blocked.isError is True
                    assert blocked.structuredContent["error"]["code"] == "STOP_LATCHED"

                    # Invalid extra argument rejected at MCP schema boundary
                    bad_arg = await session.call_tool(
                        "robot_vendor_invoke",
                        {"robot_id": "sim-bot-001", "verb": "vendor.acme.h1.diagnostics.ping", "params": {}, "extra": 1},
                    )
                    assert bad_arg.isError is True

                    # Rearm clears latch
                    rearm = await session.call_tool(
                        "robot_vendor_rearm",
                        {"robot_id": "sim-bot-001", "reason": "test_rearm"},
                    )
                    assert rearm.isError is False
                    assert rearm.structuredContent["value"]["latched"] is False

                    # Motion now succeeds
                    moved = await session.call_tool(
                        "robot_vendor_invoke",
                        {
                            "robot_id": "sim-bot-001",
                            "verb": "vendor.acme.h1.motion.step",
                            "params": {"dx": 0.2},
                        },
                    )
                    assert moved.isError is False
                    assert moved.structuredContent["status"] == "ok"

                    # E-stop re-latches
                    stopped = await session.call_tool(
                        "robot_vendor_estop",
                        {"robot_id": "sim-bot-001", "reason": "test_estop"},
                    )
                    assert stopped.isError is False
                    assert stopped.structuredContent["value"]["latched"] is True

        # Signal shutdown and verify SERVICE_STOPPING + halt_all()
        assert len(started_host) == 1
        host = started_host[0]
        host.stopping.set()
        await asyncio.wait_for(server_task, timeout=5.0)
        assert transport.closed is True
        sent_verbs = [e["verb"] for e in transport.sent]
        assert "robot.estop" in sent_verbs
        assert "robot.release_control" in sent_verbs
    finally:
        if not server_task.done():
            if started_host:
                started_host[0].stopping.set()
            server_task.cancel()
            with pytest.raises((asyncio.CancelledError, Exception)):
                await server_task


def test_connection_rejects_nan_in_vendor_invoke():
    async def _run():
        transport = FakeFleetTransport()
        verifier = StaticTokenVerifier({"tok": Principal("op")})
        policy = Policy([Grant("op", "sim-*", verb_allow=("robot.*", "vendor.acme.h1.*"))])
        vendor_rpc = await build_vendor_rpc(
            [_profile_dict("sim-bot-001")],
            verifier=verifier,
            policy=policy,
            transport_factory=lambda _p: transport,
        )
        try:
            conn = ExecutionConnectionV2(None, token="tok", allow_rearm=True, vendor_rpc=vendor_rpc)
            res = await conn.call(
                "robot_vendor_invoke",
                {"robot_id": "sim-bot-001", "verb": "vendor.acme.h1.diagnostics.ping", "params": {"x": float("nan")}},
            )
            assert res.isError is True
            assert res.structuredContent["error"]["code"] == "INVALID_ARGUMENT"

            extra = await conn.call(
                "robot_vendor_invoke",
                {"robot_id": "sim-bot-001", "verb": "vendor.acme.h1.diagnostics.ping", "params": {}, "extra": 1},
            )
            assert extra.isError is True
            assert extra.structuredContent["error"]["code"] == "INVALID_ARGUMENT"
        finally:
            await vendor_rpc.halt_all()

    asyncio.run(_run())


def test_vendor_only_config_rejects_unused_exec_fields(tmp_path: Path):
    """Important #7: vendor-only host config refuses unused/malformed exec-only keys."""
    raw = _vendor_only_host_raw(tmp_path)
    raw["store"] = "not-an-object"
    with pytest.raises(ValueError):
        parse_config(raw, base=tmp_path)


def test_host_halt_preserves_supervision_failure_as_cause(tmp_path: Path):
    """Important #6: Host._halt preserves supervision failure as __cause__ when coordinator drain also fails."""
    import contextlib

    class _BoomCoordinator:
        class sessions:
            @staticmethod
            def invalidate(_reason: str) -> None:
                pass

        async def supervise(self) -> None:
            raise RuntimeError("supervision_boom")

        async def reconcile(self) -> None:
            await asyncio.sleep(10)

        async def poll(self) -> None:
            raise RuntimeError("poll_boom")

        async def drain(self) -> None:
            pass

    class _RecorderVendorRpc:
        def __init__(self) -> None:
            self.halted = False

        async def halt_all(self) -> None:
            self.halted = True

    async def _run():
        cfg = parse_config(_vendor_only_host_raw(tmp_path), base=tmp_path)
        vrpc = _RecorderVendorRpc()
        host = Host(cfg, _BoomCoordinator(), None, {}, contextlib.AsyncExitStack(), vendor_rpc=vrpc)
        host._supervisor = asyncio.create_task(host._supervise())
        await asyncio.sleep(0.02)
        with pytest.raises(RuntimeError, match="poll_boom") as exc:
            await host.close()
        assert isinstance(exc.value.__cause__, RuntimeError)
        assert "supervision_boom" in str(exc.value.__cause__)
        assert vrpc.halted is True

    asyncio.run(_run())
