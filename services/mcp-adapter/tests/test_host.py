"""The runnable robot-exec/2 MCP host: strict config, loopback-only HTTP over a real socket, and the CLI on stdio
against a loopback arm-exec/2 fake. Simulated arm throughout; no hardware, no network interface."""
import asyncio
import contextlib
import copy
import json
import os
from pathlib import Path
import sys

import pytest

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'services/robot-gateway/tests'))

MS = 1_000_000
SETTINGS = dict(session_timeout_ns=3_000 * MS, heartbeat_interval_ns=1_000 * MS, gate_lease_ns=100 * MS,
                renewal_period_ns=40 * MS, provider_timeout_s=1.0)


def config_dict(tmp_path, *, transport="http", **mcp):
    from execution.test_arm_only import arm_only_profile
    (tmp_path / "arm.json").write_text(json.dumps(arm_only_profile()))
    options = dict(transport="http", host="127.0.0.1", port=0, mount_path="/mcp") if transport == "http" else \
        dict(transport="stdio", principal="proxy")
    options.update(allow_rearm=False, keepalive_idle_s=None)
    options.update(mcp)
    return dict(
        profiles=["arm.json"],
        store=dict(path="state/tasks.sqlite", namespace_ttl_ns=30_000 * MS, history_ttl_ns=60_000 * MS, max_tasks=100),
        clock=dict(suspend_tolerance_ns=100 * MS),
        settings=dict(SETTINGS),
        principals=[dict(subject="proxy", token_env="P12C_HOST_TEST_TOKEN")],
        grants=[dict(principal="proxy", robot_glob="r1", verb_allow=["execution.*"])],
        supervise_period_s=0.02,
        mcp=options,
    )


def parse(tmp_path, raw):
    from mcp_adapter.host import parse_config
    (tmp_path / "state").mkdir(exist_ok=True)
    return parse_config(raw, base=tmp_path)


def test_config_is_strict_and_never_defaults_a_deployment_value(tmp_path):
    good = config_dict(tmp_path)
    config = parse(tmp_path, good)
    assert config.store["path"] == tmp_path / "state/tasks.sqlite" and config.profiles[0]["robot_id"] == "r1"

    def refused(change, needle):
        raw = copy.deepcopy(good)
        change(raw)
        with pytest.raises(ValueError) as error:
            parse(tmp_path, raw)
        assert needle in str(error.value), str(error.value)
    for host in ("0.0.0.0", "192.0.2.1", "::", ""):
        refused(lambda r, h=host: r["mcp"].update(host=h), "loopback")
    refused(lambda r: r.pop("supervise_period_s"), "missing")
    refused(lambda r: r["mcp"].pop("keepalive_idle_s"), "missing")
    refused(lambda r: r["mcp"].pop("allow_rearm"), "missing")
    refused(lambda r: r["store"].pop("max_tasks"), "missing")
    refused(lambda r: r.update(extra=1), "unknown")
    refused(lambda r: r["principals"][0].update(token="inline-secret"), "unknown")       # tokens never inline
    refused(lambda r: r["mcp"].update(allow_rearm="yes"), "allow_rearm")
    refused(lambda r: r["mcp"].update(keepalive_idle_s=0), "keepalive_idle_s")
    refused(lambda r: r["mcp"].update(port=70000), "port")
    refused(lambda r: r["mcp"].update(transport="sse"), "transport")
    refused(lambda r: r["clock"].update(suspend_tolerance_ns=0), "suspend_tolerance_ns")
    refused(lambda r: r.update(supervise_period_s=float("nan")), "supervise_period_s")
    refused(lambda r: r["principals"].append(dict(subject="proxy", token_env="OTHER")), "duplicate")
    stdio = config_dict(tmp_path, transport="stdio")
    assert parse(tmp_path, stdio).mcp["principal"] == "proxy"
    stdio["mcp"]["principal"] = "someone-else"
    with pytest.raises(ValueError):
        parse(tmp_path, stdio)


def test_tokens_come_from_the_environment(tmp_path):
    from mcp_adapter.host import build_host
    config = parse(tmp_path, config_dict(tmp_path))
    with pytest.raises(ValueError) as error:
        asyncio.run(build_host(config, environ={}))
    assert "P12C_HOST_TEST_TOKEN" in str(error.value)


def _latch_reasons(tmp_path) -> set:
    """The stored latch reasons, read from the store file (after the host exited). Only the shutdown's own revoke
    (sessions.invalidate) records host_shutdown: startup records service_restart."""
    import sqlite3
    db = sqlite3.connect(tmp_path / "state" / "tasks.sqlite")
    try:
        return {reason for (reason,) in db.execute("SELECT reason FROM resources")}
    finally:
        db.close()


def _cli_files(tmp_path, port, raw):
    profile = json.loads((tmp_path / "arm.json").read_text())
    profile["components"][0]["endpoint"].update(port=port, token_env="P12C_HOST_TEST_ARM_TOKEN")
    (tmp_path / "arm.json").write_text(json.dumps(profile))
    (tmp_path / "state").mkdir(exist_ok=True)
    (tmp_path / "host.json").write_text(json.dumps(raw))
    return dict(os.environ, P12C_HOST_TEST_TOKEN="tok", P12C_HOST_TEST_ARM_TOKEN="arm-secret",
                PYTHONPATH=os.pathsep.join(sys.path))


async def _announced(process) -> str:
    """The host's readiness line on stderr: {"mcp": <url or "stdio">}."""
    while True:
        line = await asyncio.wait_for(process.stderr.readline(), 30)
        assert line, "the host exited before announcing it serves"
        with contextlib.suppress(ValueError, AttributeError):
            announced = json.loads(line).get("mcp")
            if announced:
                return announced


def _arm_factory(fakes):
    from execution.fake_arm_exec import FakeArmExec
    from execution.test_aggregation import ARM_MANAGED
    from robot_gateway.providers.arm_execution import ArmProvider

    async def factory(component, *, robot_id, clock, resources, simulated):
        fakes.append(FakeArmExec(clock, copy.deepcopy(ARM_MANAGED["payload"]), robot_id=robot_id))
        return await ArmProvider.connect(component, robot_id=robot_id, clock=clock, resources=resources,
                                         simulated=simulated, rpc=fakes[-1])
    return factory


@pytest.mark.anyio
async def test_http_host_serves_robot_v2_on_a_real_loopback_socket(tmp_path):
    import httpx
    from mcp.client.session import ClientSession
    from mcp.client.streamable_http import streamable_http_client
    from open_robot_sdk.testing import FakeClock
    from mcp_adapter.host import run

    config = parse(tmp_path, config_dict(tmp_path, allow_rearm=True, keepalive_idle_s=60))
    fakes, hosts, urls = [], [], asyncio.Queue()
    clock = FakeClock(boot_id="test-boot", now_ns=1_000 * MS)
    serving = asyncio.get_running_loop().create_task(run(
        config, environ={"P12C_HOST_TEST_TOKEN": "tok"}, clock=clock, arm_provider_factory=_arm_factory(fakes),
        ready=urls.put_nowait, started=hosts.append))
    try:
        url = await asyncio.wait_for(urls.get(), 20)
        assert url.startswith("http://127.0.0.1:") and url.endswith("/mcp/")
        (host,) = hosts
        unauthenticated = await httpx.AsyncClient().post(url, json={})
        assert unauthenticated.status_code == 401
        http = httpx.AsyncClient(headers={"Authorization": "Bearer tok"})
        async with streamable_http_client(url, http_client=http) as (read, write, _):
            async with ClientSession(read, write) as session:
                await session.initialize()
                listed = {t.name for t in (await session.list_tools()).tools}
                assert "robot_v2_rearm" in listed and "robot_v2_heartbeat" not in listed   # host options applied
                described = await session.call_tool("robot_v2_describe", dict(robot_id="r1", params={}))
                assert described.isError is False and described.structuredContent["value"]["robot_id"] == "r1"
                bound = await session.call_tool("robot_v2_binding", dict(robot_id="r1", params=dict(resource="arm")))
                assert bound.structuredContent["value"]["backend_instance"] == fakes[0].binding["backend_instance"]
                fresh = bound.structuredContent["value"]       # #29: a fresh gateway is latched, with its reason
                assert fresh["latched"] is True and fresh["latch_reason"] and int(fresh["control_epoch"]) >= 1
                opened = await session.call_tool("robot_v2_open_session", dict(robot_id="r1", params={}))
                sid = opened.structuredContent["value"]["session_id"]
        # The server ends the MCP session after the client's DELETE, asynchronously: wait for it, bounded.
        for _ in range(1000):
            if host.coordinator.sessions._sessions[sid].released:
                break
            await asyncio.sleep(0.01)
        assert host.coordinator.sessions._sessions[sid].released          # the MCP session's end released it
        assert host.coordinator.sessions.resource("r1", "arm").latched     # the host never arms a robot
    finally:
        if hosts:
            hosts[0].stopping.set()
        await asyncio.wait_for(serving, 20)


async def _rearmed_and_claimed(session, clock):
    """Rearm the arm's stop domain with the gateway's stop proof (expected_epoch from robot_v2_binding), then open a
    session and claim the arm: a robot that would move if the host kept serving it."""
    epoch = (await session.call_tool("robot_v2_binding", dict(robot_id="r1", params=dict(resource="arm")))
             ).structuredContent["value"]["control_epoch"]
    for _ in range(200):
        clock.advance_ns(20 * MS)                           # the stillness window after the startup revoke
        await asyncio.sleep(0.03)                           # let the supervision loop reconcile it
        rearmed = await session.call_tool("robot_v2_rearm", dict(robot_id="r1", params=dict(
            resource="arm", expected_epoch=epoch, reason="host shutdown test")))
        if not rearmed.isError:
            break
    assert not rearmed.isError, rearmed.structuredContent
    sid = (await session.call_tool("robot_v2_open_session", dict(robot_id="r1", params={}))
           ).structuredContent["value"]["session_id"]
    claimed = await session.call_tool("robot_v2_claim", dict(robot_id="r1", params=dict(session_id=sid,
                                                                                        resources=["arm"])))
    assert not claimed.isError, claimed.structuredContent
    return sid


@pytest.mark.anyio
async def test_a_stop_with_a_client_still_connected_revokes_every_claim_and_exits(tmp_path):
    """Review 2026-12-08 #2/#5: the host revokes before uvicorn waits on open MCP streams (a connected client keeps
    its GET stream open), and it exits without waiting for that client. The arm was rearmed and claimed first, so the
    revoke and the latch are the shutdown's own."""
    import httpx
    from mcp.client.session import ClientSession
    from mcp.client.streamable_http import streamable_http_client
    from open_robot_sdk.testing import FakeClock
    from mcp_adapter.host import run

    config = parse(tmp_path, config_dict(tmp_path, allow_rearm=True, keepalive_idle_s=60))
    fakes, hosts, urls = [], [], asyncio.Queue()
    clock = FakeClock(boot_id="test-boot", now_ns=1_000 * MS)
    serving = asyncio.get_running_loop().create_task(run(
        config, environ={"P12C_HOST_TEST_TOKEN": "tok"}, clock=clock, arm_provider_factory=_arm_factory(fakes),
        ready=urls.put_nowait, started=hosts.append))
    claimed, release = asyncio.Event(), asyncio.Event()

    async def client(url):
        http = httpx.AsyncClient(headers={"Authorization": "Bearer tok"})
        async with streamable_http_client(url, http_client=http) as (read, write, _):
            async with ClientSession(read, write) as session:
                await session.initialize()
                await _rearmed_and_claimed(session, clock)
                claimed.set()
                await release.wait()                        # holds the MCP session and its streams open
    connected = None
    try:
        url = await asyncio.wait_for(urls.get(), 20)
        (host,) = hosts
        connected = asyncio.get_running_loop().create_task(client(url))
        await asyncio.wait_for(claimed.wait(), 30)
        assert not fakes[0].latched and not host.coordinator.sessions.resource("r1", "arm").latched
        mark = len(fakes[0].calls)
        host.stopping.set()                                 # a signal or a supervision failure, client connected
        await asyncio.wait_for(asyncio.shield(serving), 15)
        assert any(op == "revoke" for op, _ in fakes[0].calls[mark:]) and fakes[0].latched
        assert host.coordinator.sessions.resource("r1", "arm").latched
    finally:
        release.set()
        if connected is not None:
            connected.cancel()
            await asyncio.gather(connected, return_exceptions=True)
        if hosts:
            hosts[0].stopping.set()
        if not serving.done():
            serving.cancel()
        await asyncio.gather(serving, return_exceptions=True)


@pytest.mark.anyio
async def test_a_supervision_failure_during_startup_never_serves(tmp_path):
    """Review 2026-12-08 #1: the first supervision poll fails while uvicorn starts: the host must not go on serving
    without a supervisor. run() ends with the failure, no URL is announced, and the shutdown still revokes."""
    from open_robot_sdk.testing import FakeClock
    from mcp_adapter.host import run

    config = parse(tmp_path, config_dict(tmp_path))
    fakes, urls, marks = [], [], []
    clock = FakeClock(boot_id="test-boot", now_ns=1_000 * MS)

    def started(host):
        real, polls = host.coordinator.supervise, []

        async def first_poll_fails():
            polls.append(1)
            if len(polls) == 1:
                marks.append(len(fakes[0].calls))
                raise RuntimeError("supervision broke")
            return await real()
        host.coordinator.supervise = first_poll_fails
    serving = asyncio.get_running_loop().create_task(run(
        config, environ={"P12C_HOST_TEST_TOKEN": "tok"}, clock=clock, arm_provider_factory=_arm_factory(fakes),
        ready=urls.append, started=started))
    try:
        done, _ = await asyncio.wait({serving}, timeout=10)
        assert serving in done, "the host kept serving after its supervision failed"   # ends by itself
    finally:
        if not serving.done():
            serving.cancel()
            await asyncio.gather(serving, return_exceptions=True)
    with pytest.raises(RuntimeError, match="supervision broke"):
        serving.result()
    assert urls == []                                       # never announced, never served
    assert fakes[0].latched and _latch_reasons(tmp_path) == {"host_shutdown"}   # the shutdown's own revoke


@pytest.mark.anyio
async def test_nothing_reaches_the_gateway_once_the_host_is_stopping(tmp_path):
    from open_robot_sdk.testing import FakeClock
    from mcp_adapter.connection import ExecutionConnectionV2
    from mcp_adapter.host import build_host

    config = parse(tmp_path, config_dict(tmp_path))
    fakes = []
    host = await build_host(config, environ={"P12C_HOST_TEST_TOKEN": "tok"},
                            clock=FakeClock(boot_id="test-boot", now_ns=1_000 * MS), arm_provider_factory=_arm_factory(fakes))
    try:
        conn = ExecutionConnectionV2(host.rpc, token="tok")
        assert not (await conn.call("robot_v2_describe", dict(robot_id="r1", params={}))).isError
        host.stopping.set()
        sessions = len(host.coordinator.sessions._sessions)
        refused = await conn.call("robot_v2_open_session", dict(robot_id="r1", params={}))
        assert refused.isError and refused.structuredContent["error"]["code"] == "SERVICE_STOPPING"
        assert len(host.coordinator.sessions._sessions) == sessions
        bound = await conn.call("robot_v2_binding", dict(robot_id="r1", params=dict(resource="arm")))
        assert bound.isError and bound.structuredContent["error"]["code"] == "SERVICE_STOPPING"   # reads too
        from open_robot_sdk.errors import SdkError
        with pytest.raises(SdkError) as raw:                # the raw-frame entry is gated as well
            await host.rpc.handle_bytes("tok", b"{}", route_robot="r1")
        assert raw.value.code == "SERVICE_STOPPING"
    finally:
        await host.close()


@pytest.mark.anyio
async def test_a_failed_revoke_is_reported_and_the_store_still_closes(tmp_path):
    import sqlite3
    from open_robot_sdk.testing import FakeClock
    from mcp_adapter.host import build_host

    config = parse(tmp_path, config_dict(tmp_path))
    host = await build_host(config, environ={"P12C_HOST_TEST_TOKEN": "tok"},
                            clock=FakeClock(boot_id="test-boot", now_ns=1_000 * MS), arm_provider_factory=_arm_factory([]))

    async def broken():
        raise RuntimeError("revoke poll broke")
    host.coordinator.poll = broken
    with pytest.raises(RuntimeError, match="revoke poll broke"):
        await host.close()
    with pytest.raises(sqlite3.ProgrammingError):           # closed, not leaked
        host.coordinator.store.resource_status("r1", "arm")


def _udp_arm(clock, token):
    """A loopback arm-exec/2 authority over UDP (the FakeArmExec state machine), for the CLI subprocess."""
    from execution.fake_arm_exec import FakeArmExec, Fault
    from execution.test_aggregation import ARM_MANAGED
    from robot_gateway.providers.arm_execution_wire import encode_message, parse_message
    fake = FakeArmExec(clock, copy.deepcopy(ARM_MANAGED["payload"]), robot_id="r1")

    class Server(asyncio.DatagramProtocol):
        def connection_made(self, transport):
            self.transport = transport

        def datagram_received(self, data, addr):
            try:
                request = parse_message("ArmRequest", data).value
            except Exception:
                return
            if request.get("token") != token:
                reply = dict(v="arm-exec/2", id="invalid", ok=False, value=None, error=dict(code="BAD_REQUEST"))
            else:
                fake.calls.append((request["op"], copy.deepcopy(request["params"])))
                fake.tick()
                try:
                    reply = dict(v="arm-exec/2", id=request["id"], ok=True,
                                 value=getattr(fake, "_" + request["op"])(request["params"]))
                except Fault as fault:
                    reply = dict(v="arm-exec/2", id=request["id"], ok=False, value=None, error=fault.error)
            self.transport.sendto(encode_message("ArmReply", reply), addr)
    return fake, Server


@pytest.mark.anyio
async def test_cli_serves_stdio_against_a_loopback_arm(tmp_path):
    from mcp import StdioServerParameters
    from mcp.client.session import ClientSession
    from mcp.client.stdio import stdio_client
    from robot_gateway.execution.clock import SystemClock

    fake, Server = _udp_arm(SystemClock(suspend_tolerance_ns=100 * MS), "arm-secret")
    transport, _ = await asyncio.get_running_loop().create_datagram_endpoint(Server, local_addr=("127.0.0.1", 0))
    try:
        raw = config_dict(tmp_path, transport="stdio")
        profile = json.loads((tmp_path / "arm.json").read_text())
        profile["components"][0]["endpoint"].update(port=transport.get_extra_info("sockname")[1],
                                                     token_env="P12C_HOST_TEST_ARM_TOKEN")
        (tmp_path / "arm.json").write_text(json.dumps(profile))
        (tmp_path / "state").mkdir(exist_ok=True)
        (tmp_path / "host.json").write_text(json.dumps(raw))
        env = dict(os.environ, P12C_HOST_TEST_TOKEN="tok", P12C_HOST_TEST_ARM_TOKEN="arm-secret",
                   PYTHONPATH=os.pathsep.join(sys.path))
        server = StdioServerParameters(command=sys.executable, args=["-m", "mcp_adapter.host", "serve", "--config",
                                                                     str(tmp_path / "host.json")], env=env)
        async with stdio_client(server) as (read, write):
            async with ClientSession(read, write) as session:
                await asyncio.wait_for(session.initialize(), 30)
                listed = {t.name for t in (await session.list_tools()).tools}
                assert "robot_v2_heartbeat" in listed and "robot_v2_rearm" not in listed
                described = await session.call_tool("robot_v2_describe", dict(robot_id="r1", params={}))
                assert described.isError is False, described.structuredContent
                assert [c["resource"] for c in described.structuredContent["value"]["components"]] == ["arm", "gripper"]
                bound = await session.call_tool("robot_v2_binding", dict(robot_id="r1", params=dict(resource="arm")))
                assert bound.structuredContent["value"]["boot_id"] == fake.binding["boot_id"]
                mark = len(fake.calls)                      # the startup revoke is before this
        assert any(op == "revoke" for op, _ in fake.calls[mark:]) and fake.latched
        assert _latch_reasons(tmp_path) == {"host_shutdown"}                    # the shutdown's own revoke
    finally:
        transport.close()


@pytest.mark.anyio
@pytest.mark.parametrize("signame", ["SIGINT", "SIGTERM"])
async def test_cli_http_stops_the_robots_and_exits_on_a_signal_with_a_client_connected(tmp_path, signame):
    """The deployed path: `mcp-adapter serve` over HTTP, an MCP client connected (its GET stream open), then SIGINT or
    SIGTERM. The process revokes every claim and exits on its own, without waiting for the client."""
    import signal
    import httpx
    from mcp.client.session import ClientSession
    from mcp.client.streamable_http import streamable_http_client
    from robot_gateway.execution.clock import SystemClock

    fake, Server = _udp_arm(SystemClock(suspend_tolerance_ns=100 * MS), "arm-secret")
    transport, _ = await asyncio.get_running_loop().create_datagram_endpoint(Server, local_addr=("127.0.0.1", 0))
    process = None
    try:
        raw = config_dict(tmp_path)
        profile = json.loads((tmp_path / "arm.json").read_text())
        profile["components"][0]["endpoint"].update(port=transport.get_extra_info("sockname")[1],
                                                     token_env="P12C_HOST_TEST_ARM_TOKEN")
        (tmp_path / "arm.json").write_text(json.dumps(profile))
        (tmp_path / "state").mkdir(exist_ok=True)
        (tmp_path / "host.json").write_text(json.dumps(raw))
        env = dict(os.environ, P12C_HOST_TEST_TOKEN="tok", P12C_HOST_TEST_ARM_TOKEN="arm-secret",
                   PYTHONPATH=os.pathsep.join(sys.path))
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "mcp_adapter.host", "serve", "--config", str(tmp_path / "host.json"),
            env=env, stdin=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE)
        url = None
        while url is None:
            line = await asyncio.wait_for(process.stderr.readline(), 30)
            assert line, "the host exited before announcing its URL"
            with contextlib.suppress(ValueError):
                url = json.loads(line).get("mcp")
        http = httpx.AsyncClient(headers={"Authorization": "Bearer tok"})
        async with streamable_http_client(url, http_client=http) as (read, write, _):
            async with ClientSession(read, write) as session:
                await asyncio.wait_for(session.initialize(), 30)
                opened = await session.call_tool("robot_v2_open_session", dict(robot_id="r1", params={}))
                assert not opened.isError, opened.structuredContent
                mark = len(fake.calls)
                process.send_signal(getattr(signal, signame))
                code = await asyncio.wait_for(process.wait(), 20)   # the client is still connected here
        assert code == 0, (await process.stderr.read()).decode()[-2000:]
        assert any(op == "revoke" for op, _ in fake.calls[mark:]) and fake.latched
        assert _latch_reasons(tmp_path) == {"host_shutdown"}                    # the shutdown's own revoke
    finally:
        if process is not None and process.returncode is None:
            process.kill()
            await process.wait()
        transport.close()


@pytest.mark.anyio
@pytest.mark.parametrize("signame", ["SIGINT", "SIGTERM"])
async def test_cli_stdio_stops_the_robots_and_exits_on_a_signal_with_stdin_held_open(tmp_path, signame):
    """Re-review 2026-12-08 #1: under stdio the MCP stdin reader blocks in a thread no cancellation interrupts. A
    signal while the client keeps stdin open must still revoke every claim at once and end the process."""
    import signal
    from robot_gateway.execution.clock import SystemClock

    fake, Server = _udp_arm(SystemClock(suspend_tolerance_ns=100 * MS), "arm-secret")
    transport, _ = await asyncio.get_running_loop().create_datagram_endpoint(Server, local_addr=("127.0.0.1", 0))
    process = None
    try:
        env = _cli_files(tmp_path, transport.get_extra_info("sockname")[1], config_dict(tmp_path, transport="stdio"))
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "mcp_adapter.host", "serve", "--config", str(tmp_path / "host.json"), env=env,
            stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        assert await _announced(process) == "stdio"
        process.send_signal(getattr(signal, signame))       # stdin stays open: an idle client
        code = await asyncio.wait_for(process.wait(), 20)
        assert code == 0, (await process.stderr.read()).decode()[-2000:]
        assert fake.latched and _latch_reasons(tmp_path) == {"host_shutdown"}
    finally:
        if process is not None and process.returncode is None:
            process.kill()
            await process.wait()
        transport.close()


@pytest.mark.anyio
async def test_an_embedded_run_survives_uvicorns_signal_reraise_and_revokes(tmp_path):
    """Re-review 2026-12-08 #5: run() used directly (not the CLI) under SIGTERM. uvicorn re-raises the signal after
    serving; it must not kill the process before the revoke and the store close."""
    import signal
    from robot_gateway.execution.clock import SystemClock

    fake, Server = _udp_arm(SystemClock(suspend_tolerance_ns=100 * MS), "arm-secret")
    transport, _ = await asyncio.get_running_loop().create_datagram_endpoint(Server, local_addr=("127.0.0.1", 0))
    process = None
    try:
        env = _cli_files(tmp_path, transport.get_extra_info("sockname")[1], config_dict(tmp_path))
        script = ("import asyncio, json, sys\n"
                  "from mcp_adapter.host import load_config, run\n"
                  "asyncio.run(run(load_config(sys.argv[1]),\n"
                  "                ready=lambda url: print(json.dumps(dict(mcp=url)), file=sys.stderr, flush=True)))\n")
        process = await asyncio.create_subprocess_exec(
            sys.executable, "-c", script, str(tmp_path / "host.json"), env=env,
            stdin=asyncio.subprocess.DEVNULL, stderr=asyncio.subprocess.PIPE)
        assert (await _announced(process)).startswith("http://127.0.0.1:")
        process.send_signal(signal.SIGTERM)
        code = await asyncio.wait_for(process.wait(), 20)
        assert code == 0, (await process.stderr.read()).decode()[-2000:]
        assert fake.latched and _latch_reasons(tmp_path) == {"host_shutdown"}
    finally:
        if process is not None and process.returncode is None:
            process.kill()
            await process.wait()
        transport.close()


@pytest.mark.anyio
async def test_run_puts_back_the_signal_handlers_it_found(tmp_path):
    """An embedding application keeps its own SIGINT/SIGTERM handlers after run() returns."""
    import signal
    from open_robot_sdk.testing import FakeClock
    from mcp_adapter.host import run

    def embedder(number, frame):
        pass
    config = parse(tmp_path, config_dict(tmp_path))
    before = {n: signal.getsignal(n) for n in (signal.SIGINT, signal.SIGTERM)}
    try:
        for n in before:
            signal.signal(n, embedder)
        await asyncio.wait_for(run(config, environ={"P12C_HOST_TEST_TOKEN": "tok"},
                                   clock=FakeClock(boot_id="test-boot", now_ns=1_000 * MS),
                                   arm_provider_factory=_arm_factory([]), started=lambda host: host.stopping.set()), 20)
        assert {n: signal.getsignal(n) for n in before} == {n: embedder for n in before}
    finally:
        for n, handler in before.items():
            signal.signal(n, handler)


@pytest.mark.anyio
async def test_supervise_does_not_wait_behind_slow_reconcile(tmp_path):
    """Supervision (refresh, lease renew, health) runs concurrently with reconcile() so slow backend lookups or stop
    settlement never starve short base lease TTLs."""
    from open_robot_sdk.testing import FakeClock
    from mcp_adapter.host import build_host

    cfg = config_dict(tmp_path)
    cfg["supervise_period_s"] = 0.01
    config = parse(tmp_path, cfg)
    host = await build_host(config, environ={"P12C_HOST_TEST_TOKEN": "tok"},
                            clock=FakeClock(boot_id="test-boot", now_ns=1_000 * MS),
                            arm_provider_factory=_arm_factory([]))
    release_reconcile = asyncio.Event()
    reconcile_entered = asyncio.Event()
    supervise_ticks = 0

    async def slow_reconcile():
        reconcile_entered.set()
        await release_reconcile.wait()

    async def count_supervise():
        nonlocal supervise_ticks
        supervise_ticks += 1

    host.coordinator.reconcile = slow_reconcile
    host.coordinator.supervise = count_supervise
    try:
        host.start()
        await asyncio.wait_for(reconcile_entered.wait(), 5)
        await asyncio.sleep(0.08)
        assert supervise_ticks >= 3, f"supervise starved behind reconcile: {supervise_ticks} ticks"
    finally:
        release_reconcile.set()
        await host.close()


@pytest.mark.anyio
async def test_base_only_v2_robot_served_over_mcp_v2(tmp_path):
    """A standalone mobile base using robot-exec/2 (components=[base]) is served over robot_v2_* MCP tools."""
    from open_robot_sdk.testing import FakeClock
    from mcp_adapter.connection import ExecutionConnectionV2
    from mcp_adapter.host import build_host
    from execution.test_aggregation import SETTINGS
    from execution.test_base_only_v2 import BaseV2Rpc, base_only_profile
    from robot_gateway.execution.store import TaskStore

    base_prof = base_only_profile()
    (tmp_path / "base.profile.json").write_text(json.dumps(base_prof))
    cfg = config_dict(tmp_path)
    cfg["profiles"] = ["base.profile.json"]
    cfg["settings"] = dict(SETTINGS, max_state_age_ns=500 * MS)
    config = parse(tmp_path, cfg)

    clock = FakeClock(boot_id="test-boot", now_ns=1_000 * MS)
    helper_store = TaskStore(tmp_path / "nav-helper.sqlite", clock=clock,
                             namespace_ttl_ns=60_000 * MS, history_ttl_ns=120_000 * MS, max_tasks=10)
    nav_rpc = BaseV2Rpc(clock, helper_store)
    nav_rpc.binding = dict(nav_rpc.binding, boot_id="test-boot")
    nav_rpc.description = dict(nav_rpc.description, binding=nav_rpc.binding)

    import robot_gateway.providers.nav as nav_mod
    orig_connect = nav_mod.NavProvider.connect

    async def fake_connect(profile, *, clock, rpc=None, **kw):
        return await orig_connect(profile, clock=clock, rpc=nav_rpc, **kw)

    nav_mod.NavProvider.connect = classmethod(lambda cls, profile, *, clock, rpc=None, **kw: fake_connect(profile, clock=clock, rpc=rpc, **kw))
    host = None
    try:
        host = await build_host(config, environ={"P12C_HOST_TEST_TOKEN": "tok"}, clock=clock)
        conn = ExecutionConnectionV2(host.rpc, token="tok")
        desc = await conn.call("robot_v2_describe", dict(robot_id="r1", params={}))
        assert not desc.isError, desc.structuredContent
        assert [c["resource"] for c in desc.structuredContent["value"]["components"]] == ["base"]

        st = await conn.call("robot_v2_read_state", dict(robot_id="r1", params={}))
        assert not st.isError, st.structuredContent
        assert st.structuredContent["value"]["arm"] is None
    finally:
        nav_mod.NavProvider.connect = orig_connect
        if host is not None:
            await host.close()
        helper_store.close()
