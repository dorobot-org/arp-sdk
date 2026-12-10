import asyncio
import os
import signal
import subprocess
import sys
import threading
import time
import pytest


def handle():
    from arp_sdk import TaskHandle
    return TaskHandle(robot_id="r1", task_id="t1", service_epoch="svc1")


def test_sync_wait_releases_gil(stack):
    from arp_sdk.errors import WaitTimeout
    client, transport, _ = stack
    transport.hang("get_task")
    progressed = threading.Event()
    worker = threading.Thread(target=lambda: (time.sleep(0.02), progressed.set()))
    worker.start()
    with pytest.raises(WaitTimeout):
        client.wait_task(handle(), timeout_s=0.08)
    assert progressed.is_set()
    worker.join(timeout=1)
    assert transport.count("request_cancel") == 0


def test_sync_wait_checks_signals(stack):
    client, transport, _ = stack
    transport.hang("get_task")
    timer = threading.Timer(0.03, lambda: os.kill(os.getpid(), signal.SIGINT))
    timer.start()
    try:
        with pytest.raises(KeyboardInterrupt):
            client.wait_task(handle(), timeout_s=10)
    finally:
        timer.cancel()
        timer.join(timeout=1)
    assert transport.count("request_cancel") == 0


def test_async_cancel_sends_no_cancel(stack):
    client, transport, _ = stack
    transport.hang("get_task")
    async def run():
        task = asyncio.create_task(client.asyncio.wait_task(handle(), timeout_s=10))
        for _ in range(100):
            if transport.count("get_task"):
                break
            await asyncio.sleep(0.001)
        assert transport.count("get_task") == 1
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0.01)
    asyncio.run(run())
    assert transport.count("request_cancel") == 0
    assert transport.count("stop") == 0


def test_fork_child_rejects_before_lock(stack):
    client, transport, session = stack
    from arp_sdk.errors import ForkedClientError
    task_handle = handle()
    pid = os.fork()
    if pid == 0:
        signal.alarm(3)
        try:
            for operation in (lambda: client.get_task(task_handle), session._wire, task_handle._wire):
                try:
                    operation()
                except ForkedClientError:
                    continue
                os._exit(2)
            del client
            os._exit(0)
        except BaseException:
            os._exit(3)
    _, status = os.waitpid(pid, 0)
    assert os.waitstatus_to_exitcode(status) == 0
    assert transport.count("release_session") == 0


def test_panic_poison_client(stack, motion):
    from arp_sdk.errors import InternalError
    client, transport, session = stack
    transport.panic("submit_move_to")
    with pytest.raises(InternalError) as captured:
        client.submit_move_to(session, {"namespace_id":"ns1", "sequence":1}, "1", motion)
    assert captured.value.retry_advice == "never"
    assert captured.value.submission == "unknown"
    with pytest.raises(InternalError):
        client.describe("r1")
    count = transport.count("heartbeat")
    time.sleep(0.12)
    assert transport.count("heartbeat") == count


def test_close_cancel_stops_heartbeat(stack):
    client, transport, _ = stack
    transport.hang("release_session")
    async def run():
        task = asyncio.create_task(client.asyncio.close(timeout_s=1))
        for _ in range(100):
            if transport.count("release_session"):
                break
            await asyncio.sleep(0.001)
        assert transport.count("release_session") == 1
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
        await asyncio.sleep(0.01)
    asyncio.run(run())
    count = transport.count("heartbeat")
    time.sleep(0.12)
    assert transport.count("heartbeat") == count


def test_interpreter_exits_with_live_client():
    code = "from arp_sdk import Client; from arp_sdk.testing import ScriptedTransport; c=Client(transport=ScriptedTransport())"
    result = subprocess.run([sys.executable, "-c", code], timeout=5, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert "RuntimeError" not in result.stderr


@pytest.mark.parametrize('closed',[False,True])
def test_subscription_never_owns_controller_heartbeat(session_value,closed):
    import gc,weakref
    from arp_sdk import Client
    from arp_sdk.testing import ScriptedTransport
    transport=ScriptedTransport()
    value=dict(session_value,heartbeat_interval_ns=10_000_000)
    transport.reply('open_session',value)
    for _ in range(100):transport.reply('heartbeat',dict(session=value,released=False,stop_handle=None))
    client=Client(transport=transport)
    client.open_session('r1','base')
    subscription=client.subscribe_state('r1')
    if closed:subscription.close()
    owner=weakref.ref(client);del client;gc.collect()
    assert owner() is None
    before=transport.count('heartbeat')
    # An observer may outlive the application owner, but may not keep its lease.
    time.sleep(.08)
    assert transport.count('heartbeat')==before
    subscription.close()
