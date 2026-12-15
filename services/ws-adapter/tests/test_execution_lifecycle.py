"""Deployment ownership and fail-closed supervision for the execution routes."""

import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest
from starlette.testclient import TestClient
from starlette.websockets import WebSocketDisconnect

from ws_adapter import build_app


@pytest.fixture
def rpc():
    coordinator = SimpleNamespace(
        recover=AsyncMock(), supervise=AsyncMock(), reconcile=AsyncMock(),
        sessions=SimpleNamespace(invalidate=Mock()), poll=AsyncMock(), drain=AsyncMock(),
    )
    return SimpleNamespace(coordinator=coordinator, authenticate=Mock())


@pytest.mark.parametrize("period", [0, -1, True, float("nan"), float("inf"), "1"])
def test_should_reject_invalid_supervision_period(rpc, period):
    with pytest.raises(ValueError, match="supervise_period_s"):
        build_app(rpc=rpc, supervise_period_s=period)


@pytest.mark.anyio
async def test_should_leave_shared_authority_running_when_ws_unmounts(rpc):
    # Given: a caller-owned RPC already supervised outside ASGI.
    app = build_app(rpc=rpc)
    # When: the adapter starts and stops.
    async with app.router.lifespan_context(app):
        await asyncio.sleep(0)
    # Then: no second recovery, polling or authority withdrawal.
    c = rpc.coordinator
    for operation in [c.recover, c.supervise, c.reconcile, c.poll, c.drain, c.sessions.invalidate]:
        operation.assert_not_called()


@pytest.mark.anyio
async def test_should_keep_supervising_when_reconciliation_blocks(rpc):
    # Given: reconciliation stalls on a backend call.
    c = rpc.coordinator
    blocked, tick = asyncio.Event(), asyncio.Event()

    async def reconcile():
        blocked.set()
        await asyncio.Event().wait()

    c.reconcile.side_effect = reconcile
    c.supervise.side_effect = tick.set
    app = build_app(rpc=rpc, supervise_period_s=0.005)
    # When: a second supervision cycle is due.
    async with app.router.lifespan_context(app):
        await asyncio.wait_for(blocked.wait(), 1)
        tick.clear()
        await asyncio.wait_for(tick.wait(), 1)
    # Then: the lease loop progressed and teardown revoked authority exactly once.
    c.recover.assert_awaited_once()
    c.sessions.invalidate.assert_called_once_with("host_shutdown")
    c.poll.assert_awaited_once()
    c.drain.assert_awaited_once()


@pytest.mark.anyio
async def test_should_revoke_authority_when_supervision_fails(rpc):
    # Given: a coordinator that fails on its first tick.
    c = rpc.coordinator
    c.supervise.side_effect = RuntimeError("supervision failed")
    app = build_app(rpc=rpc, supervise_period_s=0.005)
    # When: the failed loop terminates the ASGI lifecycle.
    with pytest.raises(ExceptionGroup) as errors:
        async with app.router.lifespan_context(app):
            await asyncio.sleep(1)
    # Then: failure surfaces only after revocation and cleanup.
    assert str(errors.value.exceptions[0]) == "supervision failed"
    c.sessions.invalidate.assert_called_once_with("host_shutdown")
    c.poll.assert_awaited_once()
    c.drain.assert_awaited_once()


def test_should_refuse_socket_when_standalone_lifespan_is_disabled(rpc):
    # Given: an ASGI server with lifespan disabled.
    app = build_app(rpc=rpc, supervise_period_s=0.005)
    client = TestClient(app)
    # When: the transport receives a connection before recovery.
    with pytest.raises(WebSocketDisconnect) as error:
        with client.websocket_connect("/execution/v2"):
            pass
    # Then: the HTTP upgrade is declined for availability, not authentication.
    assert error.value.status_code == 503
    rpc.authenticate.assert_not_called()


@pytest.mark.anyio
async def test_should_send_retryable_close_when_asgi_cannot_deny_upgrade(rpc):
    # Given: an ASGI implementation without the WebSocket HTTP response extension.
    app = build_app(rpc=rpc, supervise_period_s=0.005)
    send = AsyncMock()
    receive = AsyncMock(return_value={"type": "websocket.connect"})
    # When: a connection arrives before the supervisor is ready.
    await app({"type": "websocket", "path": "/execution/v2", "headers": []}, receive, send)
    # Then: the upgrade exists only long enough to convey the retryable close code.
    messages = [call.args[0] for call in send.await_args_list]
    assert [message["type"] for message in messages] == ["websocket.accept", "websocket.close"]
    assert messages[-1]["code"] == 1013
    receive.assert_awaited_once()
    rpc.authenticate.assert_not_called()


@pytest.mark.anyio
@pytest.mark.parametrize("cancel_index", [0, 1], ids=["supervisor", "reconciler"])
async def test_should_abort_startup_when_worker_is_cancelled_before_first_turn(rpc, monkeypatch, cancel_index):
    # Given: the event loop cancels a worker before its coroutine can execute any cleanup.
    c = rpc.coordinator
    app = build_app(rpc=rpc, supervise_period_s=0.005)
    create_task = asyncio.TaskGroup.create_task
    workers = []

    def cancel_before_first_turn(group, coroutine, **kwargs):
        task = create_task(group, coroutine, **kwargs)
        if len(workers) == cancel_index:
            task.cancel()
        workers.append(task)
        return task

    monkeypatch.setattr(asyncio.TaskGroup, "create_task", cancel_before_first_turn)
    # When: standalone startup attempts to start both workers.
    async with asyncio.timeout(1):
        with pytest.raises(ExceptionGroup) as errors:
            async with app.router.lifespan_context(app):
                pytest.fail("the application reported ready without both workers")

    # Then: the missing worker cannot silently disable supervision or hang startup.
    assert "cancelled unexpectedly" in str(errors.value.exceptions[0])
    (c.supervise, c.reconcile)[cancel_index].assert_not_awaited()
    assert all(task.done() for task in workers)
    c.sessions.invalidate.assert_called_once_with("host_shutdown")
    c.poll.assert_awaited_once()
    c.drain.assert_awaited_once()


@pytest.mark.anyio
@pytest.mark.parametrize("worker", ["supervise", "reconcile"])
async def test_should_revoke_authority_when_a_worker_is_cancelled_unexpectedly(rpc, worker):
    # Given: both workers are running and the application is still serving requests.
    c = rpc.coordinator
    running = asyncio.Event()

    async def wait_for_cancel():
        running.set()
        await asyncio.Event().wait()

    async def cancel_worker():
        await running.wait()
        raise asyncio.CancelledError()

    other = c.reconcile if worker == "supervise" else c.supervise
    other.side_effect = wait_for_cancel
    getattr(c, worker).side_effect = cancel_worker
    app = build_app(rpc=rpc, supervise_period_s=0.005)

    # When: one worker is cancelled without a shutdown from the ASGI server.
    with pytest.raises(ExceptionGroup) as errors:
        async with app.router.lifespan_context(app):
            await asyncio.sleep(1)

    # Then: cancellation terminates the lifespan and withdraws authority immediately.
    assert "cancelled unexpectedly" in str(errors.value.exceptions[0])
    c.sessions.invalidate.assert_called_once_with("host_shutdown")
    c.poll.assert_awaited_once()
    c.drain.assert_awaited_once()
