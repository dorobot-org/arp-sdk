"""WebSocket endpoint: authenticate the upgrade, run the frame loop over a
WsConnection with a dead-man watchdog, and tear the connection down (safe-stop
all) on disconnect."""

from __future__ import annotations

import json
import logging

import anyio
from starlette.responses import Response
from starlette.websockets import WebSocket, WebSocketDisconnect

from ws_adapter.auth import bearer_from_headers
from ws_adapter.connection import WsConnection
from ws_adapter.frames import err_frame, parse_frame, FrameError

logger = logging.getLogger("ws_adapter.server")


def make_ws_endpoint(gateway, *, driving_idle_timeout_s: float = 10.0):
    async def endpoint(websocket: WebSocket) -> None:
        token = bearer_from_headers(websocket.scope.get("headers") or [])
        try:
            gateway.sessions.authenticate(token or "")
        except Exception:
            await websocket.close(code=1008)      # policy violation
            return
        await websocket.accept()

        async def send(frame: dict) -> None:
            await websocket.send_text(json.dumps(frame))

        conn = WsConnection(gateway, token=token, send=send,
                            driving_idle_timeout_s=driving_idle_timeout_s)
        try:
            async with anyio.create_task_group() as tg:
                conn.attach_task_group(tg)
                tg.start_soon(conn.run_watchdog)
                try:
                    while True:
                        text = await websocket.receive_text()
                        try:
                            frame = parse_frame(text)
                        except FrameError as e:
                            await send(err_frame("INVALID_FRAME", str(e)))
                            continue
                        await conn.handle(frame)
                except WebSocketDisconnect:
                    pass
                finally:
                    tg.cancel_scope.cancel()
        except BaseExceptionGroup as eg:
            # Swallow only cancellation (watchdog/disconnect teardown); a real
            # error from a pump/handler task must surface, not be masked.
            cancelled = anyio.get_cancelled_exc_class()
            if not all(isinstance(e, cancelled) for e in eg.exceptions):
                raise
        finally:
            # Shield teardown from cancellation: when the endpoint task is
            # cancelled on disconnect, an unshielded `await session.close()`
            # is cancelled mid-flight and the robot is NOT safe-stopped. The
            # safe-stop MUST complete regardless (spec §5).
            with anyio.CancelScope(shield=True):
                await conn.aclose()           # safe-stop all
    return endpoint


def make_execution_endpoint(rpc, schema='robot-exec/1', *, ready=None):
    """New contract delegates authentication/semantics to the execution service.

    Disconnect ends this socket, not another caller's logical session; explicit
    release or the independently supervised session lease withdraws authority.
    """
    from robot_gateway.transports.ws import handle_message
    async def endpoint(websocket: WebSocket) -> None:
        if ready is not None and not ready.is_set():
            # Closing before the upgrade is an HTTP 403 in ASGI, indistinguishable
            # from an authentication refusal. Report temporary unavailability.
            if "websocket.http.response" in websocket.scope.get("extensions", {}):
                await websocket.send_denial_response(Response(status_code=503))
            else:
                await websocket.accept()
                await websocket.close(code=1013)
            return
        token=bearer_from_headers(websocket.scope.get('headers') or [])
        try:rpc.authenticate(token or '')
        except Exception:
            await websocket.close(code=1008);return
        await websocket.accept()
        try:
            while True:
                raw=await websocket.receive()
                if raw['type']=='websocket.disconnect':break
                if ready is not None and not ready.is_set():
                    await websocket.close(code=1013)
                    break
                value=raw.get('text') if raw.get('text') is not None else raw.get('bytes')
                await websocket.send_text((await handle_message(rpc,token,value,schema)).decode())
        except WebSocketDisconnect:pass
        except Exception:await websocket.close(code=1008)
    return endpoint
