"""Per-WS-connection state: a registry of gateway ControlSessions (one per
target robot, lazily opened and reused), request dispatch, capabilities
discovery, and safe teardown. Holds no safety logic -- aclose() closes every
session, which the gateway turns into a safe-stop for any driving robot."""

from __future__ import annotations

import threading
import time
from typing import Awaitable, Callable, Optional

import anyio

from robot_gateway import GatewayError, SessionState
from open_robot_sdk.errors import RobotNotFoundError
from ws_adapter.errors import error_code
from ws_adapter.frames import err_frame, res_frame


class WsConnection:
    def __init__(
        self,
        gateway,
        *,
        token: Optional[str],
        send: Callable[[dict], Awaitable],
        driving_idle_timeout_s: float = 10.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._gateway = gateway
        self._token = token
        self._send = send
        self._idle_timeout = driving_idle_timeout_s
        self._clock = clock
        self._sessions: dict = {}          # target -> ControlSession
        self._subs: dict = {}              # sub_id -> cancel scope / stop flag (Task 8)
        self._last_activity = clock()
        self._tg = None
        self._poll_interval_s = 1.0

    def attach_task_group(self, tg) -> None:
        """Give the connection the task group its stream pumps run in."""
        self._tg = tg

    async def handle(self, frame: dict) -> None:
        self._last_activity = self._clock()
        t = frame.get("t")
        if t == "req":
            await self._handle_req(frame)
        elif t == "sub":
            await self._handle_sub(frame)       # Task 5/8
        elif t == "unsub":
            await self._handle_unsub(frame)     # Task 8
        else:
            await self._send(err_frame("INVALID_FRAME", f"unknown frame type {t!r}"))

    def _session_for(self, target: str):
        session = self._sessions.get(target)
        if session is None:
            session = self._gateway.sessions.open(self._token, target)   # AuthnError/RobotNotFound
            self._sessions[target] = session
        return session

    async def _handle_req(self, frame: dict) -> None:
        request_id = frame.get("request_id", "")
        target = frame.get("target")
        verb = frame.get("verb")
        params = frame.get("params") or {}
        try:
            session = self._session_for(target)
            # gateway invoke is synchronous/blocking -> offload
            data = await anyio.to_thread.run_sync(lambda: session.invoke(verb, params))
        except (GatewayError, RobotNotFoundError) as e:
            code, msg = error_code(e)
            await self._send(res_frame({"ok": False, "code": code, "msg": msg,
                                        "request_id": request_id}))
            return
        await self._send(res_frame({"ok": True, "data": data, "request_id": request_id}))

    async def _handle_sub(self, frame: dict) -> None:
        sub_id = frame.get("sub_id", "")
        stream = frame.get("stream", "")
        if not sub_id or sub_id in self._subs:
            await self._send(err_frame("INVALID_FRAME", "missing/duplicate sub_id",
                                       sub_id=sub_id))
            return
        if self._tg is None:
            await self._send(err_frame("INTERNAL", "no task group", sub_id=sub_id))
            return
        stop = anyio.Event()
        if stream == "capabilities":
            self._subs[sub_id] = stop.set
            self._tg.start_soon(self._pump_capabilities, sub_id, stop)
        else:
            # "<robot_id>/state" or "<robot_id>/safety_event"
            robot_id, _, stream_name = stream.partition("/")
            if stream_name not in ("state", "safety_event"):
                self._subs.pop(sub_id, None)
                await self._send(err_frame("INVALID_FRAME", f"bad stream {stream!r}",
                                           sub_id=sub_id))
                return
            try:
                session = self._session_for(robot_id)
            except Exception as e:
                self._subs.pop(sub_id, None)
                code, msg = error_code(e)
                await self._send(err_frame(code, msg, sub_id=sub_id))
                return
            thread_stop = threading.Event()

            def cancel(_stop=stop, _tstop=thread_stop):
                _stop.set()
                _tstop.set()

            self._subs[sub_id] = cancel
            self._tg.start_soon(self._pump_robot_stream, sub_id, session,
                                stream_name, stop, thread_stop)

    async def _handle_unsub(self, frame: dict) -> None:
        stop = self._subs.pop(frame.get("sub_id", ""), None)
        if stop is not None:
            stop()

    async def _pump_capabilities(self, sub_id: str, stop) -> None:
        from ws_adapter.frames import msg_frame
        try:
            while not stop.is_set():
                for rid in self._gateway.catalog.robots():
                    advert = self._gateway.catalog.capabilities(rid).raw
                    await self._send(msg_frame(sub_id, advert))
                with anyio.move_on_after(self._poll_interval_s):
                    await stop.wait()
        finally:
            from ws_adapter.frames import end_frame
            await self._send(end_frame(sub_id))

    async def _pump_robot_stream(self, sub_id: str, session, stream_name: str,
                                 stop, thread_stop) -> None:
        from ws_adapter.frames import end_frame, msg_frame
        send_stream, recv_stream = anyio.create_memory_object_stream(max_buffer_size=256)

        def drain(portal) -> None:
            try:
                for env in session.subscribe(stream_name, stop=thread_stop):  # idle-cancellable
                    if stop.is_set():
                        break
                    portal.call(send_stream.send, env)
            finally:
                portal.call(send_stream.aclose)

        async def run_drain() -> None:
            # abandon_on_cancel=True is load-bearing: the gateway subscribe()
            # iterator is uninterruptible for an idle stream, so on disconnect
            # it must NOT hold teardown hostage -- otherwise the endpoint's
            # task-group join blocks forever and the shielded safe-stop is never
            # reached, leaving the robot DRIVING (C1). The abandoned worker
            # thread is a bounded resource leak, not a safety hazard; a
            # gateway-level per-subscription cancel is the follow-up (I1).
            await anyio.to_thread.run_sync(drain, portal, abandon_on_cancel=True)

        try:
            async with anyio.from_thread.BlockingPortal() as portal:
                async with anyio.create_task_group() as tg:
                    tg.start_soon(run_drain)
                    async with recv_stream:
                        async for env in recv_stream:
                            if stop.is_set():
                                break
                            await self._send(msg_frame(sub_id, env))
        finally:
            await self._send(end_frame(sub_id))

    # ---- dead-man (Task 6 wires the watchdog task) ----
    def any_driving(self) -> bool:
        return any(s.state == SessionState.DRIVING for s in self._sessions.values())

    def deadman_expired(self) -> bool:
        return self.any_driving() and (self._clock() - self._last_activity > self._idle_timeout)

    async def run_watchdog(self) -> None:
        """Safe-stop the whole connection if it holds a DRIVING session but the
        client has gone silent past the idle timeout (spec §5)."""
        interval = min(1.0, max(0.02, self._idle_timeout / 4))
        while True:
            await anyio.sleep(interval)
            if self.deadman_expired():
                await self.aclose()
                # Fully tear the connection down (stop stream pumps, unblock the
                # frame loop, close the socket) -- not just safe-stop the robot.
                if self._tg is not None:
                    self._tg.cancel_scope.cancel()
                return

    # ---- teardown ----
    async def aclose(self) -> None:
        subs, self._subs = self._subs, {}
        for stop in list(subs.values()):
            stop()                               # Task 8: signal stream tasks to stop
        sessions, self._sessions = self._sessions, {}
        for session in sessions.values():
            try:
                await anyio.to_thread.run_sync(session.close)   # safe-stop if driving
            except Exception:
                pass
