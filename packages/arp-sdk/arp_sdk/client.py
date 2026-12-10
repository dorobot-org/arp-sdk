"""Thin synchronous/async facades over one shared native client."""
from typing import Any
from ._native import NativeClient
from .handles import Session, TaskHandle, StopHandle

class Client:
    def __init__(self, *, transport: Any, request_timeout_s: float = 5.0, poll_interval_s: float = 0.02):
        self._native = NativeClient(transport, request_timeout_s, poll_interval_s)
        self.asyncio = AsyncClient(self._native)

    def discover(self) -> dict[str, Any] | list[dict[str, Any]]:
        return self._native.call('discover', {})

    def describe(self, robot_id: str) -> dict[str, Any]:
        return self._native.call('describe', {'robot_id': robot_id})

    def read_state(self, robot_id: str) -> dict[str, Any]:
        return self._native.call('read_state', {'robot_id': robot_id})

    def open_session(self, robot_id: str, resource: str) -> Session:
        result = self._native.call('open_session', {'robot_id': robot_id, 'resource': resource})
        return Session(**result)

    def claim(self, session: Session) -> Session:
        result = self._native.call('claim', {'session': session._wire()})
        return Session(**result)

    def heartbeat(self, session: Session, sequence: int) -> dict[str, Any]:
        return self._native.call('heartbeat', {'session': session._wire(), 'sequence': sequence})

    def get_session(self, robot_id: str, session_id: str) -> dict[str, Any]:
        return self._native.call('get_session', {'robot_id': robot_id, 'session_id': session_id})

    def release_session(self, session: Session) -> dict[str, Any]:
        return self._native.call('release_session', {'session': session._wire()})

    def submit_move_to(self, session: Session, request_id: dict[str, Any], definition_version: str, motion: dict[str, Any]) -> dict[str, Any]:
        return self._native.call('submit_move_to', {'session': session._wire(), 'request_id': request_id, 'definition_version': definition_version, 'motion': motion})

    def lookup_submission(self, robot_id: str, request_id: dict[str, Any]) -> dict[str, Any]:
        return self._native.call('lookup_submission', {'robot_id': robot_id, 'request_id': request_id})

    def get_task(self, handle: TaskHandle) -> dict[str, Any]:
        return self._native.call('get_task', {'handle': handle._wire()})

    def request_cancel(self, handle: TaskHandle, cancel_request_id: str) -> dict[str, Any]:
        return self._native.call('request_cancel', {'handle': handle._wire(), 'cancel_request_id': cancel_request_id})

    def stop(self, robot_id: str, resource: str, stop_request_id: str) -> StopHandle:
        result = self._native.call('stop', {'robot_id': robot_id, 'resource': resource, 'stop_request_id': stop_request_id})
        return StopHandle(**result)

    def get_stop(self, handle: StopHandle) -> dict[str, Any]:
        return self._native.call('get_stop', {'handle': handle._wire()})

    def rearm(self, robot_id: str, resource: str, expected_epoch: int, reason: str) -> int:
        return self._native.call('rearm', {'robot_id': robot_id, 'resource': resource, 'expected_epoch': expected_epoch, 'reason': reason})

    def wait_task(self, handle: TaskHandle, *, timeout_s: float) -> dict[str, Any]:
        return self._native.call('wait_task', {'handle': handle._wire(), 'timeout_s': timeout_s})

    def wait_stopped(self, target: TaskHandle | StopHandle, *, timeout_s: float) -> dict[str, Any]:
        return self._native.call('wait_stopped', {'target': {"kind": "task" if isinstance(target, TaskHandle) else "stop", "handle": target._wire()}, 'timeout_s': timeout_s})

    def close(self, *, timeout_s: float = 1.0) -> dict[str, Any]:
        return self._native.call('close', {'timeout_s': timeout_s})


    def watch_task(self, handle: TaskHandle, *, cursor: dict[str, Any] | None = None):
        return self._native.subscribe("task", handle._wire(), cursor)

    def subscribe_state(self, robot_id: str, *, cursor: dict[str, Any] | None = None):
        return self._native.subscribe("state", robot_id, cursor)

class AsyncClient:
    def __init__(self, native: NativeClient):
        self._native = native

    async def discover(self) -> dict[str, Any] | list[dict[str, Any]]:
        return await self._native.call_async('discover', {})

    async def describe(self, robot_id: str) -> dict[str, Any]:
        return await self._native.call_async('describe', {'robot_id': robot_id})

    async def read_state(self, robot_id: str) -> dict[str, Any]:
        return await self._native.call_async('read_state', {'robot_id': robot_id})

    async def open_session(self, robot_id: str, resource: str) -> Session:
        result = await self._native.call_async('open_session', {'robot_id': robot_id, 'resource': resource})
        return Session(**result)

    async def claim(self, session: Session) -> Session:
        result = await self._native.call_async('claim', {'session': session._wire()})
        return Session(**result)

    async def heartbeat(self, session: Session, sequence: int) -> dict[str, Any]:
        return await self._native.call_async('heartbeat', {'session': session._wire(), 'sequence': sequence})

    async def get_session(self, robot_id: str, session_id: str) -> dict[str, Any]:
        return await self._native.call_async('get_session', {'robot_id': robot_id, 'session_id': session_id})

    async def release_session(self, session: Session) -> dict[str, Any]:
        return await self._native.call_async('release_session', {'session': session._wire()})

    async def submit_move_to(self, session: Session, request_id: dict[str, Any], definition_version: str, motion: dict[str, Any]) -> dict[str, Any]:
        return await self._native.call_async('submit_move_to', {'session': session._wire(), 'request_id': request_id, 'definition_version': definition_version, 'motion': motion})

    async def lookup_submission(self, robot_id: str, request_id: dict[str, Any]) -> dict[str, Any]:
        return await self._native.call_async('lookup_submission', {'robot_id': robot_id, 'request_id': request_id})

    async def get_task(self, handle: TaskHandle) -> dict[str, Any]:
        return await self._native.call_async('get_task', {'handle': handle._wire()})

    async def request_cancel(self, handle: TaskHandle, cancel_request_id: str) -> dict[str, Any]:
        return await self._native.call_async('request_cancel', {'handle': handle._wire(), 'cancel_request_id': cancel_request_id})

    async def stop(self, robot_id: str, resource: str, stop_request_id: str) -> StopHandle:
        result = await self._native.call_async('stop', {'robot_id': robot_id, 'resource': resource, 'stop_request_id': stop_request_id})
        return StopHandle(**result)

    async def get_stop(self, handle: StopHandle) -> dict[str, Any]:
        return await self._native.call_async('get_stop', {'handle': handle._wire()})

    async def rearm(self, robot_id: str, resource: str, expected_epoch: int, reason: str) -> int:
        return await self._native.call_async('rearm', {'robot_id': robot_id, 'resource': resource, 'expected_epoch': expected_epoch, 'reason': reason})

    async def wait_task(self, handle: TaskHandle, *, timeout_s: float) -> dict[str, Any]:
        return await self._native.call_async('wait_task', {'handle': handle._wire(), 'timeout_s': timeout_s})

    async def wait_stopped(self, target: TaskHandle | StopHandle, *, timeout_s: float) -> dict[str, Any]:
        return await self._native.call_async('wait_stopped', {'target': {"kind": "task" if isinstance(target, TaskHandle) else "stop", "handle": target._wire()}, 'timeout_s': timeout_s})

    async def close(self, *, timeout_s: float = 1.0) -> dict[str, Any]:
        return await self._native.call_async('close', {'timeout_s': timeout_s})


    async def watch_task(self, handle: TaskHandle, *, cursor: dict[str, Any] | None = None):
        return await self._native.subscribe_async("task", handle._wire(), cursor)

    async def subscribe_state(self, robot_id: str, *, cursor: dict[str, Any] | None = None):
        return await self._native.subscribe_async("state", robot_id, cursor)
