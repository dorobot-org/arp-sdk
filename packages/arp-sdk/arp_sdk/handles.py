"""Representation-only immutable handles. No client/task state is inferred here."""
from dataclasses import asdict, dataclass, field
import os
from typing import Any
from .errors import ForkedClientError

@dataclass(frozen=True, kw_only=True)
class _ProcessBound:
    _pid: int = field(default_factory=os.getpid, init=False, repr=False, compare=False)

    def _wire(self) -> dict[str, Any]:
        if self._pid != os.getpid():
            raise ForkedClientError("inherited SDK handle cannot be used after fork")
        return {k: v for k, v in asdict(self).items() if k != "_pid"}

@dataclass(frozen=True, kw_only=True)
class TaskHandle(_ProcessBound):
    robot_id: str
    task_id: str
    service_epoch: str

@dataclass(frozen=True, kw_only=True)
class StopHandle(_ProcessBound):
    robot_id: str
    resource: str
    stop_request_id: str
    control_epoch: int

@dataclass(frozen=True, kw_only=True)
class Session(_ProcessBound):
    session_id: str
    robot_id: str
    resource: str
    control_epoch: int
    namespace_id: str
    heartbeat_interval_ns: int
    expires_at_ns: int
    boot_id: str
    claimed: bool
