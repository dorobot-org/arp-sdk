"""Structural Protocols the gateway depends on instead of concrete
fleet classes. ``open_robot_sdk.fleet.RobotProxy`` and ``FleetClient``
satisfy these without inheriting them, and tests substitute fakes."""

from __future__ import annotations

from typing import Iterator, Optional, Protocol, runtime_checkable

from open_robot_sdk.fleet import Capabilities


@runtime_checkable
class RobotHandle(Protocol):
    @property
    def robot_id(self) -> str: ...

    @property
    def capabilities(self) -> Capabilities: ...

    def invoke(
        self,
        verb: str,
        *,
        cmd_token: Optional[str] = None,
        timeout_s: float = 5.0,
        validate: bool = True,
        **params,
    ) -> dict: ...

    def subscribe_state(
        self, *, timeout_s: Optional[float] = None, stop=None
    ) -> Iterator[dict]: ...

    def subscribe_safety_events(
        self, *, timeout_s: Optional[float] = None, stop=None
    ) -> Iterator[dict]: ...


@runtime_checkable
class FleetHandle(Protocol):
    def robots(self) -> list: ...

    def wait_for_robots(
        self, robot_ids: list, *, timeout_s: float = 10.0
    ) -> bool: ...

    def __getitem__(self, robot_id: str) -> RobotHandle: ...
