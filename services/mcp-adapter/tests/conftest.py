"""Shared test fixtures. A minimal in-memory fleet (mirrors robot-gateway's
own fakes but kept local so this package is self-contained) plus a real
gateway built over it, and an async in-memory MCP client helper."""

from __future__ import annotations

import contextlib
import threading
from typing import Iterator, Optional

import pytest

from open_robot_sdk.fleet import Capabilities
from open_robot_sdk.errors import RobotNotFoundError
from robot_gateway import GatewayConfig, Grant, build_legacy_gateway as build_gateway


@pytest.fixture
def anyio_backend():
    return "asyncio"


SAMPLE_ADVERT = {
    "spec_version": "1.0.0",
    "robot_id": "agibot-x2-001",
    "vendor": "agibot",
    "model": "x2",
    "node_version": "0.1.0",
    "safety": {"heartbeat_timeout_ms": 1000, "estop_action": "set_action(DEFAULT)"},
    "commands": [
        {"verb": "robot.get_capabilities", "params_schema": None},
        {"verb": "robot.heartbeat", "params_schema": None},
        {"verb": "robot.estop", "params_schema": None},
        {"verb": "robot.release_control", "params_schema": None},
        {"verb": "vendor.agibot.x2.state.get_snapshot", "params_schema": None},
        {"verb": "vendor.agibot.x2.locomotion.set_velocity",
         "params_schema": {"type": "object",
                           "properties": {"vx": {"type": "number"}},
                           "required": ["vx"]}},
    ],
    "streams": [
        {"name": "robot.state", "schema": "vendor.agibot.x2.state.v1", "rate_hz": 1.0},
    ],
}


class FakeRobotHandle:
    def __init__(self, advert: dict) -> None:
        self._caps = Capabilities.from_advert(advert)
        self.calls: list = []
        self.responses: dict = {}
        self.raises: dict = {}
        self._lock = threading.Lock()

    @property
    def robot_id(self) -> str:
        return self._caps.robot_id

    @property
    def capabilities(self) -> Capabilities:
        return self._caps

    def invoke(self, verb, *, cmd_token=None, timeout_s=5.0, validate=True, **params):
        with self._lock:
            self.calls.append((verb, cmd_token, dict(params)))
        if verb in self.raises:
            raise self.raises[verb]
        return dict(self.responses.get(verb, {}))

    def calls_for(self, verb: str) -> list:
        with self._lock:
            return [c for c in self.calls if c[0] == verb]

    def subscribe_state(self, *, timeout_s: Optional[float] = None) -> Iterator[dict]:
        yield from ()

    def subscribe_safety_events(self, *, timeout_s: Optional[float] = None) -> Iterator[dict]:
        yield from ()


class FakeFleet:
    def __init__(self, robots: dict) -> None:
        self._robots = dict(robots)

    def robots(self) -> list:
        return sorted(self._robots)

    def wait_for_robots(self, robot_ids, *, timeout_s=10.0) -> bool:
        return set(robot_ids).issubset(self._robots)

    def __getitem__(self, robot_id: str):
        if robot_id not in self._robots:
            raise RobotNotFoundError(f"unknown robot {robot_id!r}")
        return self._robots[robot_id]


@pytest.fixture
def robot() -> FakeRobotHandle:
    return FakeRobotHandle(SAMPLE_ADVERT)


@pytest.fixture
def fleet(robot) -> FakeFleet:
    return FakeFleet({robot.robot_id: robot})


def make_gateway(fleet, *, subject="acme", allow=("robot.*", "vendor.*"),
                 token="t"):
    """A gateway whose token maps to a principal granted `allow` on all robots."""
    cfg = GatewayConfig(
        tokens={token: subject},
        grants=[Grant(principal=subject, robot_glob="*", verb_allow=allow)],
        rate_per_s=1000, burst=1000,
    )
    return build_gateway(cfg, fleet=fleet)


@pytest.fixture
def gateway(fleet):
    return make_gateway(fleet)
