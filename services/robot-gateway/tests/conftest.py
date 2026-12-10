"""Shared in-memory fakes. No zenoh, no robot, no broker."""

from __future__ import annotations

import threading
from typing import Iterator, Optional

import pytest

from open_robot_sdk.fleet import Capabilities
from open_robot_sdk.errors import RobotNotFoundError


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
         "params_schema": None},
    ],
    "streams": [
        {"name": "robot.state", "schema": "vendor.agibot.x2.state.v1", "rate_hz": 1.0},
        {"name": "robot.safety_event", "schema": "robot.safety_event.v1",
         "rate_hz": "on-event"},
    ],
}


class FakeRobotHandle:
    """Records invoked verbs; returns canned data; can be told to fail."""

    def __init__(self, advert: dict) -> None:
        self._caps = Capabilities.from_advert(advert)
        self.calls: list = []                 # list of (verb, cmd_token, params)
        self.responses: dict = {}             # verb -> data dict to return
        self.raises: dict = {}                # verb -> Exception instance to raise
        self._state_items: list = []
        self._safety_items: list = []
        self._lock = threading.Lock()
        # Open by default: streams drain immediately. A test that attaches
        # several subscribers to one StreamHub can hold the gate closed until
        # all are registered, so the single upstream pump does not race ahead
        # and deliver the whole burst to the first subscriber only.
        self._stream_gate = threading.Event()
        self._stream_gate.set()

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

    def set_state_items(self, items: list) -> None:
        self._state_items = list(items)

    def set_safety_items(self, items: list) -> None:
        self._safety_items = list(items)

    def hold_streams(self) -> None:
        """Block stream generators from emitting until release_streams()."""
        self._stream_gate.clear()

    def release_streams(self) -> None:
        self._stream_gate.set()

    def subscribe_state(self, *, timeout_s: Optional[float] = None, stop=None) -> Iterator[dict]:
        self._stream_gate.wait()
        yield from self._state_items

    def subscribe_safety_events(
        self, *, timeout_s: Optional[float] = None, stop=None
    ) -> Iterator[dict]:
        self._stream_gate.wait()
        yield from self._safety_items


class FakeFleet:
    def __init__(self, robots: dict) -> None:
        self._robots = dict(robots)          # robot_id -> FakeRobotHandle

    def robots(self) -> list:
        return sorted(self._robots)

    def wait_for_robots(self, robot_ids, *, timeout_s=10.0) -> bool:
        return set(robot_ids).issubset(self._robots)

    def __getitem__(self, robot_id: str) -> FakeRobotHandle:
        if robot_id not in self._robots:
            raise RobotNotFoundError(f"unknown robot {robot_id!r}")
        return self._robots[robot_id]


@pytest.fixture
def robot() -> FakeRobotHandle:
    return FakeRobotHandle(SAMPLE_ADVERT)


@pytest.fixture
def fleet(robot) -> FakeFleet:
    return FakeFleet({robot.robot_id: robot})
