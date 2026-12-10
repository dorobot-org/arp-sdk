"""The safety core: hold the motion slot (via cmd_token), keep the
node's deadman alive with periodic robot.heartbeat, and guarantee an
idempotent safe-stop. Only module in the gateway that runs a thread."""

from __future__ import annotations

import enum
import logging
import threading
import time
from typing import Callable, Optional

from robot_gateway._robot import RobotHandle
from robot_gateway.errors import SafetyUnavailableError

logger = logging.getLogger("robot_gateway.controller")


class ControllerState(enum.Enum):
    IDLE = "IDLE"
    DRIVING = "DRIVING"
    CLOSED = "CLOSED"


class Controller:
    def __init__(
        self,
        robot: RobotHandle,
        *,
        cmd_token: str,
        heartbeat_timeout_ms: Optional[int],
        estop_verb: str,
        sleep: Callable[[float], bool] = None,
    ) -> None:
        self._robot = robot
        self._cmd_token = cmd_token
        self._heartbeat_timeout_ms = heartbeat_timeout_ms
        self._estop_verb = estop_verb
        self._state = ControllerState.IDLE
        self._stop = threading.Event()
        self._thread: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        # ``sleep`` returns True if the stop event was set during the wait.
        self._sleep = sleep or self._stop.wait

    @property
    def state(self) -> ControllerState:
        return self._state

    def heartbeat_interval_s(self) -> float:
        if self._heartbeat_timeout_ms is None:
            raise SafetyUnavailableError("no heartbeat_timeout_ms advertised")
        return (self._heartbeat_timeout_ms / 2.0) / 1000.0

    def beat(self) -> None:
        # Bound the beat well under the keep-alive interval: a heartbeat that
        # blocks for the default invoke timeout (seconds) would let the node's
        # deadman expire while we still believe we are DRIVING. A beat that
        # exceeds the interval times out and trips the loop's safe-stop.
        self._robot.invoke("robot.heartbeat", cmd_token=self._cmd_token,
                           validate=False, timeout_s=self.heartbeat_interval_s())

    def start_driving(self) -> None:
        if self._heartbeat_timeout_ms is None:
            raise SafetyUnavailableError(
                "cannot drive: robot advert has no heartbeat_timeout_ms"
            )
        with self._lock:
            if self._state == ControllerState.DRIVING:
                return
            if self._state == ControllerState.CLOSED:
                raise SafetyUnavailableError("controller already closed")
            self._state = ControllerState.DRIVING
            self._stop.clear()
            self._thread = threading.Thread(
                target=self._run, name=f"hb-{self._robot.robot_id}", daemon=True
            )
            self._thread.start()

    def _run(self) -> None:
        interval = self.heartbeat_interval_s()
        while not self._sleep(interval):
            try:
                self.beat()
            except Exception:
                logger.exception("heartbeat failed; safe-stopping")
                self.safe_stop()
                return

    def safe_stop(self) -> None:
        with self._lock:
            if self._state == ControllerState.CLOSED:
                return
            self._state = ControllerState.CLOSED
        self._stop.set()
        for verb in (self._estop_verb, "robot.release_control"):
            try:
                self._robot.invoke(verb, cmd_token=self._cmd_token, validate=False)
            except Exception:
                logger.exception("safe-stop verb %s failed", verb)

    def close(self) -> None:
        self.safe_stop()
