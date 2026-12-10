"""ControlSession -- per-(principal, robot) state machine binding authz,
schema validation, verb dispatch, and the safety controller. Adapters
consume SessionManager.open() -> ControlSession.{invoke,subscribe,close}."""

from __future__ import annotations

import enum
import threading
import uuid
from typing import Callable, Iterator, Optional

from open_robot_sdk.errors import (
    FleetTimeoutError,
    RobotNotFoundError,
    RobotResponseError,
)

from robot_gateway._robot import FleetHandle, RobotHandle
from robot_gateway.audit import AuditLog
from robot_gateway.authz import Authorizer, Principal
from robot_gateway.catalog import Catalog
from robot_gateway.controller import Controller
from robot_gateway.errors import (
    ControllerBusyError,
    ControlTimeoutError,
    GatewayError,
    SafetyUnavailableError,
    VerbUnsupportedError,
)
from robot_gateway.policy import is_motion_verb
from robot_gateway.schemas import SchemaResolver


class SessionState(enum.Enum):
    OBSERVING = "OBSERVING"
    ACQUIRING = "ACQUIRING"
    DRIVING = "DRIVING"
    STOPPING = "STOPPING"
    CLOSED = "CLOSED"


class ControlSession:
    def __init__(
        self,
        *,
        principal: Principal,
        robot: RobotHandle,
        authorizer: Authorizer,
        catalog: Catalog,
        schemas: SchemaResolver,
        controller: Controller,
        audit: AuditLog,
        cmd_token: str,
    ) -> None:
        self._principal = principal
        self._robot = robot
        self._authorizer = authorizer
        self._catalog = catalog
        self._schemas = schemas
        self._controller = controller
        self._audit = audit
        self._cmd_token = cmd_token
        self._state = SessionState.OBSERVING
        self._lock = threading.Lock()

    @property
    def state(self) -> SessionState:
        return self._state

    @property
    def robot_id(self) -> str:
        return self._robot.robot_id

    def invoke(self, verb: str, params: Optional[dict] = None) -> dict:
        params = dict(params or {})
        robot_id = self._robot.robot_id

        # authz (raises AuthzDeniedError / rate-limit)
        try:
            self._authorizer.authorize(self._principal, robot_id, verb)
            self._audit.authz(principal=self._principal.subject, robot_id=robot_id,
                              verb=verb, allowed=True, reason="allowed")
        except GatewayError as e:
            self._audit.authz(principal=self._principal.subject, robot_id=robot_id,
                              verb=verb, allowed=False, reason=e.msg)
            raise

        # pre-flight verb existence (avoids a wire round-trip)
        if not self._catalog.has_verb(robot_id, verb):
            raise VerbUnsupportedError(f"{verb!r} not advertised by {robot_id!r}")

        # schema validation (raises InvalidParamsError)
        self._schemas.validate(robot_id, verb, params)

        # Motion verbs acquire the slot; non-motion verbs never do.
        if is_motion_verb(verb):
            return self._invoke_motion(verb, params)

        try:
            return self._robot.invoke(
                verb, cmd_token=self._cmd_token, validate=False, **params
            )
        except RobotResponseError as e:
            if e.code == "CONTROLLER_BUSY":
                raise ControllerBusyError(e.msg) from e
            raise GatewayError(f"{e.code}: {e.msg}") from e
        except FleetTimeoutError as e:
            if self._state == SessionState.DRIVING:
                self._safe_stop("timeout while driving")
            raise ControlTimeoutError(str(e)) from e

    def _invoke_motion(self, verb: str, params: dict) -> dict:
        """Acquire-then-drive: send the motion command FIRST, and only start
        the heartbeat keeper once the slot is actually held. A contended or
        failed acquisition must leave the session OBSERVING with no keeper
        running (spec §4); any error while already DRIVING is fail-safe."""
        with self._lock:
            if self._state in (SessionState.STOPPING, SessionState.CLOSED):
                raise GatewayError("session no longer controllable")
            was_driving = self._state == SessionState.DRIVING

        # Refuse to command motion we cannot keep safe: the deadman keeper
        # needs an advertised heartbeat timeout. Checked before touching the
        # robot, so a mis-advertised robot never moves (spec §9).
        if not was_driving and (
            self._catalog.heartbeat_timeout_ms(self._robot.robot_id) is None
        ):
            raise SafetyUnavailableError(
                f"{self._robot.robot_id!r} advertises no heartbeat_timeout_ms; "
                "refusing to drive"
            )

        try:
            result = self._robot.invoke(
                verb, cmd_token=self._cmd_token, validate=False, **params
            )
        except RobotResponseError as e:
            if e.code == "CONTROLLER_BUSY":
                # Never acquired the slot -> stay OBSERVING, no keeper started.
                raise ControllerBusyError(e.msg) from e
            if was_driving:
                self._safe_stop(f"downstream error while driving: {e.code}")
            raise GatewayError(f"{e.code}: {e.msg}") from e
        except FleetTimeoutError as e:
            if was_driving:
                self._safe_stop("timeout while driving")
            raise ControlTimeoutError(str(e)) from e

        # First successful motion command holds the slot: start the keeper.
        self._ensure_driving()
        return result

    def _ensure_driving(self) -> None:
        with self._lock:
            if self._state == SessionState.DRIVING:
                return
            if self._state in (SessionState.STOPPING, SessionState.CLOSED):
                raise GatewayError("session no longer controllable")
            self._audit.transition(robot_id=self._robot.robot_id,
                                    frm=self._state.value,
                                    to=SessionState.ACQUIRING.value,
                                    reason="motion verb")
            self._state = SessionState.ACQUIRING
        # start_driving may raise (e.g. SafetyUnavailableError) -> roll the
        # state back to OBSERVING so a failed keeper start can't wedge the
        # session in ACQUIRING forever.
        try:
            self._controller.start_driving()
        except Exception:
            with self._lock:
                self._state = SessionState.OBSERVING
            raise
        with self._lock:
            self._state = SessionState.DRIVING
        self._audit.transition(robot_id=self._robot.robot_id,
                               frm=SessionState.ACQUIRING.value,
                               to=SessionState.DRIVING.value, reason="slot held")

    def _safe_stop(self, reason: str) -> None:
        with self._lock:
            if self._state in (SessionState.CLOSED, SessionState.STOPPING):
                return
            frm = self._state.value
            self._state = SessionState.STOPPING
        self._audit.transition(robot_id=self._robot.robot_id, frm=frm,
                               to=SessionState.STOPPING.value, reason=reason)
        self._controller.safe_stop()
        with self._lock:
            self._state = SessionState.CLOSED

    def subscribe(self, stream_name: str, *, stop=None) -> Iterator[dict]:
        if stream_name == "state":
            return self._robot.subscribe_state(stop=stop)
        if stream_name == "safety_event":
            return self._robot.subscribe_safety_events(stop=stop)
        raise GatewayError(f"unknown stream {stream_name!r}")

    def close(self) -> None:
        if self._state == SessionState.DRIVING:
            self._safe_stop("session closed")
        else:
            self._controller.close()
            with self._lock:
                self._state = SessionState.CLOSED


class SessionManager:
    def __init__(
        self,
        *,
        fleet: FleetHandle,
        catalog: Catalog,
        authorizer: Authorizer,
        schemas: SchemaResolver,
        audit: AuditLog,
        token_gen: Callable[[], str] = lambda: uuid.uuid4().hex,
    ) -> None:
        self._fleet = fleet
        self._catalog = catalog
        self._authorizer = authorizer
        self._schemas = schemas
        self._audit = audit
        self._token_gen = token_gen
        self._sessions: list = []
        self._lock = threading.Lock()

    def authenticate(self, token: str) -> Principal:
        """Verify a bearer token and return its Principal (raises AuthnError).

        Lets an adapter resolve identity for connect-time auth without
        opening a session."""
        return self._authorizer.authenticate(token)

    def open(self, token: str, robot_id: str) -> ControlSession:
        principal = self._authorizer.authenticate(token)   # AuthnError
        robot = self._catalog.robot(robot_id)               # RobotNotFoundError
        cmd_token = self._token_gen()
        controller = Controller(
            robot,
            cmd_token=cmd_token,
            heartbeat_timeout_ms=self._catalog.heartbeat_timeout_ms(robot_id),
            estop_verb=self._catalog.estop_verb(robot_id),
        )
        session = ControlSession(
            principal=principal, robot=robot, authorizer=self._authorizer,
            catalog=self._catalog, schemas=self._schemas, controller=controller,
            audit=self._audit, cmd_token=cmd_token,
        )
        with self._lock:
            self._sessions.append(session)
        return session

    def close_all(self) -> None:
        with self._lock:
            sessions = list(self._sessions)
            self._sessions.clear()
        for s in sessions:
            try:
                s.close()
            except Exception:
                pass
