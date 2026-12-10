"""Map gateway exceptions to (code, msg) for res(ok:false)/err frames."""

from __future__ import annotations

from open_robot_sdk.errors import RobotNotFoundError
from robot_gateway import GatewayError


def error_code(exc: Exception) -> tuple:
    if isinstance(exc, GatewayError):
        return exc.code, (exc.msg or str(exc))
    if isinstance(exc, RobotNotFoundError):
        return "ROBOT_NOT_FOUND", str(exc)
    return "INTERNAL", str(exc)
