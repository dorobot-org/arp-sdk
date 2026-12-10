"""Map gateway exceptions onto MCP tool error results, preserving the
stable gateway error code so the calling LLM sees structured failures."""

from __future__ import annotations

import mcp.types as types

from open_robot_sdk.errors import RobotNotFoundError
from robot_gateway import GatewayError


def _code_and_msg(exc: Exception):
    if isinstance(exc, GatewayError):
        return exc.code, (exc.msg or str(exc))
    if isinstance(exc, RobotNotFoundError):
        return "ROBOT_NOT_FOUND", str(exc)
    # Anything carrying a wire code reports under it. §18 reserves INTERNAL for
    # implementation defects, so a component that can name its failure should
    # not be forced to describe it as a bug.
    code = getattr(exc, "code", None)
    if isinstance(code, str) and code:
        return code, (getattr(exc, "msg", None) or str(exc))
    return "INTERNAL", str(exc)


def to_error_result(exc: Exception) -> types.CallToolResult:
    code, msg = _code_and_msg(exc)
    return types.CallToolResult(
        content=[types.TextContent(type="text", text=f"{code}: {msg}")],
        structuredContent={"code": code, "msg": msg},
        isError=True,
    )
