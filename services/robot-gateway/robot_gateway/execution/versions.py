"""robot-exec/1 (frozen) beside robot-exec/2 (design 2026-12-06 §2.1).

A robot with one component, its base, is served with robot-exec/1. A robot with several components is served with
robot-exec/2; robot-exec/1 clients still see its base (describe, read_state) and may hold an observe-and-stop
session on the base, whose stop stops the whole robot, but may never take control (decision 2026-12-06 (a)). A robot
without a base (an arm and maybe its gripper) is served with robot-exec/2 only: robot-exec/1 clients do not discover
it and every robot-exec/1 frame for it is refused SCHEMA_TOO_OLD.
"""
from __future__ import annotations

import copy

from open_robot_sdk import _native

from .store import fail

V1, V2 = "robot-exec/1", "robot-exec/2"
SCHEMAS = (V1, V2)
RESOURCE_ORDER = ("base", "arm", "gripper")
# robot-exec/1 operations refused on a robot-exec/2 robot with SCHEMA_TOO_OLD (the sessions layer refuses a claim
# and a session on any resource but the base by itself too).
V1_CONTROL = frozenset({"claim", "submit_move_to", "rearm"})
OLD_CLIENT = "this robot has several components; control requires robot-exec/2"
# A robot without a base (an arm and maybe its gripper) has no robot-exec/1 view at all (EPYC loopback F2).
NO_BASE = "this robot has no base; it is served with robot-exec/2 only"


def refused(code: str, detail: str):
    """An error the caller must not retry: the request can never succeed on this route."""
    error = fail(code, detail)
    error.category, error.retry_advice = "refused", "never"
    return error


def v1_definition_view(definition: dict) -> dict:
    """What a robot-exec/1 client is shown of a robot-exec/2 definition: the v1 fields, the operations that involve
    the base (move_to, read_state, stop), base limits only."""
    view = {key: copy.deepcopy(value) for key, value in definition.items() if key != "components"}
    view["operations"] = [{k: v for k, v in op.items() if k != "resources"} for op in view["operations"]
                          if "base" in op["resources"]]
    return _native.validate_model("DeviceDefinition", view)
