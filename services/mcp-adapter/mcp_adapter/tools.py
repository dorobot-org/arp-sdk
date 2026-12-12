"""Project gateway capabilities into MCP tool definitions. Base tools drive
discover-then-bind; per-robot tools are the advertised verbs, 1:1."""

from __future__ import annotations

import mcp.types as types

from mcp_adapter.naming import verb_to_tool_name

BASE_TOOLS = [
    types.Tool(
        name="list_robots",
        description="List robot IDs available through this gateway.",
        inputSchema={"type": "object", "properties": {}, "additionalProperties": False},
    ),
    types.Tool(
        name="select_robot",
        description="Bind this connection to a robot; its verbs then appear as tools.",
        inputSchema={
            "type": "object",
            "properties": {"robot_id": {"type": "string"}},
            "required": ["robot_id"],
            "additionalProperties": False,
        },
    ),
    types.Tool(
        name="release_robot",
        description="Release the currently bound robot (safe-stops it if driving).",
        inputSchema={"type": "object", "properties": {}, "additionalProperties": False},
    ),
]


def base_tool_names() -> set:
    return {t.name for t in BASE_TOOLS}


def build_robot_tools(catalog, robot_id: str) -> list:
    """One MCP tool per advertised verb of `robot_id`."""
    caps = catalog.capabilities(robot_id)
    tools = []
    for cmd in caps.commands:
        verb = cmd.get("verb")
        if not verb:
            continue
        schema = cmd.get("params_schema")
        input_schema = schema if isinstance(schema, dict) else {"type": "object"}
        tools.append(types.Tool(
            name=verb_to_tool_name(verb),
            description=f"Invoke {verb!r} on {robot_id!r}.",
            inputSchema=input_schema,
        ))
    return tools


def execution_tools() -> list[types.Tool]:
    """Project the shared wire schema; integer fields retain canonical strings."""
    import json
    from open_robot_sdk import _native
    schema = json.loads(_native.contract_schemas())["request"]
    definitions = schema["$defs"]
    result = []
    for branch in definitions["Operation"]["oneOf"]:
        props = branch["properties"]
        op = props["op"]["const"]
        result.append(types.Tool(
            name="robot_" + op,
            description=(f"Execution contract {op}. Uses gateway authorization and task authority. "
                         "Motion mode follows the gateway grant; perception requires real observation. Heartbeats are explicit; "
                         "tool calls do not implicitly renew control. Stop is not hardware E-stop."),
            inputSchema={
                "type": "object", "additionalProperties": False,
                "properties": {"robot_id": schema["properties"]["robot_id"], "params": props["params"]},
                "required": ["params"] if op == "discover" else ["robot_id", "params"],
                "$defs": definitions,
            },
        ))
    return result


# robot-exec/2 (P12c contract, frozen 2026-12-08): robot_v2_<op>, params exactly the shared schema's branch.
# subscribe_state and watch_task are streams (read_state and get_task poll); rearm is listed only when the host allows
# it; heartbeat is the client's, unless the connection runs the session keeper. binding and sessions are adapter
# reads. Operation -> takes an adapter-level dry_run. Only requests that gain or use motion authority can be dry: a
# stop, release, cancel or heartbeat that answered "ok" without happening would be a trap (review 2026-12-08).
V2_PREFIX = "robot_v2_"
V2_OPERATIONS = {
    "discover": False, "describe": False, "read_state": False,
    "open_session": True, "claim": True, "heartbeat": False, "get_session": False, "release_session": False,
    "submit_motion": True, "lookup_submission": False, "get_task": False, "request_cancel": False,
    "stop": False, "get_stop": False,
}
V2_REARM = {"rearm": True}
V2_ADAPTER = ("binding", "sessions")
_V2_TEXT = {
    "discover": "List robots, the execution schema each is served with, and its robot-exec/2 definition.",
    "describe": "The robot's robot-exec/2 definition: components (base, arm, gripper), limits, operations.",
    "read_state": ("The robot's state: pose plus arm part for a base robot; for an arm-only robot its arm part only "
                   "(null while the arm reports no stamped sample)."),
    "open_session": ("Open a robot-wide session. It must be renewed with heartbeat at its heartbeat interval (or by "
                     "this connection's keeper, if the host enabled it); an expired session stops its claims."),
    "claim": "Claim resources (ordered base < arm < gripper) for the session; all or none.",
    "heartbeat": "Renew the session's liveness (strictly increasing sequence). Never extends a task budget.",
    "get_session": "The session's snapshot.",
    "release_session": "Release the session: its claims are revoked and their resources stopped.",
    "submit_motion": ("Submit one motion on its resource: move_to (base), arm_named / arm_joints / arm_pose / "
                      "arm_relative / vla_policy (arm) or gripper. plan_only plans without moving."),
    "lookup_submission": "Find the task of a request_id after a lost reply.",
    "get_task": "The task's snapshot: phase, result, error and stop evidence.",
    "request_cancel": "Request cancellation of a task.",
    "stop": ('Stop the whole robot (scope {"robot": true}) or one resource\'s stop domain (scope {"resource": r}).'),
    "get_stop": "The stop's snapshot.",
    "rearm": ("Re-enable a stopped resource's stop domain. The gateway rearms only with its own stop proof (fence and "
              "stillness window); this never releases a hardware e-stop."),
    "binding": ("The arm-exec/2 instance behind an arm or gripper resource: backend_instance (the arm_api instance_id) "
                "and boot_id. Needs read permission."),
    "sessions": "The sessions this MCP connection opened, with their keeper state. Adapter-local.",
}
_GUARD = " Gateway authorization and task authority apply. Stop is not a hardware E-stop."


def _v2_request_schema() -> dict:
    import json
    from open_robot_sdk import _native
    return json.loads(_native.contract_schemas_v2())["request"]


def execution_tools_v2(*, allow_rearm: bool = False, keeper: bool = False) -> list[types.Tool]:
    """The robot-exec/2 tools: ``{robot_id, params[, dry_run]}`` with ``params`` exactly the shared schema's."""
    schema = _v2_request_schema()
    definitions = schema["$defs"]
    params = {b["properties"]["op"]["const"]: b["properties"]["params"] for b in definitions["OperationV2"]["oneOf"]}
    robot_id = schema["properties"]["robot_id"]

    def tool(op, properties, required):
        return types.Tool(name=V2_PREFIX + op, description=_V2_TEXT[op] + _GUARD,
                          inputSchema={"type": "object", "additionalProperties": False, "properties": properties,
                                       "required": required, "$defs": definitions})
    result = []
    for op, dry in dict(V2_OPERATIONS, **(V2_REARM if allow_rearm else {})).items():
        if op == "heartbeat" and keeper:
            continue
        properties = {"robot_id": robot_id, "params": params[op]}
        if dry:
            properties["dry_run"] = {"type": "boolean",
                                     "description": "Validate and return the exact request without sending it."}
        result.append(tool(op, properties, ["params"] if op == "discover" else ["robot_id", "params"]))
    result.append(tool("binding", {"robot_id": {"$ref": "#/$defs/RobotId"}, "params": {
        "type": "object", "additionalProperties": False, "properties": {"resource": {"$ref": "#/$defs/Resource"}},
        "required": ["resource"]}}, ["robot_id", "params"]))
    result.append(tool("sessions", {"robot_id": robot_id, "params": {"type": "object", "additionalProperties": False}},
                       ["params"]))
    return result


VENDOR_PREFIX = "robot_vendor_"
VENDOR_OPERATIONS = ("discover", "state", "invoke", "estop")
VENDOR_REARM = ("rearm",)


def vendor_tools(*, allow_rearm: bool = False) -> list[types.Tool]:
    """The vendor-spec/1 MCP tools, registered only when vendor_profiles are configured."""
    result = [
        types.Tool(
            name=VENDOR_PREFIX + "discover",
            description=(
                "List configured vendor-spec/1 robots visible to this principal, with online/latch state "
                "and permitted advertised verbs."
            ),
            inputSchema={
                "type": "object",
                "properties": {},
                "additionalProperties": False,
            },
        ),
        types.Tool(
            name=VENDOR_PREFIX + "state",
            description="Read cached vendor-spec/1 state, latch status, heartbeat age, and last safety event.",
            inputSchema={
                "type": "object",
                "properties": {"robot_id": {"type": "string", "minLength": 1}},
                "required": ["robot_id"],
                "additionalProperties": False,
            },
        ),
        types.Tool(
            name=VENDOR_PREFIX + "invoke",
            description=(
                "Invoke an advertised SPEC-VENDOR-NODE-V1 verb on a vendor robot. Gateway grants, "
                "max_safety_tier, rate limit, and software latch apply; non-observe verbs require rearm."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "robot_id": {"type": "string", "minLength": 1},
                    "verb": {"type": "string", "minLength": 1},
                    "params": {"type": "object"},
                },
                "required": ["robot_id", "verb", "params"],
                "additionalProperties": False,
            },
        ),
        types.Tool(
            name=VENDOR_PREFIX + "estop",
            description=(
                "Immediately latch the vendor robot in the gateway and issue robot.estop + robot.release_control. "
                "Bypasses rate limit and latch. Software stop is not a hardware E-stop."
            ),
            inputSchema={
                "type": "object",
                "properties": {
                    "robot_id": {"type": "string", "minLength": 1},
                    "reason": {"type": "string"},
                },
                "required": ["robot_id"],
                "additionalProperties": False,
            },
        ),
    ]
    if allow_rearm:
        result.append(
            types.Tool(
                name=VENDOR_PREFIX + "rearm",
                description=(
                    "Clear the gateway software latch for a vendor-spec/1 robot after verifying robot.heartbeat. "
                    "Never releases a hardware E-stop."
                ),
                inputSchema={
                    "type": "object",
                    "properties": {
                        "robot_id": {"type": "string", "minLength": 1},
                        "reason": {"type": "string"},
                    },
                    "required": ["robot_id"],
                    "additionalProperties": False,
                },
            )
        )
    return result
