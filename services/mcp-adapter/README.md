# mcp-adapter: robot-exec/2 MCP tools (P12c)

The MCP projection of the gateway's robot-exec/2 execution contract. The adapter keeps no task state machine. Every
tool call goes to the one `ExecutionRpc` authority under the caller's gateway principal, which applies
authorization, task authority, leases and stops. Nothing here talks to hardware directly, and no tool releases a
hardware e-stop.

## Tools

The tools are `robot_v2_<op>` with input `{robot_id, params}`. `params` is exactly the shared schema's branch
(`_native.contract_schemas_v2()`), and U64 values are decimal strings. `structuredContent` is the gateway outcome
unchanged, the same JSON is sent as one text block, and `isError` equals `status == "error"`.

| Tool | Operation | Notes |
|---|---|---|
| `robot_v2_discover` | discover | `robot_id` may be null |
| `robot_v2_describe` | describe | components, limits, gripper normalisation |
| `robot_v2_read_state` | read_state | `RobotStateV2` for a base robot; `ArmRobotStateV2` (arm part only) for an arm-only robot |
| `robot_v2_open_session` / `_claim` / `_get_session` / `_release_session` | sessions | a scope stop ends the session that held the stopped resource |
| `robot_v2_heartbeat` | heartbeat | listed only without the keeper (see below) |
| `robot_v2_submit_motion` | submit_motion | `move_to`, `arm_named`, `arm_joints`, `arm_pose`, `arm_relative`, `gripper`; `plan_only` plans without moving |
| `robot_v2_lookup_submission` / `_get_task` / `_request_cancel` | tasks | an arm `ABORTED` record gives `error.code = BACKEND_ABORTED`, `detail` = the arm's reason |
| `robot_v2_stop` / `_get_stop` | stop | `{"robot": true}` or `{"resource": r}` (a resource stops its whole stop domain) |
| `robot_v2_rearm` | rearm | listed only with `allow_rearm`; still the gateway's stop-proof rearm |
| `robot_v2_binding` | adapter | `{resource}` → `{resource, backend_instance, boot_id, latched, control_epoch, latch_reason}`: the arm-exec/2 instance, plus the resource's latch and epoch read in one pass (the first rearm's `expected_epoch`); needs `read` |
| `robot_v2_sessions` | adapter | this connection's sessions and their keeper state |

`open_session`, `claim`, `submit_motion` and `rearm` also take an optional `dry_run: true`: the adapter validates
the exact request and returns it without sending it. `stop`, `release_session`, `request_cancel` and `heartbeat`
refuse `dry_run`, so a stop or release is never answered "ok" without having happened. Streams (`subscribe_state`, `watch_task`) are not tools; poll `read_state` and `get_task`.

## Sessions and the keeper

A connection releases the sessions it opened when it closes (the HTTP session ends, or stdio closes). The gateway's
session timeout is the deadman in every case.

- **Keeper off** (`keepalive_idle_s: null`, the P12c proxy deployment). The client sends `robot_v2_heartbeat`. If it
  dies, the session expires and its claims stop.
- **Keeper on** (`keepalive_idle_s` > 0, for direct model clients). The adapter heartbeats each session this
  connection opened, at the session's interval. It stops on release, on a heartbeat error (it never reopens or
  re-claims) and on close. A session whose keeper stopped while the gateway still holds it is still released when
  the connection closes. It releases the session after `keepalive_idle_s` without any tool call.
  `robot_v2_heartbeat` is then not listed, because the keeper owns the sequence.

## Running a host

```
mcp-adapter serve --config host.json      # or: python -m mcp_adapter.host serve --config host.json
```

For in-process use, `mcp_adapter.app.build_app_v2(*, rpc, mount_path="/mcp", allow_rearm=False,
keepalive_idle_s=None)` returns the Starlette app for an existing supervised coordinator.

The config is strict. Unknown keys are refused, and no deployment value has a default. Paths are relative to the
config file.

```json
{
  "profiles": ["arm-profile.json"],
  "store": {"path": "state/tasks.sqlite", "namespace_ttl_ns": 30000000000, "history_ttl_ns": 60000000000, "max_tasks": 100},
  "clock": {"suspend_tolerance_ns": 100000000},
  "settings": {"session_timeout_ns": 3000000000, "heartbeat_interval_ns": 1000000000, "gate_lease_ns": 100000000,
               "renewal_period_ns": 40000000, "provider_timeout_s": 1.0},
  "principals": [{"subject": "p12c-proxy", "token_env": "P12C_PROXY_TOKEN"}],
  "grants": [{"principal": "p12c-proxy", "robot_glob": "arm-1",
              "verb_allow": ["execution.read", "execution.arm.move", "execution.gripper.move", "execution.stop", "execution.rearm"]}],
  "supervise_period_s": 0.02,
  "mcp": {"transport": "http", "host": "127.0.0.1", "port": 8765, "mount_path": "/mcp",
          "allow_rearm": true, "keepalive_idle_s": null}
}
```

The values above are illustrative. The session, lease and arm execution timings (`settings`, the profile's arm
`execution` policy) are user decisions for each robot.

- **HTTP** binds loopback only (`127.0.0.1`, `::1`, `localhost`); any other host is refused. Every request needs
  `Authorization: Bearer <token>`. The ready URL goes to stderr as `{"mcp": "http://127.0.0.1:<port>/mcp/"}`.
- **stdio** (`"transport": "stdio", "principal": "<subject>"`) serves one principal on stdin/stdout.
- **Tokens** are never in the config. Each principal names the environment variable that holds its token. An
  arm-exec/2 endpoint's token is read from its profile's `token_env`.
- **The host never arms a robot.** Stop domains start latched after `recover()`; rearm is an explicit, stop-proof
  decision.
- **One stop path.** SIGINT, SIGTERM, a failed supervision loop (even during startup) or close all ask the host to
  stop. From then on:
  - no tool call reaches the gateway (`SERVICE_STOPPING`);
  - supervision stops and every claim is revoked, so the robots stop;
  - only then does the HTTP server shut down, dropping clients that keep a stream open;
  - the store closes last, even if the revoke failed, and the process exits (status 0 on a signal; the error on a
    supervision failure).
- **stdio.** The host announces `{"mcp": "stdio"}` on stderr once it serves. A stop does not wait for the client to
  close stdin, because MCP's stdin reader blocks in a thread. The CLI exits as soon as the host is closed.
- **Embedding.** `run()` installs the SIGINT/SIGTERM handlers itself when it runs in the main thread. When it
  returns it puts back the handlers that were there before. An embedded stdio `run()` returns after a stop, but its
  event loop's teardown can still wait for MCP's stdin reader until stdin closes; the CLI exits instead.
