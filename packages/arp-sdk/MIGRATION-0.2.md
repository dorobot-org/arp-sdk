# Migration to the native execution SDK (0.2.0a1)

This is an unreleased breaking development version. The Rust model/client and thin
PyO3 binding replace ad-hoc motion requests for the new execution path. There is
no claim of hardware or AIEP wire certification. Python 3.10+ is the client floor;
the Python gateway/MCP/WS services require 3.11+. Use prebuilt platform wheels;
a git/source install requires Rust and maturin.

## Public entry points

- `open_robot_sdk.Client`, its `.asyncio` view, and immutable `Session`,
  `TaskHandle`, `StopHandle` objects share the native runtime.
- `open_robot_sdk.errors`: `SdkError` carries code, retry advice and submission
  certainty. Local wait timeout or cancelled await never cancels remote motion.
  Never resubmit with a new RequestId after an unknown outcome; reconcile with
  `lookup_submission`. `stop(robot_id, resource, stop_request_id)` needs no TaskId.
- `open_robot_sdk.transports.WsTransport` and `ZenohTransport` are native execution
  transports. Historical Fleet transports have a different protocol.
- Gateway: compose `build_nav_execution`, then recover before serving and run its
  supervision loop. Construct one `ExecutionRpc` with a trusted verifier.
  `ws_adapter.build_app(rpc=rpc)` and `mcp_adapter.build_app(rpc=rpc)` share this
  authority. Neither mounts a legacy motion route. CLI bootstraps are explicitly
  unsupported until deployment configuration is supplied; old CLIs fail closed.
- MCP exposes fixed `robot_*` tools generated from the Rust wire schema. `params`
  uses canonical decimal strings for u64. Fixed waypoints require the same trusted
  `execution.static_target` grant through MCP and SDK; perception-driven motion
  requires a real observation resolver. Both require fresh local localization. MCP heartbeats are
  explicit, not inferred from other tool calls. Close releases only sessions that
  connection opened; gateway liveness independently stops abandoned control.
- MCP HTTP requires `mcp>=1.30,<2`: the authenticated tenant/subject is supplied to
  the MCP session manager, so another principal cannot reuse its session ID.
- Stop is controlled stop, not safety-rated hardware E-stop. Rearm is separately
  authorized and requires local stationary/fencing evidence.

`examples/execution_inspect.py` is a read-only new-client example. See the
`services/robot-gateway/tests/execution/` and `packages/arp-sdk/tests/` suites
for isolated motion examples and transport tests.
No example guesses hardware limits or automatically rearms a real robot.

## Root repository migration inventory

The following production/historical helpers and their tests now import public
errors. `_errors.py` is an alias shim with identical class identities; it is not a
second implementation. Historical errors do not imply execution compatibility.

- `packages/open-robot-sdk/open_robot_sdk/fleet/{__init__,_client,_proxy}.py`
- `packages/open-robot-sdk/open_robot_sdk/conformance/suites/client.py`
- `packages/open-robot-app/tests/test_portability.py` (app has no Fleet runtime consumer)
- `services/robot-gateway/robot_gateway/session.py` and tests
  `conftest.py`, `test_catalog.py`, `test_controller.py`, `test_session.py`
- `services/mcp-adapter/mcp_adapter/errors.py` and tests `conftest.py`, `test_errors.py`
- `services/ws-adapter/ws_adapter/{connection,errors}.py` and tests
  `conftest.py`, `test_errors.py`

Historical factory names are `build_legacy_gateway`, `build_legacy_app` and
`build_legacy_mcp_server`; use only for historical conformance. Existing tests
explicitly select them. The historical in-memory Fleet example and conformance
runner remain independent from the new execution gate. New validation is
`tools/sdk/test_execution_stack.py`, not the legacy conformance pass count.

## Sibling robot_sdk: not yet migrated

The isolated companion change pins `open-robot-sdk[zenoh,ws]>=0.1.1,<0.2.0` in its
root fleet extra and gateway; MCP/WS pin `robot-gateway<0.2.0`. Its existing git
0.1.1 development pin stays. `deploy/make_bundle.sh` has empty `EXTERNAL_PKGS`;
this change does not restore an SDK git fetch or include these services in the deb.

These 13 private-import sites deliberately remain on the 0.1 API, whose errors
module differs. They must be migrated before lifting the upper bound:

- `examples/quickstart/demo_fleet.py`
- `services/mcp-adapter/mcp_adapter/errors.py`
- `services/mcp-adapter/tests/{conftest,test_errors}.py`
- `services/robot-gateway/robot_gateway/session.py`
- `services/robot-gateway/tests/{conftest,test_catalog,test_controller,test_session}.py`
- `services/ws-adapter/ws_adapter/{connection,errors}.py`
- `services/ws-adapter/tests/{conftest,test_errors}.py`

Do not install these legacy services beside the new gateway under the same
package names. Use separate environments until their deployment is migrated.
