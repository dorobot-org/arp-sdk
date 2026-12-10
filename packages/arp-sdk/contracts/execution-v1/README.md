# Internal execution contract: robot-exec/1

This binding serves the approved SDK/gateway execution model. It is neither
Vendor V3 nor an AIEP wire implementation. Authorization, resource arbitration,
source-time freshness and device limits remain server/provider responsibilities.

`schema.json` is a bundle of named JSON Schema roots exported from `robot-model`.
Select the appropriate root (`request`, `definition`, `task`, etc.). It is not a
single schema for an envelope containing all those roots. JSON Schema expresses
structure; callers must also use Rust validation for u64 bounds, finite floats,
conditional observation requirements, units, versions, and other semantic checks.

`vectors.json` contains independently written inputs and expected acceptance,
including one exact output byte vector. These are internal contract vectors,
not evidence of AIEP compliance. Run the Rust wire_contract tests to check them.

Requests carry a unique call_id for response correlation. Motion additionally
carries a stable RequestId for server deduplication; those IDs serve different
purposes. robot_id may be null only for discover. A body cannot declare principal;
the transport/gateway authenticates callers outside this envelope.

IDs are distinct string newtypes. Sequence, nanosecond and control epoch u64s use
canonical decimal strings in JSON to preserve values greater than 2^53. Source
clock domains accompany timestamps; client receipt time is not source time.
Optional yaw means no final orientation requirement, never an implicit zero.
Motion limits use metres/second and radians/second. Device definitions keep
availability separate from static support. Only advertised and authorized
operations can be executed; schema acceptance does not confer permission.

Direct Rust values can be constructed with invalid f64s. encode_request and
semantic_bytes therefore validate first and return Result; neither silently
serializes NaN as null. semantic_bytes normalizes signed zero. A server's full
submission digest must also cover operation/resource/definition_version, not
just motion, while excluding reauthentication/session identity.

Frames are bounded to 1 MiB and serde's default nesting limit; duplicate keys,
unknown request fields and malformed/unsupported versions are rejected. These
are local resource bounds, not hardware timing or AIEP framing limits.

Reproduce (from packages/open-robot-sdk/rust):

    cargo test --workspace
    cargo fmt --check
    cargo run --quiet -p robot-model --example export_schema > ../contracts/execution-v1/schema.json

Toolchain: rust-toolchain.toml pins Rust 1.98.1. Cargo.lock pins dependency versions.
No network sessions, PyO3, Nav or robot driver dependencies belong in robot-model.

Network binding (first tested combination): Rust zenoh 1.8.0 and
Python eclipse-zenoh 1.8.0, direct TCP client/peer on loopback with scouting
turned off. No existing router is contacted in the integration tests; other
router deployments need their own compatibility validation. Rust and Python
Zenoh sessions, when imported in one process, are independent runtimes.

WS uses `/execution/v1` with an Authorization bearer header; Zenoh uses
`robot-exec/v1/{robot_id}/rpc` with the credential in the query attachment.
`_discovery` is reserved for robot-less discovery. Task envelopes cannot supply
principal. Session IDs are checked against both authenticated owner and robot.
The Rust WS client supports wss; the initial Zenoh binding supplies TCP and must
be placed on the deployment's protected link. The test endpoints use loopback.
Credentials are not logged or included in replies. Invalid frames are rejected
before execution, including duplicate keys and oversized messages.

Observation is bounded cursor polling: `watch_task` and `subscribe_state`
requests return arrays of WireEvent, at most gap + current snapshot for a task.
Zenoh uses `robot-exec/v1/{robot_id}/events`, an authenticated queryable rather
than a public broadcast. WS uses the same execution endpoint. Each poll checks
current authorization; a cursor discontinuity emits gap and the client queries
the authoritative snapshot. A closed or slow stream does not cancel a task.

The WS transport uses bounded request-scoped connections. Logical sessions are
independent of socket lifetime and require the client's own heartbeat; closing
one read connection never releases another caller's control. Explicit release
or session expiry withdraws authority. Neither network transport retries writes;
post-send failures are uncertain and require lookup_submission. Transport close
terminates observation tasks and prevents new requests.

The execution-only ASGI app is built with `build_execution_app(rpc)` and mounts
no legacy control endpoint. `build_execution_rpc` takes an explicitly configured
coordinator and verifier; provider/source clocks, local supervision and deployment
parameters are assembled by the robot integration package, not guessed by the
network adapter. The original legacy app is a separate historical deployment.

Run real network tests from the repository root with the isolated gateway Python:

    SDK_GATEWAY_PYTHON=/absolute/path/to/python3.11 cargo +1.98.1 test \
      --manifest-path packages/open-robot-sdk/rust/Cargo.toml \
      -p robot-client --features ws,zenoh --test network_transport

The fixture starts fake feedback and a temporary journal, never a robot driver.
Missing dependencies fail the gate; these tests do not certify physical stop or
AIEP interoperability.

Navigation success includes a persisted `NavigationResult`: accepted goal,
final map pose with its actual source identifier/time, configured XY/yaw
tolerances, controller completion time and decision basis. An omitted goal yaw
has no heading constraint. The shared Rust model validates finite values,
nonnegative tolerances and pose/goal agreement; the gateway additionally binds
the result to the accepted task, trusted source clock, freshness and hard deadline.
Missing/unproven backend results fail the task and retain the gate, even if the
backend phase says succeeded. Later state reads cannot rewrite arrival evidence.
Arrival evidence is distinct from independently confirmed physical stop.

Execution grants match tenant exactly as well as principal and robot. A grant
with no tenant applies only to a tenantless principal. Observation freshness is
bounded by the trusted source's maximum age; caller limits can tighten it only.
Only application Client owners retain session heartbeats; subscriptions and
internal polling workers cannot extend control after the last owner is dropped.
