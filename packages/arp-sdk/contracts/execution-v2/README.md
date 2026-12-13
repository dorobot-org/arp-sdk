# robot-exec/2 execution contract

> **Working draft.** This contract belongs to an experimental ARP prototype and may change without notice. It is not a published ARP specification; see the [repository README](../../../../README.md).

robot-exec/2 describes a robot made of components: a mobile base with optionally an arm and its gripper, or an arm
(and optionally its gripper) without a base, such as a table-top arm. It has its own bundle, routes and
version marker (`"robot-exec/2"`). **robot-exec/1 is frozen**: `contracts/execution-v1` stays byte-identical, and
`rust/crates/robot-model/tests/v1_frozen.rs` pins its SHA-256 hashes and every vector's verdict.

## Files

- `schema.json`: generated from the Rust types in `robot_model::v2` (`contract_schemas_v2()`). Regenerate with
  `cargo run -p robot-model --example export_schema_v2 > ../contracts/execution-v2/schema.json` from
  `packages/arp-sdk/rust`; `wire_contract_v2.rs` fails when the file and the types differ.
- `vectors.json`:
  - `models`: each a value with the model name that must accept (`valid: true`) or refuse it. The names are those
    of `robot_model::validate_value` and `_native.validate_model` / `decode_model`.
  - `wire`: robot-exec/2 request frames for `validate_request_v2` (Rust and `_native`), with the canonical encoding
    where given.

  Values follow `contracts/capabilities/vectors.json` (the Hunter base and the reference arm with its gripper).

## Operations

A request is `{schema: "robot-exec/2", call_id, robot_id, operation: {op, params}}`, decoded with the v1 limits:
at most 1 MiB, no duplicate keys, no trailing JSON, `U64` values as canonical decimal strings. `robot_id` is required
for everything but `discover`. A reply is `{schema: "robot-exec/2", call_id, outcome}` with the v1 outcome.

The v1 operations carry over, except:

- `submit_move_to` is gone. `submit_motion {session_id, control_epoch, request_id, definition_version, resource,
  motion}` replaces it; `resource` must be the one the motion acts on (`move_to` base, arm motions arm, `gripper`
  gripper).
- A session is robot-wide. `open_session {}` names no resource; `claim {session_id, resources}` claims a non-empty
  set, ordered base < arm < gripper, all or none.
- `stop {scope, stop_request_id}` takes a `StopScope`: the whole robot or one resource.
- `rearm {resource, expected_epoch, reason}` is unchanged and per resource.
- `discover` answers a list of `DiscoveryEntry {robot_id, schemas, definition}`: the schemas each robot is served
  with, and its v2 definition exactly when one of them is robot-exec/2. The v1 `discover` reply is unchanged
  (frozen), so it cannot carry `schemas`.

## Model

- `DeviceDefinitionV2`: the v1 definition fields plus `components`. A v1 client is shown `v1_view()`, the same
  definition without components or operation resources.
  - `components` are listed base, arm, gripper, at most one of each, and a v2 robot always has its base. A
    component of kind `mobile_base`, `arm` or `gripper` is offered as resource `base`, `arm` or `gripper`. A gripper
    needs its arm.
  - Each component has `api {name, version}` (`MAJOR.MINOR`), the pinned `config_digest` (64 lowercase hex),
    `frames` (robot frame names, unique, each one of the definition's `frames`) and `limits` keyed by its kind:
    `{"mobile_base": {...}}`, `{"arm": {...}}` or `{"gripper": {...}}`.
  - `static_limits` equals the base component's linear and angular limits. A robot without a base (its first
    component an arm) cannot drive: its `static_limits` are `0.0` and `0.0`. `units` need `position` m and `angle`
    rad, as in v1.
  - Each operation lists the `resources` it needs: non-empty, unique, ordered base < arm < gripper, each offered by
    a component.
- Limits:
  - `mobile_base`: `linear_speed_m_s`, `angular_speed_rad_s`, `reverse_speed_m_s`, each finite and non-negative.
  - `arm`: `joints` (unique names, `lower < upper`, positive `velocity`), positive `max_relative_step_m`,
    `workspace` (`null` or a box with `min` not above `max`), positive `motion_timeout_s`, unique `named_poses`.
  - `gripper`: `kind`, `position {min, max, open, closed}`, `effort {min, max}`, `command_timeout_s`, each optional.
    Ranges lie inside [0, 1] with `min < max`; `open` and `closed` are the two ends; the timeout is positive. For an
    `arm_api` 1.0 gripper the gateway fills all four (position 0–1 with open 1 and closed 0, effort 0–1, the timeout
    from `tolerances.ee_timeout_s`).
- `Motion`, tagged by `kind`: `move_to` (the v1 motion, base), `arm_named {name}`, `arm_joints {positions}`,
  `arm_pose {position, orientation?, frame}` (a unit quaternion), `arm_relative {dx, dy, dz, frame}`,
  `vla_policy {skill, policy_id, tier (edge | cloud), endpoint?, cloud_timeout_ms, handover_duration_s,
  hold_on_revoke, query_hz?}` (arm), and `gripper {position, effort?}` (both within [0, 1]). Arm and gripper
  motions carry `plan_only`, a positive `budget_ns` and `valid_until`.
- `TaskResult`, tagged by `kind`: `navigation` (the v1 result); `arm_motion {executed, plan, measured}`, where
  `plan` carries `final_joints` and `measured {source_id, seq, sampled_at, positions, tolerance_rad}` is present
  exactly when `executed`, names the planned joints and is within tolerance of each; `gripper {executed, measured}`,
  where `measured {outcome: reached | blocked, position, source_id, seq, sampled_at}` is present exactly when
  `executed`; `vla_policy {executed, policy_id, tier, chunks_accepted, chunks_dropped, safe_hold_count,
  avg_rtt_ms, max_joint_step_rad, measured}`, where `measured {source_id, seq, sampled_at, positions}` is present
  exactly when `executed`.
- `TaskSnapshotV2`: the v1 task fields plus `resource`; `result` is a `TaskResult` of the resource's kind, present
  exactly when `succeeded`; `evidence` is `not_executed` (this task and epoch) or `stopped` with the `StopEvidenceV2` of the
  task's own resource, robot and epoch. `WireEventV2.task` carries it. Schema bundle key `task`.
- `ComponentDefinition.reports_rc`: present on the `mobile_base` component only.
- `StopScope`: exactly one of `{"robot": true}` (the whole robot) and `{"resource": r}`.
- `StopEvidenceV2`, tagged by `kind`:
  - `base`: the v1 evidence;
  - `arm`: the adapter's confirmed stop, and samples `first_seq..last_seq` that are contiguous (`samples` equals
    their count, at least two) over a window ordered in one clock domain, with each joint's non-negative position
    range and the largest gap. The stillness threshold, window and largest allowed gap are the gateway's policy;
    the model does not choose them.
  - `gripper`: the gripper is `idle`, `reached` or `blocked`, or `failed` with fault `stopped` or `estop`.
- `RobotStateV2`: the v1 base state plus an optional `arm` part (`joints {names, positions}`, `tool_pose`,
  `gripper {position, state}`) with its own `source_timestamp`, `source_id` and `valid`. `v1_view()` is the base.
- `ArmRobotStateV2`: the state of a robot without a base, `{robot_id, arm, resources}`. `arm` is the same part as
  above, `null` while the arm reports no stamped sample; it has no base pose, so none is invented. `resources` lists
  each resource of the robot's stop domain once, as `ResourceControl {resource, control_epoch, latched}`: the
  gateway's control epoch and whether the resource is latched (stopped until a stop-proof rearm, which advances the
  epoch). A stop latches the whole domain. `WireEventV2` carries it as `{kind: "arm_state", value}`; a base robot's
  state stays `{kind: "state", value: RobotStateV2}`.

From Python, the `U64` fields are integers (the binding converts by key, including the v2 `first_seq`, `last_seq`,
`samples`, `max_gap_ns` and `seq`); on the wire they are canonical decimal strings, as in v1.

## How the gateway runs arm and gripper tasks

The arm component is served over dora-moveit's `arm-exec/2` (frozen at `aaa8af1`, dora-moveit master; the copies and their SHA-256 are
in `contracts/SYNC.md`). What a client sees:

- **Profile.** An arm needs `stop_evidence` (`stillness_rad`, `window_ns`, `max_gap_ns`, and `max_age_ns`, the
  age bound of the arm's and the gripper's evidence when the domain proof is checked, separate from the base's
  `recovery.max_age_ns`) and `execution`
  (`health_ttl_ns`, `lease_ttl_ns`, `renewal_period_ns` below the lease, `rearm_budgets_ns {adapter < relay <
  provider}`), all positive integers from the profile, never defaulted. Without them a motion is refused
  `EXECUTION_POLICY_MISSING` and a rearm `EVIDENCE_POLICY_MISSING` / `EXECUTION_POLICY_MISSING`.
- **Acceptance.** `valid_until` in another clock domain is `CLOCK_UNMAPPED`, an expired one `REQUEST_EXPIRED`, a
  frame the profile does not map `UNSUPPORTED_FRAME`, all before anything is recorded or sent.
- **Running.** The gateway renews the motion's lease and keeps the arm's health; a lapse of either stops the arm
  and the gripper. A definite refusal by the arm fails the task with its mapped code and latches the domain.
- **Settling.** Every arm or gripper task ends with a task-scoped `retire`. A motion still active is stopped and
  proven still; a motion that had already finished has no fence stop to prove, so the gateway revokes the arm
  domain, proves the stop and needs a `rearm` before the next motion. That revoke waits while the other resource
  of the domain still has a running task (its motion is not cancelled), and one revoke then proves both. A
  plan-only motion settles `not_executed`, with no rearm needed.
- **Lost samples.** A joint sample lost in transport inside a stop window (`BACKEND_UNCONFIRMED` `SEQ_GAP`) fails
  every proof of that revoke until the backend's 30 s history drops it, since the window starts at its confirmation:
  the next proof revokes again for a new confirmation and a new window (dora-moveit `ARM_EXEC.md` §Evidence). Other
  unconfirmed answers replay the revoke.
- **Rearm.** The backend rearm cites the revoke whose windows the attempt checked, and is sent only when the arm's
  and the gripper's stop windows were both read clean under the latest revoke with no failed read since; otherwise
  the attempt is refused `RECOVERY_UNPROVEN` and the domain stays latched. While a rearm attempt runs, the gateway's
  reconcile cycle starts no new proof of its stop domain (one already under way may still end first, and its failed
  read then refuses the attempt), and a second rearm of it is refused `STALE_RESET`.
- **Availability.** A moment of `ready: false`, or a lost reply, fails that health pulse and latches the domain;
  a stop still reaches the arm. Only a change of identity (binding, instance, pinned capabilities, mode) or
  `restart_required` unbinds the arm until the gateway restarts; stops are still sent to it.
- **Results.** `arm_motion` is reported succeeded only with a stamped measurement within the arm's
  `arrival_tolerance` of every planned joint; otherwise the task fails `BACKEND_RESULT_UNPROVEN`.
- **Cancel** needs the claim permission of the task's resource (`arm.move` for arm, `gripper.move` for gripper).
- **Arm-only robots.** A profile whose components are an arm and maybe its gripper, with no base, has no Nav
  fields: exactly `robot_id`, `definition_version`, `simulation`, `versions {schema: "robot-exec/2", core,
  package}`, `components` and optional `policies {gripper_during_arm}` (`arm_requires_still_base` does not apply).
  The gateway opens no Nav endpoint and needs no base `recovery` settings for it. Its definition offers `arm_move`,
  `gripper` (with a gripper) and `stop`. Its `read_state` answers `ArmRobotStateV2` and `subscribe_state` an
  `arm_state` event (a `RobotStateV2` would need a base pose). robot-exec/1 needs a base: a robot-exec/1
  client does not discover an arm-only robot, and every robot-exec/1 frame for it is refused `SCHEMA_TOO_OLD`. A
  lone arm (no gripper) is a stop domain of one and rearms like the arm-and-gripper domain.
