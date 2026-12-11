# Component capabilities contract

> **Working draft.** This contract belongs to an experimental ARP prototype and may change without notice. It is not a published ARP specification; see the [repository README](../../../../README.md).

The read-only `capabilities` reply that a robot component's own interface answers, as the gateway reads and checks
it. Two interfaces answer it:

| | `nav_api` 1.5 (Dora Nav) | `arm_api` 1.0 (dora-moveit) |
|---|---|---|
| digest field | `config_sha256` | `description_sha256` |
| resources | `["base"]` | `["arm"]`, or `["arm", "gripper"]` exactly when `end_effector` is not `null` |
| limits | `max_linear`, `max_angular`, `max_reverse`, `reverse`: all numbers, or all `null` | `max_relative_step_m`, `workspace` (`null` or a box), `motion_timeout_s` |
| kind-specific | `rc` | `chains`, `end_effector`, `tolerances` |

The gateway never sends these commands to a robot. It reads the same block from the managed describe (`nav-exec/2`
`api_capabilities`, or the `arm-exec/2` describe) and checks it on open and on every health pulse.

## Files

- `schema.json`: the shared top-level shape (JSON Schema 2020-12). Unknown fields are allowed.
- `vectors.json`: valid payloads produced by each owner's own builder, each with the pin that accepts it and what
  the check returns, and invalid payloads (edits of the valid ones), each with the error code it must raise. The
  `arm_api` vector also carries `description`, the owner's `description_plain` (not part of the payload), so that
  `test_contract_sync.py` recomputes both digests from their inputs (design §4.4 item 4); the gateway itself still
  never recomputes a digest.
- `generate_vectors.py`: regenerates `vectors.json` offline (below).

## Pinning and checking

A profile that declares `components` pins, per component: `api`, the minimum `MAJOR.MINOR`, the digest, and the
component's own `robot` name (`null` when the component reports none). `check_capabilities(payload, pin)` in
`services/robot-gateway/robot_gateway/providers/capabilities.py` fails closed:

- `BACKEND_VERSION`: the version is not `MAJOR.MINOR`, the major differs, or the minor is below the pin.
- `BACKEND_IDENTITY`: anything else that differs or is malformed: `api`, `robot`, `instance_id` (a canonical
  lowercase uuid4), the digest (64 lowercase hex characters, equal to the pin), resources, commands, frames, units
  (`position` m and `angle` rad are required), ports, limits, chains, `end_effector`, `tolerances.ee_timeout_s`.

A newer minor and unknown fields are accepted. The digest is compared with the pin and **never recomputed** by the
gateway: pins are computed offline from the owners' own builders, so a changed configuration needs a new pin.

Checks the schema cannot state: exactly one chain is `commandable`; joint names are unique and every joint has
`lower < upper` and a positive `velocity`; the workspace `min` does not exceed `max`; Nav limits are all numbers
(non-negative, with `reverse` true exactly when `max_reverse` is positive) or all `null`; resources follow
`end_effector`; a gripper needs a positive `tolerances.ee_timeout_s`.

## Checked limits

`CheckedCapabilities.limits` is normalized per interface:

- `nav_api`, all `null`: `{"verified": false}`. The profile's values are used alone and recorded unverified. A
  `null` is never read as zero.
- `nav_api`, numbers: `{"verified": true, "max_linear", "max_angular", "max_reverse", "reverse"}`.
- `arm_api`: `{"verified": true, "max_relative_step_m", "workspace", "motion_timeout_s", "joints", "named_poses",
  "gripper"}`, where `joints` and `named_poses` are the commandable chain's, and `gripper` is `null` or
  `{"kind", "command_timeout_s"}` with `command_timeout_s` from `tolerances.ee_timeout_s`.

## Regenerating the vectors

```bash
python generate_vectors.py --nav-root <Dora Nav checkout> --arm-root <dora-moveit checkout> > vectors.json
```

The Nav checkout must be at `2811c6e1` (`feat/nav-api-1-5-capabilities`, rebased from `08132118` with the same
`nav_command` content) and the dora-moveit checkout at `aaa8af1` (master with `arm-exec/2` merged, PRs #22 and #23;
the same `contracts/` and `arm_api` trees as the earlier pins `737d089` and `2adad88`; the unmanaged arm payload is
identical to the first read, `eccb451`). Use an interpreter with
numpy, pyarrow and PyYAML, which dora-moveit imports. Both builders are pure functions: nothing opens a socket.
The arm vectors are the reference arm with its gripper declared; their `description_sha256` equals the example in
dora-moveit `docs/ARM_API.md`. The managed one is what an `arm-exec/2` describe returns as `api_capabilities`:
`ports.app` is `null` and every motion verb lists no port, since `arm-exec/2` is its only door. A command with an
empty `ports` list is advertised but accepted on no `arm_api` port.
