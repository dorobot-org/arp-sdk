# Cross-repository contract sync

Runbook for syncing contracts shared with `dora-rs/dora-nav` and `dora-rs/dora-moveit`.
`services/robot-gateway/tests/execution/test_contract_sync.py` parses this file: the heads below and the table's
SHA-256 values are its inputs, so every copied contract file changes together with its row.

## Owners

| Contract | Owner | The SDK side |
|---|---|---|
| `arm_api` 1.0, `arm-exec/2`, `arm_controller_contract` | `dora-rs/dora-moveit` | copies, never edits |
| `nav_api` 1.5, `nav-exec/2`, `nav-source/1` | `dora-rs/dora-nav` | copies, never edits |
| `robot-exec/1` (frozen), `robot-exec/2`, the shared capabilities vectors | `dorobot-org/arp-sdk` | owns |

One owner edits; the other side copies byte for byte.

## Pinned heads

Compared read-only via `git archive`:

- dora-moveit arm-exec/2: `aaa8af1042008908ca342a4d3daf069e1e9f50fd`
- dora-moveit arm_controller_contract 1.2: `b5ddec9`
- dora-moveit arm_api 1.0: `aaa8af1042008908ca342a4d3daf069e1e9f50fd`
- dora-nav nav_api 1.5: `2811c6e1`
- dora-nav nav-exec/2: `3fb5d54e`
- arm_exec version: `2.0`
- arm_exec fingerprint: `e26df3702934be77`
- arm_controller_contract fingerprint: `970c4e30a7815030`

Notes:

- `aaa8af1` (`aaa8af1042008908ca342a4d3daf069e1e9f50fd`) is the frozen `dora-moveit` `arm-exec/2` head.
- `arm_exec` fingerprint is recomputed by `test_contract_sync.py`: 16 hex digits of SHA-256 over the schema's sorted
  field paths (`versions.fingerprint(Schema.field_paths())`).
- `arm_controller_contract` fingerprint is recorded only: its fields live in `dora-moveit` code the SDK does not copy.

## Copied and generated files

| SDK path | Source | SHA-256 |
|---|---|---|
| `services/robot-gateway/robot_gateway/providers/arm_exec_v2.schema.json` | dora-moveit `dora_moveit/dora_moveit/contracts/arm_exec_v2.schema.json` at `aaa8af1` | `f4472ef2e929eef6fa03817a495b8206632954008c69f77bcd278028e5a32446` |
| `services/robot-gateway/tests/fixtures/arm_execution/arm_exec_v2.json` | dora-moveit `dora_moveit/dora_moveit/contracts/test_vectors/arm_exec_v2.json` at `aaa8af1` | `1f80980b56d4d9649f10b3868fe9cd15c7b0f7d375d980a719b8ea3098e15f8d` |
| `services/robot-gateway/robot_gateway/providers/execution_v2.schema.json` | dora-nav `contracts/execution_v2.schema.json` at `3fb5d54e` | `e5ec235aadd46fe77ab8b96c5a9bc5664e651a4f4303c075f580ab17ecfd5abf` |
| `services/robot-gateway/tests/fixtures/nav_execution/execution_v2.json` | dora-nav `contracts/test_vectors/execution_v2.json` at `3fb5d54e` | `8daaff0d05cc53467c1366b04a4495b5a9765abf25587972c6eec995b20079df` |
| `services/robot-gateway/tests/fixtures/nav_source/source_basis_v1.json` | dora-nav `contracts/test_vectors/source_basis_v1.json` at `3fb5d54e` | `28a27070da84bbb87d427083521b7a4bdcfac0d6c2775a6841195e4e16097d98` |
| `packages/arp-sdk/contracts/capabilities/schema.json` | SDK-owned | `7a50f3b3d901cb34fc52703c692210398f6885151c3e122fab63255b7c593d61` |
| `packages/arp-sdk/contracts/capabilities/vectors.json` | SDK `generate_vectors.py` over dora-nav `2811c6e1` and dora-moveit `aaa8af1` | `00993f34fa302333eb1ab08b0094da2e0df3d11a53242b7955f7f3aa43e263e9` |

A `.sha256` file next to a copy is the owner's own (`sha256sum` format) and must agree with the table.

## Runbook

1. **Owners.** Only the owner edits a contract; check the table above.
2. **Version tables.** `dora-moveit` `contracts/versions.yaml` (`arm_api`, `arm_exec`, `arm_controller_contract`),
   `dora-nav` `contracts/versions.yaml` (`nav_api`), SDK `SchemaVersion`.
3. **Copy.** Read the owner's file at a named commit with `git archive` (never a dirty working tree), copy it byte for
   byte, and compare its SHA-256 with the owner's `.sha256` file. Update the row and the heads above.
4. **Digests.** Regenerate `capabilities/vectors.json` from both owners' builders. The test recomputes every digest
   from its inputs with canonical JSON.
5. **Error and result tables.** `services/robot-gateway/robot_gateway/providers/arm_errors.json` maps every
   `ArmError` code and detail of the pinned schema; `test_contract_sync.py` compares the two.
6. **Environment names and modes.** `ARM_EXEC_CONFIG`, `ARM_API_APP_PORT=off`, `ARM_API_OPERATOR_PORT`,
   `NAV_CAPABILITIES_CONFIG`, `NAV_API_PORT=off`.
7. **Conformance.** The SDK runs its provider tests against the copied vectors and an in-process fake
   (`tests/execution/fake_arm_exec.py`).
8. **Run.** `test_contract_sync.py`, `test_arm_execution_wire.py`, `test_nav_execution_wire.py`,
   `test_capabilities.py`, and the gateway suite.
9. **Clock and host.** `arm-exec/2` and `nav-exec/2` sockets run on the gateway's host and share its `boot_id`.
10. **Process.** One pull request per repository, cross-linked; neither merges until both have run steps 3–5.
