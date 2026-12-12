# ARP Rust SDK (`robot-client` & `robot-model`)

Native Rust client for the Agentic Robot Platform (`robot-exec/1` & `robot-exec/2`) with **20/20 API parity** with the Python SDK (`arp-sdk`). The Python binding (`robot-sdk-py`) wraps this exact Rust crate.

See [`docs/sdk-api-reference.md`](../../../docs/sdk-api-reference.md) for the full dual-language Python & Rust API reference manual.

## Crates

| Crate | Purpose |
| --- | --- |
| `robot-model` | Wire models (`DeviceDefinition`, `RobotState`, `Session`, `MoveTo`, `TaskSnapshot`, `StopSnapshot`, `WireEvent`, `SdkError`), JSON schema validation, and strict codec. |
| `robot-client` | Async Tokio `Client` implementing all 20 execution API methods, session lease heartbeats, cursor-based gap recovery, and pluggable transports (`ws`, `zenoh`, `testing`). |
| `robot-sdk-py` | PyO3 `abi3-py310` Python extension wrapping `robot-client`. |

## Cargo Dependencies & Feature Flags

```toml
[dependencies]
robot-model = { git = "https://github.com/dorobot-org/arp-sdk", package = "robot-model" }
robot-client = { git = "https://github.com/dorobot-org/arp-sdk", package = "robot-client", features = ["ws"] }
```

Available `robot-client` features:
- `ws` — WebSocket transport (`WsTransport`, TLS via `rustls`)
- `zenoh` — Zenoh 1.x TCP transport (`ZenohTransport`)
- `testing` — In-memory `ScriptedTransport` for deterministic unit tests

## Python ↔ Rust API Parity (20 / 20 Methods)

| Category | Python (`arp_sdk.Client`) | Rust (`robot_client::Client`) |
| --- | --- | --- |
| Discovery | `discover()`, `describe(robot_id)` | `discover()`, `describe(robot_id)` |
| State | `read_state(robot_id)`, `subscribe_state(robot_id, cursor=...)` | `read_state(robot_id)`, `subscribe_state(robot_id, cursor)` |
| Session | `open_session`, `claim`, `heartbeat`, `get_session`, `release_session` | `open_session`, `claim`, `heartbeat`, `get_session`, `release_session` |
| Task | `submit_move_to`, `lookup_submission`, `get_task`, `request_cancel`, `wait_task`, `watch_task` | `submit_move_to`, `lookup_submission`, `get_task`, `request_cancel`, `wait_task`, `watch_task` |
| Safety | `stop`, `get_stop`, `wait_stopped`, `rearm` | `stop`, `get_stop`, `wait_stopped`, `rearm` |
| Lifecycle | `close(timeout_s=...)` | `close(timeout)` |

## Runnable Examples

```bash
# Offline deterministic fake transport (zero network)
cargo run --manifest-path packages/arp-sdk/rust/Cargo.toml \
  -p robot-client --features testing --example navigation_fake

# Live WebSocket gateway inspection (read-only by default; set SDK_RUN_MOTION=1 for sim motion)
SDK_ENDPOINT=ws://127.0.0.1:9000/execution/v1 SDK_TOKEN=dev-token \
  cargo run --manifest-path packages/arp-sdk/rust/Cargo.toml \
    -p robot-client --features ws --example ws_quickstart
```

## Cross-Language Consistency Verification (`Python` vs `Rust`)

Run the shared parity suite against identical live loopback gateways (plus a shared-gateway interop test where Python submits and Rust queries/cancels the same task):

```bash
# WebSocket transport
python3 tools/sdk/cross_lang_parity.py --transport ws --output out/parity-ws

# Zenoh transport
python3 tools/sdk/cross_lang_parity.py --transport zenoh --output out/parity-zenoh
```

The harness compares every field, task phase transition, stream gap/snapshot event, stop evidence, and error code/category/retry-advice between Python and Rust, writing `parity_report.json` (`diff_count == 0`).
