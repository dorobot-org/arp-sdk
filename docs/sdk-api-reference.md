# ARP SDK API Reference Manual (Python & Rust)

> **Applies to:** `arp-sdk` `0.2.0a2` (`robot-model` / `robot-client` `0.2.0-alpha.2`)  
> **Wire Contracts:** `robot-exec/1` (frozen) & `robot-exec/2` (multi-component draft)  
> **Languages Covered:** Python (`arp_sdk`, `>= 3.10`, `cp310-abi3`) & Rust (`robot-client` + `robot-model`, MSRV `1.98.1`)  
> **Experimental Notice:** This repository is a pre-release prototype of the Agentic Robot Protocol (ARP), not a published standard or functional-safety certification. See the warning in [`README.md`](../README.md).

---

## Table of Contents

1. [Overview, Installation & Compatibility](#1-overview-installation--compatibility)
2. [Python ↔ Rust Execution API Parity Matrix (20 / 20 Methods)](#2-python--rust-execution-api-parity-matrix-20--20-methods)
3. [Python SDK Reference (`arp_sdk` & `open_robot_sdk`)](#3-python-sdk-reference-arp_sdk--open_robot_sdk)
   - [3.1 `arp_sdk.Client` & `arp_sdk.AsyncClient`](#31-arp_sdkclient--arp_sdkasyncclient)
   - [3.2 Immutable Handles (`arp_sdk.handles`)](#32-immutable-handles-arp_sdkhandles)
   - [3.3 Event Streams (`NativeSubscription`)](#33-event-streams-nativesubscription)
   - [3.4 Transports (`arp_sdk.transports`)](#34-transports-arp_sdktransports)
   - [3.5 Errors (`arp_sdk.errors`)](#35-errors-arp_sdkerrors)
   - [3.6 Model Validation & Schema Codec (`arp_sdk._native`)](#36-model-validation--schema-codec-arp_sdk_native)
   - [3.7 Testing Facilities (`arp_sdk.testing`)](#37-testing-facilities-arp_sdktesting)
   - [3.8 Multi-Board Discovery (`arp_sdk.discovery`)](#38-multi-board-discovery-arp_sdkdiscovery)
   - [3.9 Legacy Fleet & Transport Exports (`arp_sdk.fleet`, `arp_sdk.transport`)](#39-legacy-fleet--transport-exports-arp_sdkfleet-arp_sdktransport)
   - [3.10 Compatibility Shim (`open_robot_sdk`)](#310-compatibility-shim-open_robot_sdk)
4. [Rust SDK Reference (`robot-client` & `robot-model`)](#4-rust-sdk-reference-robot-client--robot-model)
   - [4.1 `robot_client::Client` & `ClientOptions`](#41-robot_clientclient--clientoptions)
   - [4.2 Transports (`robot_client::transport`, `robot_client::transports`)](#42-transports-robot_clienttransport-robot_clienttransports)
   - [4.3 Testing Facilities (`robot_client::testing`)](#43-testing-facilities-robot_clienttesting)
   - [4.4 `robot_model` (`robot-exec/1` Frozen Types & Codecs)](#44-robot_model-robot-exec1-frozen-types--codecs)
   - [4.5 `robot_model::v2` (`robot-exec/2` Multi-Component Types & Codecs)](#45-robot_modelv2-robot-exec2-multi-component-types--codecs)
5. [Error Model, Retry Semantics & Safety Invariants](#5-error-model-retry-semantics--safety-invariants)
6. [Runnable Examples & Cross-Language Parity Verification](#6-runnable-examples--cross-language-parity-verification)

---

## 1. Overview, Installation & Compatibility

The ARP SDK provides a **non-authoritative execution client** over a shared Rust core (`robot-model` + `robot-client`). The Python package (`arp_sdk`) exposes the exact same Rust execution client and wire validation through a PyO3 `cp310-abi3` native extension (`robot-sdk-py`), guaranteeing identical wire serialization, state machine transitions, error codes, and cursor gap recovery across both languages.

### Python Installation (`>= 3.10`)

```bash
# Install a prebuilt cp310-abi3 wheel (x86_64 or aarch64) from GitHub Releases
pip install --no-index --only-binary=:all: arp_sdk-0.2.0a2-cp310-abi3-manylinux_2_34_x86_64.whl

# Or build from source with maturin
maturin develop --manifest-path packages/arp-sdk/rust/crates/robot-sdk-py/Cargo.toml
```

### Rust Cargo Dependency (`MSRV 1.98.1`)

```toml
[dependencies]
robot-model = { git = "https://github.com/dorobot-org/arp-sdk", package = "robot-model" }
robot-client = { git = "https://github.com/dorobot-org/arp-sdk", package = "robot-client", features = ["ws"] }
```

| `robot-client` Feature Flag | Enables |
| --- | --- |
| `ws` | `robot_client::transports::WsTransport` (WebSocket + `rustls`) |
| `zenoh` | `robot_client::transports::ZenohTransport` (Zenoh 1.x TCP session) |
| `testing` | `robot_client::testing::{ScriptedTransport, Action}` (deterministic in-memory transport) |

### Wire Contracts

JSON Schemas exported directly from `robot-model` live under [`packages/arp-sdk/contracts/`](../packages/arp-sdk/contracts/SYNC.md):
- `packages/arp-sdk/contracts/execution-v1/` — frozen `robot-exec/1` contract
- `packages/arp-sdk/contracts/execution-v2/` — multi-component `robot-exec/2` draft (`base`, `arm`, `gripper`)
- `packages/arp-sdk/contracts/capabilities/` — capability declaration schema

---

## 2. Python ↔ Rust Execution API Parity Matrix (20 / 20 Methods)

Every execution client operation has a 1-to-1 counterpart across Python (`arp_sdk.Client` / `arp_sdk.AsyncClient`) and Rust (`robot_client::Client`), verified automatically on both `ws` and `zenoh` transports by [`tools/sdk/cross_lang_parity.py`](../tools/sdk/cross_lang_parity.py).

| Category | Python (`Client` / `AsyncClient`) | Rust (`robot_client::Client`) | Description |
| --- | --- | --- | --- |
| **Discovery** | `discover()` | `discover(&self)` | List reachable robot device definitions |
| **Discovery** | `describe(robot_id)` | `describe(&self, robot_id)` | Fetch authoritative `DeviceDefinition` for one robot |
| **State** | `read_state(robot_id)` | `read_state(&self, robot_id)` | Fetch latest `RobotState` snapshot |
| **State** | `subscribe_state(robot_id, *, cursor=None)` | `subscribe_state(&self, robot_id, cursor)` | Subscribe to live `RobotState` events with gap recovery |
| **Session** | `open_session(robot_id, resource)` | `open_session(&self, robot_id, resource)` | Open a new lease session for a resource (`"base"`, `"arm"`, etc.) |
| **Session** | `claim(session)` | `claim(&self, session)` | Claim exclusive control authority on an opened session |
| **Session** | `heartbeat(session, sequence)` | `heartbeat(&self, session, sequence)` | Renew session lease with strictly increasing `sequence` |
| **Session** | `get_session(robot_id, session_id)` | `get_session(&self, robot_id, session_id)` | Query authoritative `SessionSnapshot` |
| **Session** | `release_session(session)` | `release_session(&self, session)` | Release control authority and stop session lease heartbeats |
| **Task** | `submit_move_to(session, request_id, definition_version, motion)` | `submit_move_to(&self, session, request_id, definition_version, motion)` | Submit an idempotent `MoveTo` navigation task |
| **Task** | `lookup_submission(robot_id, request_id)` | `lookup_submission(&self, robot_id, request_id)` | Reconcile an unknown/retried submission by `RequestId` |
| **Task** | `get_task(handle)` | `get_task(&self, handle)` | Fetch authoritative `TaskSnapshot` |
| **Task** | `request_cancel(handle, cancel_request_id)` | `request_cancel(&self, handle, cancel_request_id)` | Request remote task cancellation (idempotent via `CancelRequestId`) |
| **Task** | `wait_task(handle, *, timeout_s)` | `wait_task(&self, handle, timeout)` | Wait locally until task reaches a terminal `TaskPhase` |
| **Task** | `watch_task(handle, *, cursor=None)` | `watch_task(&self, handle, cursor)` | Subscribe to task progress stream with cursor gap recovery |
| **Safety** | `stop(robot_id, resource, stop_request_id)` | `stop(&self, robot_id, resource, stop_request_id)` | Latch stop domain and request immediate controlled stop |
| **Safety** | `get_stop(handle)` | `get_stop(&self, handle)` | Fetch authoritative `StopSnapshot` and `StopEvidence` |
| **Safety** | `wait_stopped(target, *, timeout_s)` | `wait_stopped(&self, target, timeout)` | Wait until physical stop is `Confirmed` (or rejected/timeout) |
| **Safety** | `rearm(robot_id, resource, expected_epoch, reason)` | `rearm(&self, robot_id, resource, expected_epoch, reason)` | Clear stop latch at `expected_epoch`, returning new `ControlEpoch` |
| **Lifecycle** | `close(*, timeout_s=1.0)` | `close(&self, timeout)` | Release owned sessions within bound and shut down transport |

---

## 3. Python SDK Reference (`arp_sdk` & `open_robot_sdk`)

Top-level package exports (`arp_sdk.__all__`):
- Execution SDK: `Client`, `AsyncClient`, `Session`, `TaskHandle`, `StopHandle`
- Legacy fleet & transport exports (retained for migration; see [`MIGRATION-0.2.md`](../packages/arp-sdk/MIGRATION-0.2.md)): `FleetClient`, `RobotProxy`, `Capabilities`, `Transport`, `TransportError`, `TransportTimeout`, `InMemoryTransport`, `WsTransport`, `ZenohTransport`

### 3.1 `arp_sdk.Client` & `arp_sdk.AsyncClient`

Defined in [`packages/arp-sdk/arp_sdk/client.py`](../packages/arp-sdk/arp_sdk/client.py) and typed in [`client.pyi`](../packages/arp-sdk/arp_sdk/client.pyi).

```python
class Client:
    asyncio: AsyncClient

    def __init__(
        self,
        *,
        transport: WsTransport | ZenohTransport | ScriptedTransport | PythonTransport,
        request_timeout_s: float = 5.0,
        poll_interval_s: float = 0.02,
    ) -> None: ...
```

- `client.asyncio` exposes an `AsyncClient` facade backed by the **same** native client instance and owned sessions.
- Construct one transport per `Client`. Calling `close()` closes the transport and releases owned sessions.
- Clients and handles are process-bound: using an inherited client/handle after `os.fork()` raises `ForkedClientError`.

#### Method Signatures (`Client` synchronous; `AsyncClient` identical with `async def`)

| Method | Parameters | Return Value | Notes |
| --- | --- | --- | --- |
| `discover()` | *(none)* | `list[dict[str, Any]]` | Returns list of `DeviceDefinition` dicts |
| `describe(robot_id)` | `robot_id: str` | `dict[str, Any]` | Authoritative `DeviceDefinition` |
| `read_state(robot_id)` | `robot_id: str` | `dict[str, Any]` | Current `RobotState` snapshot |
| `open_session(robot_id, resource)` | `robot_id: str`, `resource: str` | `Session` | Opens unclaimed session; starts internal lease tracking |
| `claim(session)` | `session: Session` | `Session` | Returns claimed `Session` (`claimed=True`, authoritative `control_epoch`) |
| `heartbeat(session, sequence)` | `session: Session`, `sequence: int` | `dict[str, Any]` | `SessionSnapshot`; `sequence` must strictly increase |
| `get_session(robot_id, session_id)` | `robot_id: str`, `session_id: str` | `dict[str, Any]` | Authoritative `SessionSnapshot` |
| `release_session(session)` | `session: Session` | `dict[str, Any]` | `SessionSnapshot` with `released=True` and optional `stop_handle` |
| `submit_move_to(session, request_id, definition_version, motion)` | `session: Session`, `request_id: dict`, `definition_version: str`, `motion: dict` | `dict[str, Any]` | `Submission` dict (`{"status": "accepted", "handle": TaskHandle}` or rejected/duplicate) |
| `lookup_submission(robot_id, request_id)` | `robot_id: str`, `request_id: dict` | `dict[str, Any]` | Reconciles ambiguous submission outcome after `SUBMISSION_UNKNOWN` |
| `get_task(handle)` | `handle: TaskHandle` | `dict[str, Any]` | Authoritative `TaskSnapshot` |
| `request_cancel(handle, cancel_request_id)` | `handle: TaskHandle`, `cancel_request_id: str` | `dict[str, Any]` | Authoritative `TaskSnapshot` after cancel request |
| `stop(robot_id, resource, stop_request_id)` | `robot_id: str`, `resource: str`, `stop_request_id: str` | `StopHandle` | Latches stop domain immediately |
| `get_stop(handle)` | `handle: StopHandle` | `dict[str, Any]` | Authoritative `StopSnapshot` |
| `rearm(robot_id, resource, expected_epoch, reason)` | `robot_id: str`, `resource: str`, `expected_epoch: int`, `reason: str` | `int` | New `control_epoch` after rearm succeeds |
| `wait_task(handle, *, timeout_s)` | `handle: TaskHandle`, `timeout_s: float` | `dict[str, Any]` | Polls/waits until terminal `TaskPhase`; raises `WaitTimeout` locally without cancelling remote task |
| `wait_stopped(target, *, timeout_s)` | `target: TaskHandle \| StopHandle`, `timeout_s: float` | `dict[str, Any]` | Waits for physical stop confirmation (`StopOutcome`) |
| `close(*, timeout_s=1.0)` | `timeout_s: float = 1.0` | `dict[str, Any]` | `CloseResult` (`release_outcomes`, `closed`) |
| `watch_task(handle, *, cursor=None)` | `handle: TaskHandle`, `cursor: dict \| None` | `NativeSubscription` | Task stream with automatic cursor gap detection & authoritative resync |
| `subscribe_state(robot_id, *, cursor=None)` | `robot_id: str`, `cursor: dict \| None` | `NativeSubscription` | State stream with automatic cursor gap detection & authoritative resync |

### 3.2 Immutable Handles (`arp_sdk.handles`)

Frozen dataclasses inheriting process-PID checking (`ForkedClientError` if used after `fork()`):

| Handle | Fields |
| --- | --- |
| `Session` | `session_id: str`, `robot_id: str`, `resource: str`, `control_epoch: int`, `namespace_id: str`, `heartbeat_interval_ns: int`, `expires_at_ns: int`, `boot_id: str`, `claimed: bool` |
| `TaskHandle` | `robot_id: str`, `task_id: str`, `service_epoch: str` |
| `StopHandle` | `robot_id: str`, `resource: str`, `stop_request_id: str`, `control_epoch: int` |

### 3.3 Event Streams (`NativeSubscription`)

Returned by `watch_task()` and `subscribe_state()`. Implements both synchronous iteration (`__iter__`, `__next__`) and asynchronous iteration (`__aiter__`, `__anext__`), plus explicit `close() -> None`.

- Each yielded item is a `WireEvent` dict (`{"kind": "task", ...}`, `{"kind": "state", ...}`, or `{"kind": "gap", "cursor": ...}` immediately followed by an authoritative resync snapshot).

### 3.4 Transports (`arp_sdk.transports`)

Import native execution transports from `arp_sdk.transports` (not the legacy `arp_sdk.fleet` transports):

```python
from arp_sdk.transports import WsTransport, ZenohTransport

ws = WsTransport(endpoint="ws://127.0.0.1:9000/execution/v1", token="bearer-token")
zenoh = ZenohTransport(endpoint="tcp/127.0.0.1:7447", token="bearer-token")
```

- `WsTransport(endpoint: str, token: str)` — Native Rust WebSocket transport (`rustls`).
- `ZenohTransport(endpoint: str, token: str)` — Native Rust Zenoh 1.x TCP transport (independent of Python `eclipse-zenoh`).
- Credentials are carried at the transport layer and are never serialized inside task payloads.

### 3.5 Errors (`arp_sdk.errors`)

#### Native Execution SDK Exceptions
- `SdkError(Exception)` — Base error carrying structured fields mirrored from Rust `robot_model::SdkError`:
  - `code: str` (default `"INVALID_ARGUMENT"`)
  - `category: str` (default `"validation"`)
  - `retry_advice: str` (`"never"` | `"query"` | `"retry_same_request"`)
  - `submission: str` (`"not_submitted"` | `"unknown"` | `"accepted"` | `"rejected"`)
  - `request_id: dict[str, Any] | None`
  - `task_id: str | None`
  - `detail: str`
- `WaitTimeout(SdkError)` — Local wait deadline expired; **no** remote cancellation was sent.
- `ForkedClientError(SdkError)` — Client or handle used in a child process after `fork()` (`code="FORKED_CLIENT"`, `category="lifecycle"`).
- `InternalError(SdkError)` — Client poisoned or internal invariant violated; reconcile any unknown submission via `lookup_submission()`.

#### Legacy Fleet Exceptions (retained for legacy `arp_sdk.fleet` consumers)
- `FleetError(Exception)` — Base legacy fleet error.
- `RobotNotFoundError(FleetError)` — Requested `robot_id` not present in fleet capabilities catalog.
- `VerbNotAdvertisedError(FleetError)` — Invoked verb not listed in robot's capabilities advert.
- `RobotResponseError(FleetError)` — Robot replied `ok=False` (`code`, `msg`, `robot_id`, `verb`, `details`).
- `FleetTimeoutError(FleetError)` — Blocking legacy fleet request timed out.

### 3.6 Model Validation, Native Client & Schema Codec (`arp_sdk._native`)

Low-level native classes and schema validation entrypoints exported by the PyO3 extension (`arp_sdk._native`):

- `NativeClient` — Low-level PyO3 class backing `arp_sdk.Client` and `arp_sdk.AsyncClient` (callers should construct `arp_sdk.Client`, not `NativeClient` directly).

| Function | Signature | Purpose |
| --- | --- | --- |
| `validate_model` | `(kind: str, value: Any) -> Any` | Validate a Python dict against a `robot-model` type name |
| `encode_model` | `(kind: str, value: Any) -> bytes` | Validate and serialize a model to canonical UTF-8 JSON bytes |
| `decode_model` | `(kind: str, raw: str) -> Any` | Strictly decode JSON string (`deny_unknown_fields`) into a validated dict |
| `semantic_submission` | `(value: dict[str, Any]) -> bytes` | Produce deterministic canonical bytes for `SubmissionSemantics` hashing |
| `contract_schemas` | `() -> str` | Return bundled `robot-exec/1` JSON Schema document |
| `contract_schemas_v2` | `() -> str` | Return bundled `robot-exec/2` JSON Schema document |

### 3.7 Testing Facilities (`arp_sdk.testing`)

Exports: `ScriptedTransport`, `PythonTransport`, `FakeClock`.

- `ScriptedTransport()` — Deterministic native in-memory transport with:
  - `reply(op: str, value: Any) -> None`
  - `count(op: str) -> int`
  - `hang(op: str) -> None`
  - `fail(op: str, delivery: str) -> None`
  - `requests() -> list[dict[str, Any]]`
  - `event(value: dict[str, Any]) -> None`
- `PythonTransport(endpoint: Any)` — Bridges a custom Python test endpoint object into the native Rust `Client`.
- `FakeClock(*, boot_id: str, now_ns: int = 0)` — Deterministic monotonic clock for fake backends (`monotonic_ns() -> int`, `advance_ns(delta: int) -> None`).

### 3.8 Multi-Board Discovery (`arp_sdk.discovery`)

Exports in `arp_sdk.discovery` (and submodules `announcer`, `browser`, `descriptors`, `keys`):

- **Descriptors (`arp_sdk.discovery.descriptors`):**
  - `PresenceDescriptor` — Per-host/robot presence announcement descriptor.
  - `ProviderDescriptor` — Per-capability provider endpoint descriptor.
  - `new_boot_id() -> str` — Generate unique boot identifier.
- **Key Builders (`arp_sdk.discovery.keys`):**
  - `presence_key(robot_id: str) -> str`
  - `host_presence_key(robot_id: str, host_id: str) -> str`
  - `capability_key(robot_id: str, capability_id: str, provider_id: str) -> str`
  - `robot_presence_pattern() -> str`
  - `robot_id_from_presence_key(key: str) -> str | None`
- **Announcer & Browser (`arp_sdk.discovery.announcer`, `arp_sdk.discovery.browser`):**
  - `scout_config(*, multicast: bool = True, connect: list | None = None)`
  - `Announcer` — Publishes robot/provider presence keys over Zenoh.
  - `DiscoveryBrowser` — Discovers online robots; raises `DuplicateRobotsError` or `NoRobotsFoundError`.

### 3.9 Legacy Fleet & Transport Exports (`arp_sdk.fleet`, `arp_sdk.transport`)

Retained for backwards compatibility with pre-`0.2` fleet apps (new execution clients should use `arp_sdk.Client` + `arp_sdk.transports`):
- `arp_sdk.fleet`: `FleetClient`, `RobotProxy`, `Capabilities`, `InMemoryTransport`, `WsTransport`, `ZenohTransport`, plus legacy errors (`FleetError`, `FleetTimeoutError`, `RobotNotFoundError`, `RobotResponseError`, `VerbNotAdvertisedError`).
- `arp_sdk.transport`: `Transport` (Protocol with `connect()`, `close()`, `send(envelope, *, timeout_s)`, `subscribe(...)`), `TransportError`, `TransportTimeout`.

### 3.10 Compatibility Shim (`open_robot_sdk`)

Importing `open_robot_sdk` (or any nested submodule such as `open_robot_sdk.errors`, `open_robot_sdk.transports`, `open_robot_sdk.testing`, `open_robot_sdk._native`) aliases directly to `arp_sdk` with **strict object identity**:

```python
import arp_sdk
import open_robot_sdk

assert open_robot_sdk.Client is arp_sdk.Client
assert open_robot_sdk.errors.SdkError is arp_sdk.errors.SdkError
```

---

## 4. Rust SDK Reference (`robot-client` & `robot-model`)

### 4.1 `robot_client::Client` & `ClientOptions`

Defined in `packages/arp-sdk/rust/crates/robot-client/src/{lib,session,task,watch}.rs`.

#### `ClientOptions`

```rust
#[derive(Clone, Debug)]
pub struct ClientOptions {
    pub request_timeout: Duration, // default: 5s
    pub poll_interval: Duration,   // default: 20ms
    pub event_capacity: usize,     // default: 64
}
```

#### Constructors & Runtime Lifecycle Helpers

```rust
impl Client {
    pub fn new(transport: Arc<dyn Transport>, options: ClientOptions) -> Result<Self, SdkError>;
    pub fn with_handle(transport: Arc<dyn Transport>, io: tokio::runtime::Handle, options: ClientOptions) -> Result<Self, SdkError>;
    pub fn observation_handle(&self) -> Self;
    pub fn creator_pid(&self) -> u32;
    pub fn runtime_handle(&self) -> tokio::runtime::Handle;
    pub fn check_process(&self) -> Result<(), SdkError>;
    pub fn ensure_usable(&self) -> Result<(), SdkError>;
    pub fn poison(&self);
}
```

#### Execution API Methods (20 / 20 Parity with Python)

```rust
impl Client {
    // Discovery & state
    pub async fn discover(&self) -> Result<Vec<DeviceDefinition>, SdkError>;
    pub async fn describe(&self, robot_id: RobotId) -> Result<DeviceDefinition, SdkError>;
    pub async fn read_state(&self, robot_id: RobotId) -> Result<RobotState, SdkError>;
    pub async fn subscribe_state(&self, robot_id: RobotId, cursor: Option<Cursor>) -> Result<EventStream, SdkError>;

    // Session & lease control
    pub async fn open_session(&self, robot_id: RobotId, resource: Resource) -> Result<Session, SdkError>;
    pub async fn claim(&self, session: &Session) -> Result<Session, SdkError>;
    pub async fn heartbeat(&self, session: &Session, sequence: U64) -> Result<SessionSnapshot, SdkError>;
    pub async fn get_session(&self, robot_id: RobotId, session_id: SessionId) -> Result<SessionSnapshot, SdkError>;
    pub async fn release_session(&self, session: &Session) -> Result<SessionSnapshot, SdkError>;
    pub async fn close(&self, timeout: Duration) -> CloseResult;

    // Task dispatch, monitoring & cancellation
    pub async fn submit_move_to(
        &self,
        session: &Session,
        request_id: RequestId,
        definition_version: String,
        motion: MoveTo,
    ) -> Result<Submission, SdkError>;
    pub async fn lookup_submission(&self, robot_id: RobotId, request_id: RequestId) -> Result<SubmissionLookup, SdkError>;
    pub async fn get_task(&self, handle: &TaskHandle) -> Result<TaskSnapshot, SdkError>;
    pub async fn request_cancel(&self, handle: &TaskHandle, cancel_request_id: CancelRequestId) -> Result<TaskSnapshot, SdkError>;
    pub async fn wait_task(&self, handle: TaskHandle, timeout: Duration) -> Result<TaskSnapshot, SdkError>;
    pub async fn watch_task(&self, handle: TaskHandle, cursor: Option<Cursor>) -> Result<EventStream, SdkError>;

    // Safety stop, stop confirmation & rearm
    pub async fn stop(&self, robot_id: RobotId, resource: Resource, stop_request_id: StopRequestId) -> Result<StopHandle, SdkError>;
    pub async fn get_stop(&self, handle: &StopHandle) -> Result<StopSnapshot, SdkError>;
    pub async fn wait_stopped(&self, target: StopTarget, timeout: Duration) -> Result<StopOutcome, SdkError>;
    pub async fn rearm(
        &self,
        robot_id: RobotId,
        resource: Resource,
        expected_epoch: ControlEpoch,
        reason: String,
    ) -> Result<ControlEpoch, SdkError>;
}
```

### 4.2 Transports (`robot_client::transport`, `robot_client::transports`)

- **`robot_client::transport`:**
  - `pub enum Delivery` — Transport failure delivery certainty (`DefinitelyNotSent`, `Unknown`, etc.).
  - `pub struct TransportFailure` — Carries `delivery: Delivery` and `detail: String`.
  - `pub type EventStream = tokio::sync::mpsc::Receiver<Result<WireEvent, TransportFailure>>;`
  - `pub trait Transport: Send + Sync + 'static` — Pluggable async request/subscribe/close trait implemented by all transports.
- **`robot_client::transports`** (gated on `feature = "ws"` or `feature = "zenoh"`):
  - `WsTransport::new(url: String, token: String) -> Result<Self, TransportFailure>` (`feature = "ws"`)
  - `ZenohTransport::new(endpoint: String, token: String) -> Result<Self, TransportFailure>` (`feature = "zenoh"`)

### 4.3 Testing Facilities (`robot_client::testing`, `feature = "testing"`)

- `pub enum Action` — Scripted response action (reply, hang, fail with `Delivery`).
- `pub struct ScriptedTransport`:
  - `pub fn push(&self, op: &str, action: Action)`
  - `pub fn reply(&self, op: &str, v: impl serde::Serialize)`
  - `pub fn count(&self, op: &str) -> usize`
  - `pub fn event(&self, e: WireEvent)`
  - `pub fn requests(&self) -> Vec<Request>`

### 4.4 `robot_model` (`robot-exec/1` Frozen Types & Codecs)

All `robot-exec/1` symbols are re-exported at the crate root of `robot_model` (`use robot_model::*;`).

#### Typed Identifiers (`ids.rs`)
- Validated ASCII identifiers (`1..=128` chars matching `^[A-Za-z0-9_.:-]+$`, constructor `::new(impl Into<String>) -> Result<Self, SdkError>`, accessor `.as_str()`):
  - `RobotId`, `TaskId`, `SessionId`, `StopRequestId`, `CancelRequestId`, `BackendGoalId`, `ServiceEpoch`, `BootId`, `BackendInstance`, `Resource`, `NamespaceId`, `CallId`
- Lossless 64-bit unsigned integer JSON wrapper:
  - `U64(pub u64)` — serialized as canonical decimal string (preserves full 64-bit precision above JS `2^53 - 1`).
  - `pub type ControlEpoch = U64;`
- Idempotency key:
  - `RequestId { pub namespace_id: NamespaceId, pub sequence: U64 }`

#### Device & State Models (`device.rs`)
- `Limits`, `SourceTime`, `ObservationRef`, `ObservationMode`, `OperationDefinition`, `DeviceDefinition`, `Availability`, `RobotState`

#### Session & Cursor Models (`session.rs`)
- `Session`, `SessionSnapshot`, `ReleaseOutcome`, `CloseResult`, `Cursor`

#### Task, Stop & Evidence Models (`task.rs`)
- Command & lifecycle: `MoveTo`, `TaskPhase` (with `TaskPhase::is_terminal(&self) -> bool`), `StopStatus`, `TaskHandle`, `StopHandle`, `StopTarget`, `Submission`, `SubmissionLookup`, `TaskSnapshot`, `StopSnapshot`
- Stop & arrival evidence: `StopEvidence`, `NotExecutedEvidence`, `Evidence`, `StopOutcome`, `NavigationGoal`, `FinalPose`, `ArrivalTolerance`, `NavigationResult`
- Backend / gateway receipts & intents: `DispatchRecord`, `LeaseRenewal`, `BackendReceipt`, `BackendSnapshot`, `FenceReceipt`, `DispatchIntent`, `Revoke`, `RearmReceipt`, `TaskFenceReceipt`, `SubmissionSemantics`
- Canonical hashing helper: `pub fn submission_bytes(value: &SubmissionSemantics) -> Result<Vec<u8>, SdkError>`

#### Error Types (`error.rs`)
- `SubmissionState` (`NotSubmitted`, `Unknown`, `Accepted`, `Rejected`)
- `RetryAdvice` (`Never`, `Query`, `RetrySameRequest`)
- `SdkError` (`code`, `category`, `retry_advice`, `submission`, `request_id`, `task_id`, `detail`; helpers `SdkError::invalid`, `SdkError::new`, `SdkError::unknown`)

#### Wire Envelopes, Validation & Codecs (`wire.rs`, `values.rs`, `lib.rs`)
- Constants & versions: `MAX_MESSAGE_BYTES` (`1 MiB`), `SchemaVersion`, `SchemaVersionV2`
- Envelopes: `Request`, `Operation`, `Reply`, `Response`, `WireEvent`
- Trait: `pub trait Validate { fn validate(&self) -> Result<(), SdkError>; }`
- Functions:
  - `validate_request(raw: &[u8]) -> Result<Request, SdkError>`
  - `encode_request(r: &Request) -> Result<Vec<u8>, SdkError>`
  - `validate_definition(raw: &[u8]) -> Result<DeviceDefinition, SdkError>`
  - `encode<T: Serialize>(value: &T) -> Result<Vec<u8>, SdkError>`
  - `semantic_bytes(motion: &MoveTo) -> Result<Vec<u8>, SdkError>`
  - `decode_strict<T: DeserializeOwned>(raw: &[u8]) -> Result<T, SdkError>`
  - `validate_value(kind: &str, value: serde_json::Value) -> Result<serde_json::Value, SdkError>`
  - `contract_schemas() -> serde_json::Value`

### 4.5 `robot_model::v2` (`robot-exec/2` Multi-Component Types & Codecs)

Multi-component models for mobile manipulators (`base` < `arm` < `gripper` lock order) under `robot_model::v2`:

- **Constants & Ordering Helpers:**
  - `RESOURCE_ORDER: [&str; 3]` (`["base", "arm", "gripper"]`)
  - `QUATERNION_NORM_TOLERANCE: f64` (`1e-3`)
  - `resource_rank(resource: &str) -> Option<usize>`
  - `stop_rank(status: &StopStatus) -> Option<u8>`
- **Component Capabilities & Limits:**
  - `ApiVersion`, `ComponentKind`, `MobileBaseLimits`, `JointLimit`, `Workspace`, `ArmLimits`, `GripperKind`, `UnitRange`, `GripperRange`, `GripperLimits`, `ComponentLimits`, `ComponentDefinition`, `OperationDefinitionV2` (with `v1_view()`), `DeviceDefinitionV2` (with `v1_view()`), `DiscoveryEntry`
- **Motion, Results & Snapshots:**
  - `Motion` (with `Motion::component_kind(&self) -> ComponentKind`), `PlanSummary`, `MeasuredJoints`, `GripperOutcome`, `MeasuredGripper`, `TaskResult`, `TaskEvidenceV2`, `TaskSnapshotV2`, `DispatchIntentV2`, `DispatchRecordV2`, `LeaseRenewalV2`
  - `VlaTier` selects edge or cloud inference for `Motion::VlaPolicy`. Its wire values are `edge` and `cloud`.
  - `MeasuredVlaStop` records the final arm joint positions, source ID, sequence and sample time. `TaskResult::VlaPolicy` includes this sample in `measured` only when the motion executed.
- **Multi-Resource Sessions & Stops:**
  - `ResourceClaim`, `SessionV2`, `SessionSnapshotV2`, `StopScope` (constructors `StopScope::robot()`, `StopScope::resource_only(resource)`; predicate `StopScope::is_robot(&self) -> bool`), `AdapterStopState`, `AdapterStop`, `ArmStopEvidence`, `GripperState`, `GripperStopEvidence`, `StopEvidenceV2`, `ResourceStop`, `ResourceStops` (with `ResourceStops::entries(&self)`), `StopSnapshotV2`
- **Robot & Arm State:**
  - `JointState`, `ToolPose`, `GripperReading`, `ArmState`, `RobotStateV2` (with `v1_view()`), `ResourceControl`, `ArmRobotStateV2`
- **Wire Envelopes & Validation Helpers:**
  - `RequestV2`, `OperationV2`, `ReplyV2`, `WireEventV2`
  - `validate_request_v2(raw: &[u8]) -> Result<RequestV2, SdkError>`
  - `encode_request_v2(request: &RequestV2) -> Result<Vec<u8>, SdkError>`
  - `validate_definition_v2(raw: &[u8]) -> Result<DeviceDefinitionV2, SdkError>`
  - `contract_schemas_v2() -> serde_json::Value`

---

## 5. Error Model, Retry Semantics & Safety Invariants

### Standard Error Codes & Retry Handling

| `code` | `category` | `retry_advice` | `submission` | Meaning & Caller Action |
| --- | --- | --- | --- | --- |
| `INVALID_ARGUMENT` | `validation` | `never` | `not_submitted` | Client- or gateway-rejected invalid IDs, NaN/Inf, out-of-range limits, or unknown JSON fields |
| `NO_CONTROL` | `authority` | `never` | `rejected` | Caller does not hold an active claimed session / stale `control_epoch` |
| `PERMISSION_DENIED` | `auth` | `never` | `rejected` | Invalid/missing bearer token or unauthorized scope |
| `NOT_FOUND` | `resource` | `never` | `rejected` | Unknown `robot_id`, `session_id`, `task_id`, or `stop_request_id` |
| `SUBMISSION_UNKNOWN` | `transport` | `query` | `unknown` | Transport dropped mid-dispatch; **must** reconcile via `lookup_submission()` before retrying |
| `TRANSPORT_TIMEOUT` | `transport` | `query` / `never` | `unknown` / `not_submitted` | Request or subscription exceeded `request_timeout` |
| `TRANSPORT_ERROR` | `transport` | `never` | `not_submitted` / `unknown` | Underlying WS or Zenoh connection failure |
| `WAIT_TIMEOUT` | `timeout` | `query` | `accepted` | Local `wait_task()` / `wait_stopped()` deadline elapsed; remote task continues running |
| `FORKED_CLIENT` | `lifecycle` | `never` | `not_submitted` | Client or handle inherited across `os.fork()`; recreate client after spawn/exec |
| `INTERNAL_ERROR` | `runtime` | `never` | `unknown` | Client poisoned or runtime panic; reconcile unknown submissions |

### Core Safety Invariants (Identical in Python & Rust)

1. **Non-authoritative client:** Only `robot-gateway` owns session leases, `control_epoch` fencing, task phase transitions, and physical stop evidence.
2. **Terminal task ≠ confirmed physical stop:** A cancelled or failed `TaskPhase` does not imply zero velocity. Always call `wait_stopped()` and inspect `StopEvidence` (`StopStatus::Confirmed`) before assuming the robot is physically at rest.
3. **`wait_task` never cancels remotely:** A local `WaitTimeout` leaves the remote task running; call `request_cancel()` or `stop()` explicitly if cancellation is desired.
4. **Automatic stream gap recovery:** Both `watch_task()` and `subscribe_state()` detect sequence gaps or `service_epoch` changes, emit a `WireEvent::Gap`, fetch an authoritative snapshot (`get_task` / `read_state`), reject regressed snapshots, and resume monotonically.
5. **Process isolation:** Clients and handles record creator PID and refuse execution after `fork()`.

---

## 6. Runnable Examples & Cross-Language Parity Verification

### Python Quickstart (WebSocket)

```python
from arp_sdk import Client
from arp_sdk.transports import WsTransport

transport = WsTransport("ws://127.0.0.1:9000/execution/v1", "dev-token")
client = Client(transport=transport, request_timeout_s=5.0)
try:
    robots = client.discover()
    robot_id = robots[0]["robot_id"]
    state = client.read_state(robot_id)

    session = client.claim(client.open_session(robot_id, "base"))
    sub = client.submit_move_to(
        session,
        {"namespace_id": session.namespace_id, "sequence": "1"},
        robots[0]["definition_version"],
        {
            "frame": "map",
            "x": 1.0,
            "y": 0.5,
            "yaw": 0.0,
            "mode": "static_target",
            "observation": None,
            "limits": {"linear_speed_m_s": 0.2, "angular_speed_rad_s": 0.3},
            "budget_ns": "5000000000",
            "valid_until": None,
        },
    )
    handle = sub["handle"]
    client.request_cancel(handle, "cancel-1")
    stop_outcome = client.wait_stopped(handle, timeout_s=2.0)
    client.release_session(session)
finally:
    client.close(timeout_s=1.0)
```

### Rust Quickstart (Tokio + WebSocket)

See complete runnable examples in [`packages/arp-sdk/rust/crates/robot-client/examples/ws_quickstart.rs`](../packages/arp-sdk/rust/crates/robot-client/examples/ws_quickstart.rs) and [`navigation_fake.rs`](../packages/arp-sdk/rust/crates/robot-client/examples/navigation_fake.rs):

```bash
# Offline deterministic Rust example (zero network)
cargo run --manifest-path packages/arp-sdk/rust/Cargo.toml \
  -p robot-client --features testing --example navigation_fake

# Live WebSocket Rust example
SDK_ENDPOINT=ws://127.0.0.1:9000/execution/v1 SDK_TOKEN=dev-token \
  cargo run --manifest-path packages/arp-sdk/rust/Cargo.toml \
    -p robot-client --features ws --example ws_quickstart
```

### Automated Verification Commands

```bash
# 1. Verify 100% Python + Rust public API documentation coverage & zero dead links
python3 tools/sdk/verify_api_docs.py

# 2. Verify Python vs Rust cross-language execution parity (WS & Zenoh)
python3 tools/sdk/cross_lang_parity.py --transport ws --output out/parity-ws
python3 tools/sdk/cross_lang_parity.py --transport zenoh --output out/parity-zenoh

# 3. Verify clean-room secret & hygiene scan
python3 tools/secret-scan.py .
```
