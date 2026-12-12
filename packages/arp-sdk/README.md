# ARP SDK

> **Experimental pre-release (0.2.0a2).** This is not the ARP specification; its
> contracts and APIs may change without notice. See the
> [repository README](../../README.md).

The `Client` execution API uses the shared Rust model and task client through
an `abi3-py310` native extension. Python 3.10 or newer is required. Prebuilt
`manylinux_2_34` wheels (x86_64, aarch64) are attached to the GitHub
pre-releases; building from source needs Rust and maturin.

Contract versions: `Client` speaks the frozen `robot-exec/1` (`/execution/v1`).
The native module validates both `robot-exec/1` and `robot-exec/2`
(`validate_request` / `validate_request_v2`, `contract_schemas` /
`contract_schemas_v2`); `robot-exec/2` is served by `robot-gateway`, `ws-adapter`
(`/execution/v2`) and `mcp-adapter` (`robot_v2_*` tools). See
[MIGRATION-0.2.md](MIGRATION-0.2.md) for the 0.2 changes.

For development, install Rust (see `rust/rust-toolchain.toml`) and maturin, create
an isolated Python environment, then run `maturin develop` from this directory.
Use `--features test-hooks` only when running the binding fault-injection tests;
production wheels do not expose panic injection.

`Client` has synchronous methods and an `asyncio` facade over the same native
client. `wait_task` times out locally; `request_cancel` requests remote
cancellation. A terminal task is separate from confirmed physical stop.
Explicit `close` releases owned sessions within a time bound; inspect its result
and query stop evidence separately. Create clients after spawn/exec: clients and
handles inherited through `fork()` are rejected.

See [`docs/sdk-api-reference.md`](../../docs/sdk-api-reference.md) for the complete Python & Rust public API reference manual, and [`rust/README.md`](rust/README.md) for the Rust crate quickstart.

`open_robot_sdk.testing.ScriptedTransport` is an explicitly selected test
transport. Its simulated feedback is not hardware evidence. Legacy fleet and
Python conformance modules remain present during consumer migration.

For native Rust usage (`robot-client` + `robot-model`, 20/20 API parity with
Python) and the shared cross-language parity verification suite, see
[rust/README.md](rust/README.md).
