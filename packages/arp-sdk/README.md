# ARP SDK

The `Client` execution API uses the shared Rust model and task client through
an `abi3-py310` native extension. Python 3.10 or newer is required. This is an
unreleased development version; the local execution contract is `robot-exec/1`,
not an AIEP compatibility claim.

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

`open_robot_sdk.testing.ScriptedTransport` is an explicitly selected test
transport. Its simulated feedback is not hardware evidence. Legacy fleet and
Python conformance modules remain present during consumer migration.
