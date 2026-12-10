# Contributing to ARP SDK

Thank you for your interest in contributing to ARP SDK!

## Development Setup

1. Install Python 3.11+ (Python 3.10+ is supported for `arp-sdk` runtime wheels) and Rust matching `packages/arp-sdk/rust/rust-toolchain.toml`.
2. Create an isolated virtual environment and install the native binding and services in editable mode:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install --upgrade pip "maturin==1.15.0" pytest pytest-asyncio anyio httpx pyyaml jsonschema "mcp>=1.30,<2" starlette uvicorn
maturin develop --manifest-path packages/arp-sdk/rust/crates/robot-sdk-py/Cargo.toml
pip install --no-deps -e services/robot-gateway -e services/mcp-adapter -e services/ws-adapter
```

## Running Tests Before Opening a PR

```bash
# Rust workspace tests
cargo test --manifest-path packages/arp-sdk/rust/Cargo.toml --locked

# Python SDK + conformance tests
pytest packages/arp-sdk/tests/conformance -m "not slow"
pytest packages/arp-sdk/tests/fleet

# Gateway & adapter suites
pytest services/robot-gateway/tests
pytest services/mcp-adapter/tests
pytest services/ws-adapter/tests

# Secret & public-IP hygiene check
python3 tools/secret-scan.py .
```

## Contract Changes

Shared contracts (`nav-exec/2`, `arm-exec/2`, `robot-exec/2`) are pinned by SHA-256 and verified in `services/robot-gateway/tests/execution/test_contract_sync.py`. See `packages/arp-sdk/contracts/SYNC.md` before updating any copied schema or test vector.

## License

By contributing, you agree that your contributions will be licensed under the [Apache License, Version 2.0](LICENSE).
