# ARP SDK

> [!WARNING]
> **Experimental pre-release — not the ARP specification.**
> This repository is an early prototype implementation of the Agentic Robot Protocol (ARP), shared for evaluation. Its wire contracts, schemas and APIs (`robot-exec/2`, `nav-exec/2`, `arm-exec/2`, `contracts/`) are working drafts and **may change at any time, without notice or compatibility guarantees**. They are not a published ARP specification: please do not build independent implementations or products against them yet. The ARP specification will be released separately for public comment.
>
> ARP is not a functional-safety standard. This software does not replace risk assessment, safety-rated hardware (including a hardware emergency stop), or certification under standards such as ISO 10218 or ISO 13849, and it is not recommended for production use.

> [!WARNING]
> **实验性预发布版本，不是 ARP 规范。**
> 本仓库是智能体机器人协议（ARP）的早期原型实现，仅供评估。其中的线级契约、schema 与 API（`robot-exec/2`、`nav-exec/2`、`arm-exec/2`、`contracts/`）均为工作草案，**可能随时变更，不另行通知，也不保证兼容**。它们不是已发布的 ARP 规范，请暂勿据此进行独立实现或产品开发。ARP 规范将另行发布并公开征求意见。
>
> ARP 不是功能安全标准。本软件不能替代风险评估、安全等级硬件（包括硬件急停），也不能替代 ISO 10218、ISO 13849 等标准下的认证，不建议用于生产环境。

**Agentic Robot Protocol (ARP) SDK** — a safety-first execution SDK, control-plane gateway, and Model Context Protocol (MCP) adapter for mobile bases and robotic arms.

Built with a shared Rust execution model (`robot-model`, `robot-client`) exposed to Python via an `abi3-py310` native extension (`arp-sdk`), paired with fail-closed control-plane services (`robot-gateway`, `mcp-adapter`, `ws-adapter`).

## Supported Robot Demos

### Simulation &amp; Studio

<table>
  <tr>
    <td align="center">
      <img src="docs/assets/tracer-b601-sim-pick-place.gif" alt="Isaac Sim RTX — Tracer Mini + ReBot B601-RS Pick &amp; Place" width="774" />
      <br />
      <b>Tracer Mini + ReBot B601-RS (Isaac Sim RTX)</b><br />
      <sub>Autonomous approach, pick &amp; place with Mast D415 and Wrist D405 RGB feeds</sub>
    </td>
  </tr>
  <tr>
    <td align="center">
      <img src="docs/assets/adora-nano-studio.gif" alt="Adora Nano in DoRobot Studio — Simulation &amp; Run Evidence" width="774" />
      <br />
      <b>Adora Nano (DoRobot Studio)</b><br />
      <sub>URDF setup, task binding, live simulation &amp; verified run evidence</sub>
    </td>
  </tr>
</table>

### Humanoid Robots

<table>
  <tr>
    <td align="center">
      <img src="docs/assets/agibot-x2-wave.gif" alt="AgiBot X2 Humanoid Robot" width="240" />
      <br />
      <b>AgiBot X2</b><br />
      <sub>Full-body humanoid interaction</sub>
    </td>
    <td align="center">
      <img src="docs/assets/agibot-a2-head.gif" alt="AgiBot A2 Humanoid Robot" width="240" />
      <br />
      <b>AgiBot A2</b><br />
      <sub>Full-body humanoid interaction</sub>
    </td>
    <td align="center">
      <img src="docs/assets/g1-retail-pick.gif" alt="Unitree G1 Retail Shelf Pick" width="240" />
      <br />
      <b>Unitree G1</b><br />
      <sub>Retail shelf pick &amp; handover</sub>
    </td>
  </tr>
</table>

### Manipulation

<table>
  <tr>
    <td align="center">
      <img src="docs/assets/so101-pick-place.gif" alt="SO-101 Pick and Place Skill" width="240" />
      <br />
      <b>SO-101</b><br />
      <sub>Learned pick-and-place skill</sub>
    </td>
    <td align="center">
      <img src="docs/assets/rebot-b601-pick-place.gif" alt="ReBot B601-RS Pick and Place" width="240" />
      <br />
      <b>ReBot B601-RS</b><br />
      <sub>Precision block pick &amp; place</sub>
    </td>
    <td align="center">
      <img src="docs/assets/adora-max-shelf.gif" alt="Adora Max Retail Shelf Manipulation" width="240" />
      <br />
      <b>Adora Max</b><br />
      <sub>Dual-arm shelf manipulation</sub>
    </td>
  </tr>
</table>

### Mobile Navigation &amp; Locomotion

<table>
  <tr>
    <td align="center">
      <img src="docs/assets/hunter-se-nav.gif" alt="AgileX Hunter SE Autonomous Navigation" width="240" />
      <br />
      <b>AgileX Hunter SE</b><br />
      <sub>Ackermann track navigation</sub>
    </td>
    <td align="center">
      <img src="docs/assets/tracer-mini-nav.gif" alt="AgileX Tracer Mini Autonomous Navigation" width="240" />
      <br />
      <b>AgileX Tracer Mini</b><br />
      <sub>Autonomous lane navigation</sub>
    </td>
    <td align="center">
      <img src="docs/assets/go2-walk.gif" alt="Unitree Go2 Quadruped Locomotion" width="240" />
      <br />
      <b>Unitree Go2</b><br />
      <sub>Quadruped outdoor locomotion</sub>
    </td>
  </tr>
</table>

## Architecture

```
LLM / Agent Client (e.g. Octos, MCP clients)
        │  MCP (Streamable HTTP / stdio)  or  WebSocket
        ▼
  mcp-adapter  /  ws-adapter
        │  In-process ExecutionRpc (authz, sessions, leases, stop proofs)
        ▼
  robot-gateway  +  arp-sdk (Rust core, robot-exec/2 & robot-exec/1)
        │  nav-exec/2 (UDP)          │  arm-exec/2 (UDP / Zenoh)
        ▼                            ▼
  dora-rs/dora-nav             dora-rs/dora-moveit
  (mobile base navigation)     (manipulator planning & execution)
```

### Core Safety Principles

- **Fail-closed startup:** Stop domains start latched after recovery; neither the gateway nor `mcp-adapter` arms a robot automatically. Rearm requires an explicit, stop-proof request (`allow_rearm` is `false` by default).
- **Session leases & deadman fencing:** Every motion command is bound to an active session, control epoch, and lease. Loss of heartbeat, disconnect, or shutdown revokes claims and triggers physical stop confirmation.
- **Loopback-only MCP HTTP by default:** `mcp-adapter serve` refuses non-loopback hosts and requires `Authorization: Bearer <token>` loaded from environment variables (never stored in config files).
- **Software stop ≠ hardware e-stop:** No SDK or MCP tool can release a hardware emergency stop.

## Repository Layout

| Path | Description |
|---|---|
| `packages/arp-sdk/` | Rust workspace (`robot-model`, `robot-client`, `robot-sdk-py`) + Python `arp_sdk` binding (with `open_robot_sdk` compatibility shim) and wire contract vectors (`contracts/`). |
| `services/robot-gateway/` | Authenticated execution control plane (`ExecutionCoordinator`, `ExecutionRpc`, `NavProvider` for `nav-exec/2`, `ArmProvider` for `arm-exec/2`, SQLite task store). |
| `services/mcp-adapter/` | MCP server projecting `robot-exec/2` (`robot_v2_*`) tools over Streamable HTTP or stdio (`mcp-adapter serve --config host.json`). |
| `services/ws-adapter/` | WebSocket server adapter over `robot-gateway`. |
| `robots/` | Robot pack definitions (`tracer-mini`, `hunter-se`, `rebot-b601-rs`, `sdk-sim-base`, `simulated-mobile-robot`). |
| `examples/profiles/` | Starter `robot-exec/2` profile and host config templates (`rebot-b601-rs`, `tracer-mini`, `hunter-se`, `host.example.json`). |
| `tools/` | Wheel build/verification scripts (`tools/sdk/`), Dora Python 3.10 installer (`tools/install-dora.sh`), regression runner (`tools/regression.sh`), and secret scanner (`tools/secret-scan.py`). |
| `component-lock.yaml` | Pinned component revisions and published wheel SHA-256 digests. |

## Quick Start

### 1. Install Prebuilt `arp-sdk` Wheel (Linux `x86_64` / `aarch64`, Python 3.10+)

Download the audited `manylinux_2_34` wheel and `SHA256SUMS.txt` from [GitHub Releases](https://github.com/dorobot-org/arp-sdk/releases):

```bash
ARCH=$(uname -m)
WHEEL="arp_sdk-0.2.0a2-cp310-abi3-manylinux_2_34_${ARCH}.whl"

# Verify checksum
grep "${WHEEL}" SHA256SUMS.txt | sha256sum -c -

# Install offline (no Rust toolchain required)
pip install --no-index --only-binary=:all: "${WHEEL}"
```

### 2. Install Control-Plane Services (Python 3.11+)

```bash
pip install -e services/robot-gateway
pip install -e services/mcp-adapter
pip install -e services/ws-adapter
```

### 3. Configure and Run `mcp-adapter`

See [`examples/profiles/README.md`](examples/profiles/README.md) and [`services/mcp-adapter/README.md`](services/mcp-adapter/README.md) for full instructions on replacing capability pins, setting environment tokens (`ARP_MCP_TOKEN`, `ARP_NAV_TOKEN`, `ARP_ARM_TOKEN`), and serving a robot:

```bash
export ARP_MCP_TOKEN="replace-with-random-token"
export ARP_ARM_TOKEN="replace-with-arm-backend-token"
mcp-adapter serve --config host.json
```

## Building from Source

Requires Rust (see `packages/arp-sdk/rust/rust-toolchain.toml`) and `maturin`:

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install "maturin==1.15.0" pytest pyyaml
maturin develop --manifest-path packages/arp-sdk/rust/crates/robot-sdk-py/Cargo.toml
```

Run tests:

```bash
# Core SDK & conformance
pytest packages/arp-sdk/tests/conformance -m "not slow"
pytest packages/arp-sdk/tests/fleet

# Control-plane services
pytest services/robot-gateway/tests
pytest services/mcp-adapter/tests
pytest services/ws-adapter/tests

# Secret & hygiene scan
python3 tools/secret-scan.py .
```

## Documentation

- **Complete SDK API Reference (Python & Rust):** [`docs/sdk-api-reference.md`](docs/sdk-api-reference.md)
- **Python SDK Overview & Migration Guide:** [`packages/arp-sdk/README.md`](packages/arp-sdk/README.md) · [`MIGRATION-0.2.md`](packages/arp-sdk/MIGRATION-0.2.md)
- **Rust SDK Quickstart (`robot-client` & `robot-model`):** [`packages/arp-sdk/rust/README.md`](packages/arp-sdk/rust/README.md)
- **Wire Contracts (`robot-exec/1`, `robot-exec/2`, `capabilities`):** [`packages/arp-sdk/contracts/SYNC.md`](packages/arp-sdk/contracts/SYNC.md)

## Related Repositories

- **Navigation runtime (`nav-exec/2`):** [`dora-rs/dora-nav`](https://github.com/dora-rs/dora-nav)
- **Manipulation runtime (`arm-exec/2`):** [`dora-rs/dora-moveit`](https://github.com/dora-rs/dora-moveit)
- **Robot Dora node packages:**
  - [`dorobot-org/tracer-mini-dora-node`](https://github.com/dorobot-org/tracer-mini-dora-node)
  - [`dorobot-org/hunter-se-dora-node`](https://github.com/dorobot-org/hunter-se-dora-node)
  - [`dorobot-org/rebot-b601-dora-node`](https://github.com/dorobot-org/rebot-b601-dora-node)

## License

Licensed under the [Apache License, Version 2.0](LICENSE).
