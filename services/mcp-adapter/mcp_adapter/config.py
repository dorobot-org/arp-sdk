"""Adapter configuration -- HTTP surface + gateway policy passthrough."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List

from robot_gateway import Grant


@dataclass
class AdapterConfig:
    tokens: Dict[str, str] = field(default_factory=dict)     # bearer token -> subject
    grants: List[Grant] = field(default_factory=list)
    rate_per_s: float = 5.0
    burst: int = 10
    host: str = "0.0.0.0"
    port: int = 8000
    mount_path: str = "/mcp"
    # Dead-man: safe-stop a DRIVING session if the client goes silent this
    # long. A coarse client-liveness signal, decoupled from the robot's own
    # (finer) heartbeat deadman; the production HTTP transport does not detect
    # ungraceful disconnects, so this is what makes "disconnect -> safe-stop"
    # real for crash / partition / half-open TCP.
    driving_idle_timeout_s: float = 5.0
    # zenoh wiring (only used by main())
    zenoh_endpoint: str = "tcp/127.0.0.1:7448"
    key_prefix: str = "robot"
