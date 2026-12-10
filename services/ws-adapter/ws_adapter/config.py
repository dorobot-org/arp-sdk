# ws_adapter/config.py
"""WS adapter configuration -- HTTP surface + gateway policy passthrough."""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Dict, List

from robot_gateway import Grant


@dataclass
class WsAdapterConfig:
    tokens: Dict[str, str] = field(default_factory=dict)
    grants: List[Grant] = field(default_factory=list)
    rate_per_s: float = 5.0
    burst: int = 10
    host: str = "0.0.0.0"
    port: int = 8001
    path: str = "/ws"
    driving_idle_timeout_s: float = 5.0
    zenoh_endpoint: str = "tcp/127.0.0.1:7448"
    key_prefix: str = "robot"
