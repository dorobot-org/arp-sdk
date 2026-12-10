"""Native execution SDK: Client and handles; explicit transports in .transports.

FleetClient and its old transport exports are retained for historical tooling.
See MIGRATION-0.2.md before using them with an execution gateway.
"""

from __future__ import annotations

from arp_sdk.transport import Transport, TransportError, TransportTimeout
from arp_sdk.fleet import (
    Capabilities,
    FleetClient,
    InMemoryTransport,
    RobotProxy,
    WsTransport,
    ZenohTransport,
)

__all__ = [
    "FleetClient",
    "RobotProxy",
    "Capabilities",
    "Transport",
    "TransportError",
    "TransportTimeout",
    "InMemoryTransport",
    "WsTransport",
    "ZenohTransport",
]

from .client import Client, AsyncClient
from .handles import Session, TaskHandle, StopHandle
__all__ += ["Client", "AsyncClient", "Session", "TaskHandle", "StopHandle"]
