"""App-side fleet SDK -- discover robots, dispatch typed commands.

Apps connect via :class:`FleetClient` (zenoh peer mode), index into
per-robot :class:`RobotProxy` instances, and call typed methods like
:meth:`RobotProxy.heartbeat` or :meth:`RobotProxy.invoke`. Verb
dispatch is validated against the capabilities advert (spec §10) so
typos surface client-side, not after a wire round-trip.

This package is the consumer counterpart to the vendor reference nodes
under ``references/<vendor>-dora-node/``. Apps NEVER need to construct
spec §7 envelopes by hand -- see :meth:`RobotProxy.invoke` and
:meth:`FleetClient.wait_for_robots`.
"""

from arp_sdk.transport import Transport, TransportError, TransportTimeout
from arp_sdk.fleet._client import FleetClient
from arp_sdk.fleet._proxy import RobotProxy
from arp_sdk.fleet._types import Capabilities
from arp_sdk.fleet._inmemory_transport import InMemoryTransport
from arp_sdk.fleet._zenoh_transport import ZenohTransport
from arp_sdk.fleet._ws_transport import WsTransport
from arp_sdk.errors import (
    FleetError,
    FleetTimeoutError,
    RobotNotFoundError,
    RobotResponseError,
    VerbNotAdvertisedError,
)

__all__ = [
    "FleetClient",
    "RobotProxy",
    "Capabilities",
    "Transport",
    "TransportError",
    "TransportTimeout",
    "ZenohTransport",
    "WsTransport",
    "InMemoryTransport",
    "FleetError",
    "FleetTimeoutError",
    "RobotNotFoundError",
    "RobotResponseError",
    "VerbNotAdvertisedError",
]

# Quick-start (documented in the package docstring, but worth keeping
# discoverable here too)::
#
#     from arp_sdk.fleet import FleetClient
#     with FleetClient(zenoh_endpoint="tcp/127.0.0.1:7447") as fleet:
#         fleet.wait_for_robots(["demo-navi-001"])
#         print(fleet["demo-navi-001"].heartbeat()["deadline_ms"])
