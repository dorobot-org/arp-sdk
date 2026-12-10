"""Multi-board discovery — open-robot-stack v1.3 §15.

One logical robot may span several compute boards. Applications address a
stable ``robot_id``; which board answers, and at which address, is a deployment
detail this package resolves.

SPEC-VENDOR-NODE-V2 has no discovery story: §7 assumes an operator-assigned
catalog and §8 assumes known transports. Everything here is therefore v1.3's
own, and is offered upstream as change-register item F3.
"""

from arp_sdk.discovery.descriptors import PresenceDescriptor, ProviderDescriptor
from arp_sdk.discovery.keys import (
    capability_key,
    host_presence_key,
    presence_key,
    robot_presence_pattern,
)

__all__ = [
    "PresenceDescriptor",
    "ProviderDescriptor",
    "capability_key",
    "host_presence_key",
    "presence_key",
    "robot_presence_pattern",
]
