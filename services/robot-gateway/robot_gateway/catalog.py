"""Per-robot capabilities + safety-field lookups over a FleetHandle."""

from __future__ import annotations

from typing import Optional

from open_robot_sdk.fleet import Capabilities

from robot_gateway._robot import FleetHandle, RobotHandle


class Catalog:
    def __init__(self, fleet: FleetHandle) -> None:
        self._fleet = fleet

    def robot(self, robot_id: str) -> RobotHandle:
        """Return the RobotHandle; raises RobotNotFoundError if absent."""
        return self._fleet[robot_id]

    def robots(self) -> list:
        """Robot IDs known to the fleet."""
        return self._fleet.robots()

    def capabilities(self, robot_id: str) -> Capabilities:
        return self._fleet[robot_id].capabilities

    def has_verb(self, robot_id: str, verb: str) -> bool:
        return self.capabilities(robot_id).has_verb(verb)

    def heartbeat_timeout_ms(self, robot_id: str) -> Optional[int]:
        val = self.capabilities(robot_id).safety.get("heartbeat_timeout_ms")
        return int(val) if val is not None else None

    def estop_verb(self, robot_id: str) -> str:
        """The vendor-agnostic safe-stop verb (spec §8.1.3)."""
        return "robot.estop"
