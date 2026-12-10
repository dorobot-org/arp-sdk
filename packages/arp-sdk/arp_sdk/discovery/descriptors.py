"""Presence and provider descriptors (v1.3 §15.4).

The presence descriptor is *this document's* artifact, not SPEC-VENDOR-NODE-V2's
capability advert. That distinction is load-bearing: V2 places ``boot_id`` in an
optional block, so a Core-conformant vendor node may omit it, and stale-instance
eviction must therefore key on presence and never on the vendor advert. See the
reconciliation design, conflict 5.
"""

from __future__ import annotations

import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

SPEC_VERSION = "1.0.0"


def _now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def new_boot_id() -> str:
    """A value that changes on every process start.

    Not a hostname or a pid: a pid is reused, and a hostname does not change
    when the process restarts, which is exactly the event this identifies.
    """
    return str(uuid.uuid4())


@dataclass
class PresenceDescriptor:
    robot_id: str
    host_id: str
    boot_id: str = field(default_factory=new_boot_id)
    runtime_id: str = "open-robot-app"
    status: str = "ready"
    spec_version: str = SPEC_VERSION
    ts: str = field(default_factory=_now_iso)

    def to_wire(self) -> dict[str, Any]:
        from arp_sdk.discovery.keys import PREFIX
        return {
            "spec_version": self.spec_version,
            "robot_id": self.robot_id,
            "runtime_id": self.runtime_id,
            "host_id": self.host_id,
            "boot_id": self.boot_id,
            "status": self.status,
            "capabilities_key": f"{PREFIX}/{self.robot_id}/capabilities/**",
            "ts": self.ts,
        }

    @classmethod
    def from_wire(cls, data: dict) -> "PresenceDescriptor":
        missing = [k for k in ("robot_id", "host_id", "boot_id") if not data.get(k)]
        if missing:
            raise ValueError(f"presence descriptor missing {missing}")
        return cls(
            robot_id=data["robot_id"],
            host_id=data["host_id"],
            boot_id=data["boot_id"],
            runtime_id=data.get("runtime_id", "open-robot-app"),
            status=data.get("status", "ready"),
            spec_version=data.get("spec_version", SPEC_VERSION),
            ts=data.get("ts", _now_iso()),
        )


@dataclass
class ProviderDescriptor:
    """A provider's capabilities, with the epoch that makes restarts visible."""

    robot_id: str
    host_id: str
    provider_id: str
    instance_id: str
    epoch: int = 0
    capabilities: list = field(default_factory=list)
    health: dict = field(default_factory=lambda: {"status": "ready"})
    lease: dict = field(default_factory=lambda: {"expires_after_ms": 5000})

    def to_wire(self) -> dict[str, Any]:
        return {
            "robot_id": self.robot_id,
            "host_id": self.host_id,
            "provider_id": self.provider_id,
            "instance_id": self.instance_id,
            "epoch": self.epoch,
            "capabilities": list(self.capabilities),
            "health": dict(self.health),
            "lease": dict(self.lease),
        }

    @classmethod
    def from_wire(cls, data: dict) -> "ProviderDescriptor":
        return cls(
            robot_id=data["robot_id"],
            host_id=data.get("host_id", ""),
            provider_id=data["provider_id"],
            instance_id=data.get("instance_id", ""),
            epoch=int(data.get("epoch", 0)),
            capabilities=list(data.get("capabilities", [])),
            health=dict(data.get("health", {"status": "ready"})),
            lease=dict(data.get("lease", {"expires_after_ms": 5000})),
        )
