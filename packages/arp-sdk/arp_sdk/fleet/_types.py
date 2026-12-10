"""Typed view over a §10 capabilities advert.

Apps treat capabilities adverts as machine-readable; this dataclass
exposes their structured fields and gives a single place to evolve as
the spec grows new optional fields.

Spec §10 mandates: ``spec_version``, ``robot_id``, ``vendor``, ``model``,
``node_version``, ``commands``, ``streams``. Optional: ``sdk_version``,
``dof``, ``safety``, ``modes``, plus vendor-defined fields under any
other key. We keep the full raw dict in ``.raw`` so apps with use-cases
beyond what the dataclass exposes can fall back to that.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Optional


@dataclass
class Capabilities:
    """Typed snapshot of a vendor node's §10 capabilities advert."""

    robot_id: str
    vendor: str
    model: str
    node_version: str
    commands: list                       # each: {"verb": "...", ...}
    streams: list                        # each: {"name": "...", "schema": "...", "rate_hz": ...}
    safety: dict = field(default_factory=dict)
    sdk_version: Optional[str] = None
    raw: dict = field(default_factory=dict)

    @classmethod
    def from_advert(cls, envelope: dict) -> "Capabilities":
        """Parse a §10 advert.

        Tolerant of optional fields; required fields raise ``ValueError``
        if missing.
        """
        for field_name in ("robot_id", "vendor", "model", "node_version"):
            if not envelope.get(field_name):
                raise ValueError(
                    f"capabilities advert missing required field {field_name!r}"
                )
        return cls(
            robot_id=str(envelope["robot_id"]),
            vendor=str(envelope["vendor"]),
            model=str(envelope["model"]),
            node_version=str(envelope["node_version"]),
            commands=list(envelope.get("commands") or []),
            streams=list(envelope.get("streams") or []),
            safety=dict(envelope.get("safety") or {}),
            sdk_version=envelope.get("sdk_version"),
            raw=dict(envelope),
        )

    def verb_names(self) -> set:
        """Return the set of advertised verb names.

        O(n) on each call; small enough that caching is not worth the
        invalidation complexity for the catalog-overwrite path.
        """
        return {c["verb"] for c in self.commands if isinstance(c, dict) and "verb" in c}

    def has_verb(self, verb: str) -> bool:
        """True iff ``verb`` is in :meth:`verb_names`."""
        return verb in self.verb_names()
