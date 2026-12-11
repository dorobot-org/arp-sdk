"""Declarative, pure authorization policy. No I/O, no clock."""

from __future__ import annotations

from dataclasses import dataclass, field
from fnmatch import fnmatch
from typing import Tuple

MOTION_VERB_GLOBS: Tuple[str, ...] = (
    "vendor.*.motion.*",
    "vendor.*.locomotion.*",
)


def is_motion_verb(verb: str) -> bool:
    return any(fnmatch(verb, g) for g in MOTION_VERB_GLOBS)


@dataclass(frozen=True)
class Grant:
    principal: str                       # exact subject or "*"
    robot_glob: str                      # fnmatch against robot_id
    verb_allow: Tuple[str, ...] = ()     # fnmatch globs
    verb_deny: Tuple[str, ...] = ()
    max_sessions: int = 1
    rate_per_s: float = 5.0
    tenant: str | None = None  # exact execution tenant; None is the tenantless scope


@dataclass(frozen=True)
class PolicyDecision:
    allowed: bool
    reason: str


class Policy:
    def __init__(self, grants: list) -> None:
        self._grants = list(grants)

    def matching_grants(self, principal: str, robot_id: str) -> list:
        return [
            g for g in self._grants
            if (g.principal == principal or g.principal == "*")
            and fnmatch(robot_id, g.robot_glob)
        ]

    def decide(self, principal: str, robot_id: str, verb: str) -> PolicyDecision:
        grants = self.matching_grants(principal, robot_id)
        if not grants:
            return PolicyDecision(False, f"no grant for {principal!r} on {robot_id!r}")
        for g in grants:
            if any(fnmatch(verb, d) for d in g.verb_deny):
                return PolicyDecision(False, f"verb {verb!r} explicitly denied")
        for g in grants:
            if any(fnmatch(verb, a) for a in g.verb_allow):
                return PolicyDecision(True, "explicit allow")
        if is_motion_verb(verb):
            return PolicyDecision(False, f"motion verb {verb!r} requires explicit grant")
        return PolicyDecision(True, "non-motion default allow (grant present)")

    def decide_execution(self, principal: str, robot_id: str, operation: str, *, tenant: str | None = None) -> PolicyDecision:
        """New execution operations never inherit legacy non-motion default allow."""
        verb = "execution." + operation
        grants = [g for g in self.matching_grants(principal, robot_id) if g.tenant == tenant]
        for grant in grants:
            if any(fnmatch(verb, pattern) for pattern in grant.verb_deny):
                return PolicyDecision(False, "execution operation explicitly denied")
        if any(fnmatch(verb, pattern) for grant in grants for pattern in grant.verb_allow):
            return PolicyDecision(True, "explicit execution grant")
        return PolicyDecision(False, "execution operation requires an explicit grant")

    def decide_vendor(self, principal: str, robot_id: str, verb: str, *, tenant: str | None = None) -> PolicyDecision:
        """Fail-closed vendor-spec/1 verb authorization (no non-motion default allow)."""
        grants = [g for g in self.matching_grants(principal, robot_id) if g.tenant == tenant]
        for grant in grants:
            if any(fnmatch(verb, pattern) for pattern in grant.verb_deny):
                return PolicyDecision(False, "vendor verb explicitly denied")
        if any(fnmatch(verb, pattern) for grant in grants for pattern in grant.verb_allow):
            return PolicyDecision(True, "explicit vendor grant")
        return PolicyDecision(False, "vendor verb requires an explicit grant")
