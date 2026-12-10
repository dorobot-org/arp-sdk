"""Authentication (token -> Principal) and per-call authorization."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Dict, Optional, Protocol

from robot_gateway.errors import AuthnError, AuthzDeniedError
from robot_gateway.policy import Policy
from robot_gateway.ratelimit import RateLimiter


@dataclass(frozen=True)
class Principal:
    subject: str
    tenant: Optional[str] = None


class TokenVerifier(Protocol):
    def verify(self, token: str) -> Principal: ...


class StaticTokenVerifier:
    """Dev/test verifier: a fixed token -> Principal map. Production
    swaps in an OIDC verifier implementing the same ``verify`` method."""

    def __init__(self, tokens: Dict[str, Principal]) -> None:
        self._tokens = dict(tokens)

    def verify(self, token: str) -> Principal:
        principal = self._tokens.get(token)
        if principal is None:
            raise AuthnError("invalid or unknown token")
        return principal


class Authorizer:
    def __init__(
        self,
        verifier: TokenVerifier,
        policy: Policy,
        *,
        rate_per_s: float = 5.0,
        burst: int = 10,
    ) -> None:
        self._verifier = verifier
        self._policy = policy
        self._rl = RateLimiter(rate_per_s=rate_per_s, burst=burst)

    def authenticate(self, token: str) -> Principal:
        return self._verifier.verify(token)

    def authorize(self, principal: Principal, robot_id: str, verb: str) -> None:
        decision = self._policy.decide(principal.subject, robot_id, verb)
        if not decision.allowed:
            raise AuthzDeniedError(decision.reason)
        if not self._rl.allow(f"{principal.subject}:{robot_id}"):
            raise AuthzDeniedError("rate limit exceeded")


@dataclass(frozen=True)
class ExecutionAuthContext:
    """Trusted verifier output; never construct this from RPC request fields."""
    principal: Principal

    @property
    def identity(self) -> str:
        import json
        # Different tenants must not share request/session ownership.
        return json.dumps([self.principal.tenant, self.principal.subject], separators=(",", ":"))
