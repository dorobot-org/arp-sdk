"""The transport contract the fleet SDK depends on instead of zenoh directly.

A transport is a high-level RPC + streaming channel: it delivers request
envelopes and returns response envelopes, and yields stream envelopes. It does
NOT interpret protocol semantics (ok/code, catalog) -- that stays in FleetClient.
"""

from __future__ import annotations

from typing import Any, Iterator, Optional, Protocol, runtime_checkable


class TransportError(Exception):
    """Base for transport-layer failures."""


class TransportTimeout(TransportError):
    """No response arrived within the deadline."""


@runtime_checkable
class Transport(Protocol):
    def connect(self) -> None:
        """Open the link. Idempotent."""

    def close(self) -> None:
        """Tear down the link and end any in-flight subscribe() iterators.
        Idempotent."""

    def send(self, envelope: dict, *, timeout_s: float) -> dict:
        """Send a request envelope; block for the correlated response
        envelope, or raise TransportTimeout after timeout_s. Returns the raw
        response envelope (no ok/code interpretation)."""

    def subscribe(
        self, stream: str, *, timeout_s: Optional[float] = None, stop: Optional[Any] = None
    ) -> Iterator[dict]:
        """Yield envelopes for the named stream. Stream keys: "capabilities",
        "<robot_id>/state", "<robot_id>/safety_event". timeout_s=None yields
        until close(); a float stops when no new envelope arrives within it.
        ``stop`` is an optional object with ``.is_set()`` (e.g. threading.Event);
        when set, the iterator ends promptly (per-subscription cancel)."""
