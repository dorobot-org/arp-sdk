"""Conformance-suite transport abstraction.

The suite talks to a node-under-test by sending request envelopes and
subscribing to response / stream envelopes. Phase 1 ships an in-process
transport (transport_inproc.py) that talks directly to a test fixture;
Phase 4 will add Zenoh and dora-daemon transports.
"""

from __future__ import annotations

from typing import Any, Iterator, Protocol


class Transport(Protocol):
    """Abstraction every conformance transport implements."""

    def send(self, envelope: dict[str, Any]) -> dict[str, Any]:
        """Send a request envelope; return the response envelope.

        Implementations MUST block until a response is received OR the
        transport's configured timeout expires, in which case they MUST
        raise a Transport-specific TimeoutError subclass.
        """

    def subscribe(self, stream: str) -> Iterator[dict[str, Any]]:
        """Yield stream messages on the named stream.

        The iterator MAY be finite (in-process transports with a buffer) or
        unbounded (network transports). Consumers are responsible for
        breaking the loop.
        """
