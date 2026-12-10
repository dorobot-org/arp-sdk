"""Native network transports; credentials are never encoded in task requests.

Construct one transport per client. Closing a client closes its transport.
Zenoh uses its own Rust session; it does not borrow eclipse-zenoh runtimes.
"""
from ._native import WsTransport, ZenohTransport

__all__ = ["WsTransport", "ZenohTransport"]
