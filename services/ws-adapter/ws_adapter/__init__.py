"""WS server adapter -- exposes robot-gateway over WebSocket framing.

Consumes the ``robot_gateway`` public API only.
"""

from ws_adapter.app import build_app
from ws_adapter.config import WsAdapterConfig
from ws_adapter.server import make_ws_endpoint

__version__ = "0.2.0a2"

__all__ = ["build_app", "WsAdapterConfig", "make_ws_endpoint", "__version__"]
