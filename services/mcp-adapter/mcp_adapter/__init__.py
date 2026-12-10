"""MCP tools over the shared gateway execution contract."""

from mcp_adapter.app import build_app
from mcp_adapter.config import AdapterConfig
from mcp_adapter.server import build_mcp_server

__version__ = "0.2.0a2"

__all__ = ["build_app", "AdapterConfig", "build_mcp_server", "__version__"]
