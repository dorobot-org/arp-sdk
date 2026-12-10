"""Gateway execution authority. Historical Fleet factories are explicitly named legacy."""

from robot_gateway.app import Gateway, GatewayConfig, build_legacy_gateway
from robot_gateway.errors import GatewayError
from robot_gateway.policy import Grant, Policy, is_motion_verb
from robot_gateway.authz import Principal
from robot_gateway.session import ControlSession, SessionManager, SessionState

__version__ = "0.2.0a2"

__all__ = [
    "Gateway", "GatewayConfig", "build_legacy_gateway",
    "SessionManager", "ControlSession", "SessionState",
    "Grant", "Policy", "is_motion_verb", "Principal",
    "GatewayError", "__version__",
]
