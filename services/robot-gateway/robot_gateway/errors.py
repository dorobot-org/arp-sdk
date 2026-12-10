"""Gateway error taxonomy. Each error carries a stable ``.code`` string
that adapters map onto their protocol (and that mirrors spec §9 codes)."""

from __future__ import annotations


class GatewayError(Exception):
    """Base class. Subclasses set a class-level ``code``."""
    code: str = "INTERNAL"

    def __init__(self, msg: str = "") -> None:
        super().__init__(msg or self.code)
        self.msg = msg


class AuthnError(GatewayError):
    code = "AUTHN_FAILED"


class AuthzDeniedError(GatewayError):
    code = "AUTHZ_DENIED"


class InvalidParamsError(GatewayError):
    code = "INVALID_PARAMS"


class VerbUnsupportedError(GatewayError):
    code = "VERB_UNSUPPORTED"


class ControllerBusyError(GatewayError):
    code = "CONTROLLER_BUSY"


class ControlTimeoutError(GatewayError):
    code = "TIMEOUT"


class SafetyUnavailableError(GatewayError):
    """Robot advert lacks the safety fields needed to drive it safely."""
    code = "SAFETY_UNAVAILABLE"
