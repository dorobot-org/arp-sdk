import pytest
from robot_gateway.errors import (
    GatewayError, AuthnError, AuthzDeniedError, InvalidParamsError,
    VerbUnsupportedError, ControllerBusyError, ControlTimeoutError,
    SafetyUnavailableError,
)

@pytest.mark.parametrize("exc, code", [
    (AuthnError, "AUTHN_FAILED"),
    (AuthzDeniedError, "AUTHZ_DENIED"),
    (InvalidParamsError, "INVALID_PARAMS"),
    (VerbUnsupportedError, "VERB_UNSUPPORTED"),
    (ControllerBusyError, "CONTROLLER_BUSY"),
    (ControlTimeoutError, "TIMEOUT"),
    (SafetyUnavailableError, "SAFETY_UNAVAILABLE"),
])
def test_each_error_has_stable_code(exc, code):
    e = exc("boom")
    assert isinstance(e, GatewayError)
    assert e.code == code
    assert "boom" in str(e)
