from open_robot_sdk.errors import RobotNotFoundError
from robot_gateway import GatewayError
from robot_gateway.errors import AuthzDeniedError
from ws_adapter.errors import error_code

def test_gateway_error_code():
    assert error_code(AuthzDeniedError("x")) == ("AUTHZ_DENIED", "x")

def test_robot_not_found():
    code, _ = error_code(RobotNotFoundError("ghost"))
    assert code == "ROBOT_NOT_FOUND"

def test_generic():
    code, _ = error_code(GatewayError("boom"))
    assert code == "INTERNAL"
