from open_robot_sdk.errors import RobotNotFoundError
from robot_gateway import GatewayError
from robot_gateway.errors import AuthzDeniedError
from mcp_adapter.errors import to_error_result

def test_gateway_error_maps_code_and_msg():
    r = to_error_result(AuthzDeniedError("nope"))
    assert r.isError is True
    assert r.structuredContent == {"code": "AUTHZ_DENIED", "msg": "nope"}
    assert "AUTHZ_DENIED" in r.content[0].text and "nope" in r.content[0].text

def test_robot_not_found_maps_to_code():
    r = to_error_result(RobotNotFoundError("ghost"))
    assert r.isError is True
    assert r.structuredContent["code"] == "ROBOT_NOT_FOUND"

def test_generic_gateway_base_uses_internal_code():
    r = to_error_result(GatewayError("boom"))
    assert r.isError is True
    assert r.structuredContent["code"] == "INTERNAL"
