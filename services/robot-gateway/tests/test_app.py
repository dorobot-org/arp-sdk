from robot_gateway.app import GatewayConfig, build_legacy_gateway as build_gateway
from robot_gateway.session import SessionManager
from robot_gateway.policy import Grant

def test_build_gateway_from_fleet_and_config(fleet, robot):
    cfg = GatewayConfig(
        tokens={"t": "acme"},
        grants=[Grant(principal="acme", robot_glob="*", verb_allow=("robot.*",))],
    )
    gw = build_gateway(cfg, fleet=fleet)
    assert isinstance(gw.sessions, SessionManager)
    s = gw.sessions.open("t", robot.robot_id)
    assert s.robot_id == robot.robot_id
    gw.sessions.open  # smoke: manager usable

def test_build_gateway_wires_authn(fleet, robot):
    from robot_gateway.errors import AuthnError
    import pytest
    cfg = GatewayConfig(tokens={"t": "acme"},
                        grants=[Grant("acme", "*", verb_allow=("robot.*",))])
    gw = build_gateway(cfg, fleet=fleet)
    with pytest.raises(AuthnError):
        gw.sessions.open("wrong", robot.robot_id)

def test_public_exports():
    import robot_gateway as g
    for name in ("GatewayConfig", "build_legacy_gateway", "SessionManager",
                 "ControlSession", "SessionState", "Grant", "Policy",
                 "Principal", "GatewayError"):
        assert hasattr(g, name), name
