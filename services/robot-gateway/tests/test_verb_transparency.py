from robot_gateway.app import GatewayConfig, build_legacy_gateway as build_gateway
from robot_gateway.policy import Grant

def test_common_verbs_pass_through_transparently(fleet, robot):
    cfg = GatewayConfig(
        tokens={"t": "acme"},
        grants=[Grant(principal="acme", robot_glob="*",
                      verb_allow=("robot.*",))],
    )
    gw = build_gateway(cfg, fleet=fleet)
    s = gw.sessions.open("t", robot.robot_id)

    robot.responses["robot.get_capabilities"] = {"commands": ["x"]}
    robot.responses["robot.heartbeat"] = {"deadline_ms": 1000}

    assert s.invoke("robot.get_capabilities", {}) == {"commands": ["x"]}
    assert s.invoke("robot.heartbeat", {}) == {"deadline_ms": 1000}

    # each landed exactly once, tagged with the session cmd_token
    for verb in ("robot.get_capabilities", "robot.heartbeat"):
        calls = robot.calls_for(verb)
        assert len(calls) == 1
        assert calls[0][1] is not None       # cmd_token present
    gw.sessions.close_all()

def test_unsupported_verb_rejected_pre_flight(fleet, robot):
    import pytest
    from robot_gateway.errors import VerbUnsupportedError
    cfg = GatewayConfig(tokens={"t": "acme"},
                        grants=[Grant("acme", "*", verb_allow=("vendor.*",))])
    gw = build_gateway(cfg, fleet=fleet)
    s = gw.sessions.open("t", robot.robot_id)
    with pytest.raises(VerbUnsupportedError):
        s.invoke("vendor.agibot.x2.does.not.exist", {})
    # never hit the wire
    assert not robot.calls_for("vendor.agibot.x2.does.not.exist")
