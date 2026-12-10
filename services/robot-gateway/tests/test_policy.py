from robot_gateway.policy import Grant, Policy, is_motion_verb

def test_is_motion_verb():
    assert is_motion_verb("vendor.agibot.x2.locomotion.set_velocity")
    assert is_motion_verb("vendor.agibot.a2.motion.set_action")
    assert not is_motion_verb("robot.heartbeat")
    assert not is_motion_verb("vendor.agibot.x2.state.get_snapshot")

def _policy():
    return Policy([
        Grant(principal="acme", robot_glob="agibot-*",
              verb_allow=("robot.*", "vendor.*.state.*"),
              verb_deny=("robot.estop",)),
    ])

def test_no_grant_denies():
    d = Policy([]).decide("acme", "agibot-x2-001", "robot.heartbeat")
    assert not d.allowed and "no grant" in d.reason.lower()

def test_explicit_allow():
    d = _policy().decide("acme", "agibot-x2-001", "robot.heartbeat")
    assert d.allowed

def test_deny_wins_over_allow():
    d = _policy().decide("acme", "agibot-x2-001", "robot.estop")
    assert not d.allowed

def test_non_motion_default_allow_when_grant_present():
    d = _policy().decide("acme", "agibot-x2-001", "vendor.agibot.x2.diagnostics.ping")
    assert d.allowed

def test_motion_denied_without_explicit_allow():
    d = _policy().decide("acme", "agibot-x2-001",
                         "vendor.agibot.x2.locomotion.set_velocity")
    assert not d.allowed and "motion" in d.reason.lower()

def test_motion_allowed_with_explicit_glob():
    p = Policy([Grant(principal="acme", robot_glob="*",
                      verb_allow=("vendor.*.locomotion.*",))])
    d = p.decide("acme", "agibot-x2-001",
                 "vendor.agibot.x2.locomotion.set_velocity")
    assert d.allowed

def test_wildcard_principal():
    p = Policy([Grant(principal="*", robot_glob="*", verb_allow=("robot.*",))])
    assert p.decide("anyone", "r1", "robot.heartbeat").allowed
