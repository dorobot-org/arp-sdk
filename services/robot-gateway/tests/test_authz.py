import pytest
from robot_gateway.authz import Principal, StaticTokenVerifier, Authorizer
from robot_gateway.policy import Grant, Policy
from robot_gateway.errors import AuthnError, AuthzDeniedError

def _authorizer():
    verifier = StaticTokenVerifier({"tok-acme": Principal(subject="acme")})
    policy = Policy([Grant(principal="acme", robot_glob="agibot-*",
                           verb_allow=("robot.*",))])
    return Authorizer(verifier, policy, rate_per_s=100.0, burst=100)

def test_authenticate_ok():
    assert _authorizer().authenticate("tok-acme").subject == "acme"

def test_authenticate_bad_token():
    with pytest.raises(AuthnError):
        _authorizer().authenticate("nope")

def test_authorize_allows_granted_verb():
    a = _authorizer()
    p = a.authenticate("tok-acme")
    a.authorize(p, "agibot-x2-001", "robot.heartbeat")  # no raise

def test_authorize_denies_ungranted():
    a = _authorizer()
    p = a.authenticate("tok-acme")
    with pytest.raises(AuthzDeniedError):
        a.authorize(p, "agibot-x2-001", "vendor.agibot.x2.locomotion.set_velocity")

def test_rate_limit_raises_authz():
    verifier = StaticTokenVerifier({"t": Principal(subject="acme")})
    policy = Policy([Grant(principal="acme", robot_glob="*", verb_allow=("robot.*",))])
    a = Authorizer(verifier, policy, rate_per_s=1.0, burst=1)
    p = a.authenticate("t")
    a.authorize(p, "r", "robot.heartbeat")
    with pytest.raises(AuthzDeniedError):
        a.authorize(p, "r", "robot.heartbeat")
