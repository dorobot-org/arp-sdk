import pytest
from mcp_adapter.naming import verb_to_tool_name, ToolNameMap

def test_sanitizes_dots():
    assert verb_to_tool_name("vendor.agibot.x2.locomotion.set_velocity") \
        == "vendor_agibot_x2_locomotion_set_velocity"
    assert verb_to_tool_name("robot.heartbeat") == "robot_heartbeat"

def test_roundtrip_recovers_verb():
    verbs = ["robot.heartbeat", "vendor.agibot.x2.state.get_snapshot"]
    m = ToolNameMap.from_verbs(verbs)
    for v in verbs:
        assert m.verb_for(verb_to_tool_name(v)) == v
    assert m.verb_for("does_not_exist") is None

def test_collision_carries_the_wire_code():
    """§16.4 names TOOL_NAME_COLLISION; §18 reserves INTERNAL for defects.

    Catching the exception is not enough -- what reaches the caller is the
    code, and without one the error mapper reports a diagnosable advert
    problem as an adapter bug.
    """
    from mcp_adapter.naming import ToolNameCollisionError
    import pytest as _pytest
    with _pytest.raises(ToolNameCollisionError) as exc:
        # Both sanitise to "vendor_x_a_b": '.' is replaced, '_' is already legal.
        ToolNameMap.from_verbs(["vendor.x.a_b", "vendor.x.a.b"])
    assert exc.value.code == "TOOL_NAME_COLLISION"


def test_collision_detected():
    # two verbs sanitizing to the same tool name must fail loudly
    # (a '.' and a '_' both land on '_', so these two distinct verbs collide):
    with pytest.raises(ValueError):
        ToolNameMap.from_verbs(["vendor.x.a_b", "vendor.x.a.b"])
