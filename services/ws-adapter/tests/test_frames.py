import pytest
from ws_adapter.frames import parse_frame, res_frame, msg_frame, end_frame, err_frame, FrameError

def test_parse_valid_req():
    f = parse_frame('{"t":"req","verb":"robot.heartbeat","target":"r1","request_id":"q1"}')
    assert f["t"] == "req" and f["request_id"] == "q1"

def test_parse_rejects_non_object_and_missing_type():
    with pytest.raises(FrameError):
        parse_frame("[]")
    with pytest.raises(FrameError):
        parse_frame('{"verb":"x"}')
    with pytest.raises(FrameError):
        parse_frame("not json")

def test_builders():
    assert res_frame({"ok": True, "request_id": "q1"}) == {
        "t": "res", "ok": True, "request_id": "q1"}
    assert msg_frame("s1", {"seq": 1}) == {"t": "msg", "sub_id": "s1", "envelope": {"seq": 1}}
    assert end_frame("s1", reason="done") == {"t": "end", "sub_id": "s1", "reason": "done"}
    assert err_frame("AUTHZ_DENIED", "nope", request_id="q1") == {
        "t": "err", "code": "AUTHZ_DENIED", "msg": "nope", "request_id": "q1"}
