from robot_gateway.audit import AuditLog

def test_records_authz_and_transitions():
    rows = []
    log = AuditLog(sink=rows.append)
    log.authz(principal="acme", robot_id="r1", verb="robot.heartbeat",
              allowed=True, reason="explicit allow")
    log.transition(robot_id="r1", frm="OBSERVING", to="DRIVING", reason="motion verb")
    assert rows[0]["kind"] == "authz"
    assert rows[0]["allowed"] is True
    assert rows[0]["verb"] == "robot.heartbeat"
    assert rows[1]["kind"] == "transition"
    assert rows[1]["to"] == "DRIVING"
