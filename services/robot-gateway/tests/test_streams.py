import time
from robot_gateway.streams import StreamHub

def test_fans_out_state_to_multiple_subscribers(robot):
    robot.set_state_items([{"seq": i} for i in range(5)])
    # Hold the upstream so both subscribers register before the single pump
    # drains the burst; a realistic 1 Hz stream has this gap naturally.
    robot.hold_streams()
    hub = StreamHub(robot)
    a = hub.subscribe("state")
    b = hub.subscribe("state")
    robot.release_streams()
    got_a = [next(a) for _ in range(5)]
    got_b = [next(b) for _ in range(5)]
    assert [m["seq"] for m in got_a] == list(range(5))
    assert [m["seq"] for m in got_b] == list(range(5))
    hub.close()

def test_single_upstream_subscription_per_stream(robot):
    # StreamHub must not open a new upstream per subscriber.
    robot.set_state_items([{"seq": 0}])
    hub = StreamHub(robot)
    hub.subscribe("state"); hub.subscribe("state")
    assert hub.upstream_count("state") == 1
    hub.close()

def test_safety_events_never_coalesced(robot):
    robot.set_safety_items([{"seq": i} for i in range(3)])
    hub = StreamHub(robot)
    sub = hub.subscribe("safety_event")
    got = [next(sub) for _ in range(3)]
    assert [m["seq"] for m in got] == [0, 1, 2]
    hub.close()
