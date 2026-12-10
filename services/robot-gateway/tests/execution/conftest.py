import pytest
from open_robot_sdk.testing import FakeClock

@pytest.fixture
def clock():
    return FakeClock(boot_id="test-boot", now_ns=0)

@pytest.fixture
def motion():
    return dict(frame="map", x=1.0, y=2.0, yaw=None, mode="static_target", observation=None,
                limits=dict(linear_speed_m_s=0.2, angular_speed_rad_s=0.3), budget_ns=1_000_000_000, valid_until=None)

@pytest.fixture
def intent(motion):
    return dict(resource="base", backend_instance="fake-nav", control_epoch=1, boot_id="test-boot",
                motion=motion, hard_deadline_ns=1_000_000_000)

@pytest.fixture
def store(tmp_path, clock):
    from robot_gateway.execution.store import TaskStore
    with TaskStore(tmp_path / "tasks.sqlite", clock=clock, namespace_ttl_ns=2_000_000_000,
                   history_ttl_ns=4_000_000_000, max_tasks=100) as store:
        yield store

@pytest.fixture
def request_id(store):
    return {"namespace_id": store.issue_namespace("alice", "r1"), "sequence": 2**64-1}
