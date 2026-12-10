import importlib.util
import os
from pathlib import Path

import pytest


def pytest_configure(config):
    # tools/sdk/test_execution_stack.py reports the binding it imported and passes its
    # directory here. A gate must test that binding, never another copy that shadows it
    # (by default pytest puts packages/open-robot-sdk ahead of an installed wheel).
    expected = os.environ.get("OPEN_ROBOT_SDK_EXPECTED_ORIGIN")
    if not expected:
        return
    spec = importlib.util.find_spec("arp_sdk")
    actual = Path(spec.origin).resolve().parent if spec and spec.origin else None
    if actual != Path(expected).resolve():
        raise pytest.UsageError(
            f"arp_sdk resolves to {actual}, not the binding under test at {expected}; "
            "run pytest with --import-mode=append so the source tree does not shadow an installed wheel")

@pytest.fixture
def motion():
    return dict(frame="map", x=1.0, y=2.0, yaw=None, mode="static_target", observation=None,
                limits=dict(linear_speed_m_s=0.2, angular_speed_rad_s=0.3), budget_ns=1_000_000_000, valid_until=None)

@pytest.fixture
def session_value():
    return dict(session_id="s1", robot_id="r1", resource="base", control_epoch=1, namespace_id="ns1",
                heartbeat_interval_ns=100_000_000, expires_at_ns=300_000_000, boot_id="boot1", claimed=True)

@pytest.fixture
def stack(session_value):
    from arp_sdk import Client
    from arp_sdk.testing import ScriptedTransport
    transport = ScriptedTransport()
    client = Client(transport=transport, request_timeout_s=0.2, poll_interval_s=0.005)
    transport.reply("open_session", session_value)
    session = client.open_session("r1", "base")
    yield client, transport, session
    client.close(timeout_s=0.05)
