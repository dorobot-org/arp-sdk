import ws_adapter

def test_version():
    assert ws_adapter.__version__ == "0.2.0a2"

def test_gateway_fixture(gateway, robot):
    assert gateway.catalog.robots() == [robot.robot_id]


def test_legacy_default_entrypoint_disabled(monkeypatch):
    import pytest
    import open_robot_sdk.fleet
    from ws_adapter.app import main as ws_main

    def forbidden(*args, **kwargs):
        raise AssertionError("legacy entrypoint attempted to open network")

    monkeypatch.setattr(open_robot_sdk.fleet, "FleetClient", forbidden)
    with pytest.raises(RuntimeError, match="execution"):
        ws_main()
