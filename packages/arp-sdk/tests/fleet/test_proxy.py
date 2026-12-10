"""Unit tests for :class:`arp_sdk.fleet.RobotProxy`.

The proxy is a thin dispatch layer. These tests use a Mock
:class:`FleetClient` so we can assert exactly what envelope shape the
proxy emits, without standing up a zenoh session.
"""

from __future__ import annotations

from unittest.mock import MagicMock

import pytest

from arp_sdk.fleet import (
    Capabilities,
    RobotProxy,
    VerbNotAdvertisedError,
)


def _navi_capabilities() -> Capabilities:
    return Capabilities.from_advert({
        "spec_version": "1.0.0",
        "robot_id": "demo-navi-001",
        "vendor": "demo",
        "model": "navi",
        "node_version": "0.7.0",
        "commands": [
            {"verb": "robot.heartbeat"},
            {"verb": "robot.estop"},
            {"verb": "robot.release_control"},
            {"verb": "robot.get_capabilities"},
            {"verb": "vendor.demo.navi.motion.set_velocity",
             "params": {"vx": "float", "vy": "float", "wz": "float"}},
        ],
        "streams": [],
    })


def _make_proxy(*, caps: Capabilities) -> tuple[RobotProxy, MagicMock]:
    client = MagicMock()
    client._get_capabilities.return_value = caps
    # _send_and_wait returns the data dict directly (per the real
    # FleetClient contract).
    client._send_and_wait.return_value = {"deadline_ms": 1000}
    proxy = RobotProxy(client, caps.robot_id)
    return proxy, client


# ---- properties ----


def test_robot_id_property() -> None:
    proxy, _ = _make_proxy(caps=_navi_capabilities())
    assert proxy.robot_id == "demo-navi-001"


def test_capabilities_property_passes_through_client() -> None:
    caps = _navi_capabilities()
    proxy, client = _make_proxy(caps=caps)
    assert proxy.capabilities is caps
    client._get_capabilities.assert_called_once_with("demo-navi-001")


# ---- common verbs ----


@pytest.mark.parametrize(
    "method_name, expected_verb",
    [
        ("heartbeat", "robot.heartbeat"),
        ("estop", "robot.estop"),
        ("release_control", "robot.release_control"),
        ("get_capabilities", "robot.get_capabilities"),
    ],
)
def test_common_verbs_dispatch_to_correct_verb(
    method_name: str, expected_verb: str
) -> None:
    proxy, client = _make_proxy(caps=_navi_capabilities())
    result = getattr(proxy, method_name)()
    assert result == {"deadline_ms": 1000}
    args, kwargs = client._send_and_wait.call_args
    envelope = args[0]
    assert envelope["verb"] == expected_verb
    assert envelope["target"] == "demo-navi-001"


# ---- invoke ----


def test_invoke_with_advertised_verb_sends() -> None:
    proxy, client = _make_proxy(caps=_navi_capabilities())
    proxy.invoke(
        "vendor.demo.navi.motion.set_velocity",
        vx=0.1,
        vy=0.0,
        wz=0.0,
    )
    args, kwargs = client._send_and_wait.call_args
    envelope = args[0]
    assert envelope["verb"] == "vendor.demo.navi.motion.set_velocity"
    assert envelope["target"] == "demo-navi-001"


def test_invoke_params_land_under_params_field_not_top_level() -> None:
    """Critical: kwargs MUST end up nested under ``params`` (spec §7.1),
    not promoted to top-level envelope keys."""
    proxy, client = _make_proxy(caps=_navi_capabilities())
    proxy.invoke(
        "vendor.demo.navi.motion.set_velocity",
        vx=0.1,
        vy=0.0,
        wz=0.3,
    )
    args, kwargs = client._send_and_wait.call_args
    envelope = args[0]
    assert envelope["params"] == {"vx": 0.1, "vy": 0.0, "wz": 0.3}
    # And NOT at top level:
    assert "vx" not in envelope
    assert "vy" not in envelope
    assert "wz" not in envelope


def test_invoke_cmd_token_lands_under_auth() -> None:
    proxy, client = _make_proxy(caps=_navi_capabilities())
    proxy.invoke("robot.heartbeat", cmd_token="ctrl-42")
    args, kwargs = client._send_and_wait.call_args
    envelope = args[0]
    assert envelope["auth"] == {"cmd_token": "ctrl-42"}


def test_invoke_unadvertised_verb_raises_before_wire() -> None:
    proxy, client = _make_proxy(caps=_navi_capabilities())
    with pytest.raises(VerbNotAdvertisedError, match="not.a.real.verb"):
        proxy.invoke("not.a.real.verb")
    # _send_and_wait must NOT have been called -- validation is
    # strictly client-side, ahead of any wire activity.
    client._send_and_wait.assert_not_called()


def test_invoke_unadvertised_verb_with_validate_false_falls_through() -> None:
    proxy, client = _make_proxy(caps=_navi_capabilities())
    # Should NOT raise client-side; just dispatches normally.
    proxy.invoke("not.a.real.verb", validate=False, some_param=42)
    args, kwargs = client._send_and_wait.call_args
    envelope = args[0]
    assert envelope["verb"] == "not.a.real.verb"
    assert envelope["params"] == {"some_param": 42}


def test_invoke_passes_timeout_to_client() -> None:
    proxy, client = _make_proxy(caps=_navi_capabilities())
    proxy.invoke("robot.heartbeat", timeout_s=2.5)
    args, kwargs = client._send_and_wait.call_args
    assert kwargs["timeout_s"] == 2.5


# ---- streams ----


def test_subscribe_state_passes_through_to_client() -> None:
    proxy, client = _make_proxy(caps=_navi_capabilities())
    client._subscribe_stream.return_value = iter([])
    proxy.subscribe_state(timeout_s=3.0)
    client._subscribe_stream.assert_called_once_with(
        "demo-navi-001", "state", timeout_s=3.0, stop=None
    )


def test_subscribe_safety_events_passes_through_to_client() -> None:
    proxy, client = _make_proxy(caps=_navi_capabilities())
    client._subscribe_stream.return_value = iter([])
    proxy.subscribe_safety_events(timeout_s=None)
    client._subscribe_stream.assert_called_once_with(
        "demo-navi-001", "safety_event", timeout_s=None, stop=None
    )
