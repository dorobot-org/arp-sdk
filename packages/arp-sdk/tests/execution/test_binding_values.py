import importlib
import math
import pytest


def test_native_is_required():
    native = importlib.import_module("arp_sdk._native")
    assert native.__file__.endswith(".so"), "a Python fallback cannot satisfy the binding gate"


def test_uint64_and_optional_yaw_cross_real_binding(stack, motion):
    client, transport, session = stack
    transport.reply("submit_move_to", {"kind": "unknown", "value": {"namespace_id": "ns1", "sequence": 2**64-1}})
    result = client.submit_move_to(session, {"namespace_id": "ns1", "sequence": 2**64-1}, "1", motion)
    assert result["kind"] == "unknown"
    assert result["value"]["sequence"] == 2**64-1
    request = transport.requests()[-1]
    assert request["operation"]["params"]["motion"]["yaw"] is None
    assert request["operation"]["params"]["request_id"]["sequence"] == 2**64-1


@pytest.mark.parametrize("sequence", [True, -1, 2**64])
def test_invalid_sequence_never_sent(stack, motion, sequence):
    from arp_sdk.errors import SdkError
    client, transport, session = stack
    with pytest.raises(SdkError):
        client.submit_move_to(session, {"namespace_id":"ns1", "sequence":sequence}, "1", motion)
    assert transport.count("submit_move_to") == 0


@pytest.mark.parametrize("value", [math.nan, math.inf, -math.inf])
def test_nonfinite_motion_never_sent(stack, motion, value):
    from arp_sdk.errors import SdkError
    client, transport, session = stack
    motion["x"] = value
    with pytest.raises(SdkError):
        client.submit_move_to(session, {"namespace_id":"ns1", "sequence":1}, "1", motion)
    assert transport.count("submit_move_to") == 0


def test_shared_validation_and_semantic_bytes(motion):
    from arp_sdk import _native
    a = dict(motion, x=-0.0)
    b = dict(motion, x=0.0)
    assert _native.semantic_bytes(a) == _native.semantic_bytes(b)
    assert _native.semantic_bytes(a) != _native.semantic_bytes(motion)
    with pytest.raises(Exception):
        _native.validate_request('{"schema":"robot-exec/1","call_id":"a","call_id":"b"}')


def test_rearm_epoch_is_python_uint64_not_wire_string():
    from arp_sdk import Client
    from arp_sdk.testing import ScriptedTransport
    transport=ScriptedTransport()
    transport.reply('rearm',str(2**64-1))
    client=Client(transport=transport)
    result=client.rearm('r1','base',2**64-2,'authorized reset')
    assert type(result) is int
    assert result==2**64-1
    client.close()
