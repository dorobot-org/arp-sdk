"""These tests fail if Python bypasses the Rust client or subscription cursor logic."""
import asyncio
import pytest


def test_python_transport_uses_native_correlation():
    from arp_sdk import Client
    from arp_sdk.testing import PythonTransport
    class Endpoint:
        def __init__(self):
            self.received = []
            self.closed = False
        def send(self, envelope, *, timeout_s):
            self.received.append(envelope)
            assert 0 < timeout_s <= 0.2
            return {"schema": "robot-exec/1", "call_id": "wrong",
                    "outcome": {"status": "ok", "value": []}}
        def close(self):
            self.closed = True
    endpoint = Endpoint()
    client = Client(transport=PythonTransport(endpoint), request_timeout_s=0.2)
    from arp_sdk.errors import SdkError
    with pytest.raises(SdkError) as captured:
        client.discover()
    assert captured.value.submission == "unknown"
    assert endpoint.received[0]["operation"] == {"op": "discover", "params": {}}
    client.close()
    assert endpoint.closed


def state():
    return dict(robot_id="r1", frame="map", x=0.0, y=0.0, yaw=0.0,
                source_timestamp=dict(value_ns=10, clock_domain="boot1", uncertainty_ns=0),
                source_id="odom", valid=True,
                availability=dict(online=True, fault=None, occupied=False, observed_at=dict(value_ns=10, clock_domain="boot1", uncertainty_ns=0)))


def test_sync_state_gap_uses_native_snapshot(stack):
    client, transport, _ = stack
    transport.event({"kind": "gap", "value": {"cursor": None}})
    transport.reply("read_state", state())
    subscription = client.subscribe_state("r1")
    assert next(subscription)["kind"] == "gap"
    assert next(subscription)["value"]["source_timestamp"]["value_ns"] == 10
    assert transport.count("read_state") == 1
    subscription.close()
    assert transport.count("request_cancel") == 0


def test_async_state_subscription(stack):
    client, transport, _ = stack
    transport.event({"kind": "state", "value": state()})
    async def run():
        subscription = await client.asyncio.subscribe_state("r1")
        event = await anext(subscription)
        assert event["value"]["robot_id"] == "r1"
        subscription.close()
    asyncio.run(run())
    assert transport.count("stop") == 0


def test_fake_clock_is_explicit_monotonic_test_input():
    from arp_sdk.testing import FakeClock
    clock = FakeClock(boot_id="fake-boot", now_ns=100)
    clock.advance_ns(30)
    assert clock.monotonic_ns() == 130
    assert clock.boot_id == "fake-boot"
    with pytest.raises(ValueError):
        clock.advance_ns(-1)


def test_python_stream_finishes_and_uses_wire_u64():
    from arp_sdk import Client
    from arp_sdk.testing import PythonTransport
    class Endpoint:
        def subscribe(self, stream, *, timeout_s, stop):
            assert stream == "r1/state"
            sample = state()
            for clock in (sample["source_timestamp"], sample["availability"]["observed_at"]):
                clock["value_ns"] = "10"
                clock["uncertainty_ns"] = "0"
            yield {"kind": "state", "value": sample}
        def close(self):
            pass
    client = Client(transport=PythonTransport(Endpoint()))
    async def run():
        stream = await client.asyncio.subscribe_state("r1")
        assert (await anext(stream))["value"]["source_timestamp"]["value_ns"] == 10
        with pytest.raises(StopAsyncIteration):
            await asyncio.wait_for(anext(stream), timeout=0.3)
    try:
        asyncio.run(run())
    finally:
        client.close()
