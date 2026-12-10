# tests/fleet/test_transport_protocol.py
from arp_sdk.transport import Transport, TransportError, TransportTimeout

def test_timeout_is_a_transport_error():
    assert issubclass(TransportTimeout, TransportError)
    assert issubclass(TransportError, Exception)

def test_protocol_is_runtime_checkable_and_structural():
    class Stub:
        def connect(self): ...
        def close(self): ...
        def send(self, envelope, *, timeout_s): return {}
        def subscribe(self, stream, *, timeout_s=None): return iter(())
    assert isinstance(Stub(), Transport)

    class Missing:
        def connect(self): ...
    assert not isinstance(Missing(), Transport)
