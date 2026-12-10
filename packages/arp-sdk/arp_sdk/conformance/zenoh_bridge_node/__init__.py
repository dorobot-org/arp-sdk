"""open-robot-conformance zenoh-bridge — dora ↔ Zenoh keyexpression mirror.

Testing-only Python bridge used by ZenohTransport to drive a vendor
node under conformance via a real Zenoh peer-mode network transport.

See ``node.py`` for the bridge logic; ``plugin.yaml`` for the dora
node manifest. A future production zenoh-bridge will be a Rust binary
and can be a drop-in replacement under
the same plugin.yaml shape.
"""
