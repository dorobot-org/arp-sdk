"""Run SimulatedVendorNode as a dora node — tier 2 of the conformance gate.

Ports mirror the Core transport roles in SPEC-VENDOR-NODE-V2 §8:

    in   cmd_request     <- conformance_driver/cmd_request
    in   tick            <- dora/timer/millis/N
    out  cmd_response, capabilities, state, safety_event

The `tick` input is not decoration. The watchdog runs on its own thread, but
dora outputs may only be sent from the event loop, so without a timer the loop
would block in `for event in node` and a deadman firing while the robot is idle
could never leave the process. Real vendor nodes have the same shape: the X2
node declares `inputs: [cmd_request, tick]` for exactly this reason.

Foreign-target requests are dropped silently rather than answered. §8 says a
node MUST ignore requests for another robot and return TARGET_MISMATCH only on
transports that require a reply; dora is publish/subscribe, so dropping is the
conformant behaviour, and DoraTransport synthesises the expected response when
its send times out.

Environment: ROBOT_ID, HEARTBEAT_TIMEOUT_MS.
"""

from __future__ import annotations

import json
import logging
import os
import queue

import pyarrow as pa

from arp_sdk.conformance.sim_node import SimulatedVendorNode

logger = logging.getLogger(__name__)

# Stream name on the wire -> dora output port.
_STREAM_OUTPUT = {
    "robot.capabilities": "capabilities",
    "robot.safety_event": "safety_event",
    "robot.state": "state",
}


def _decode(value) -> dict:
    """Decode an INPUT event value written as ``pa.array([json.dumps(env)])``."""
    decoded = value.to_pylist() if hasattr(value, "to_pylist") else list(value)
    if not decoded:
        raise ValueError("empty input value")
    raw = decoded[0]
    return json.loads(raw) if isinstance(raw, (str, bytes)) else raw


def _flush(node, pending: "queue.Queue") -> None:
    """Drain everything the node published since the last event."""
    while True:
        try:
            stream, message = pending.get_nowait()
        except queue.Empty:
            return
        output = _STREAM_OUTPUT.get(stream)
        if output is None:
            logger.debug("no dora output for stream %r", stream)
            continue
        node.send_output(output, pa.array([json.dumps(message)]))


def main() -> None:
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"))
    robot_id = os.environ.get("ROBOT_ID", "sim-001")
    heartbeat_timeout_ms = int(os.environ.get("HEARTBEAT_TIMEOUT_MS", "1000"))

    pending: "queue.Queue" = queue.Queue()
    sim = SimulatedVendorNode(
        robot_id,
        heartbeat_timeout_ms=heartbeat_timeout_ms,
        stream_sink=lambda stream, message: pending.put((stream, message)),
    )

    # Imported lazily so unit tests can import this module without dora-rs.
    from dora import Node  # noqa: PLC0415

    node = Node()
    # The capabilities advert is published during construction, before the
    # node existed. §13 requires it on init, so flush it first.
    _flush(node, pending)

    try:
        for event in node:
            if event["type"] != "INPUT":
                continue
            if event["id"] == "cmd_request":
                try:
                    envelope = _decode(event["value"])
                except Exception:
                    logger.exception("undecodable cmd_request; dropping")
                    continue
                if envelope.get("target") != robot_id:
                    continue          # §8: ignore, do not answer
                try:
                    response = sim.transport.send(envelope)
                except Exception:
                    logger.exception("dispatch failed")
                    continue
                node.send_output("cmd_response", pa.array([json.dumps(response)]))
            # Both branches fall through: a tick exists so the watchdog's
            # events can leave the process while no request is in flight.
            _flush(node, pending)
    finally:
        sim.shutdown()
        try:
            _flush(node, pending)
        except Exception:
            logger.debug("final flush failed during shutdown", exc_info=True)


if __name__ == "__main__":
    main()
