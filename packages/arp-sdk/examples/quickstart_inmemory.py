#!/usr/bin/env python3
"""Historical Fleet API example (not the 0.2 execution contract).

Run it right after `pip install open-robot-sdk`:

    python examples/quickstart_inmemory.py

There is **no gateway, no robot, no network** here. We stand up a fake robot
entirely in-process using `InMemoryTransport`, then drive it with the exact same
`FleetClient` API you would use against a real control plane over WebSocket
(`WsTransport`) or LAN (`ZenohTransport`). Only the injected transport changes —
your application code stays identical.

For the new API, see execution_inspect.py and MIGRATION-0.2.md.

What this historical example demonstrates:
  1. discovery      — FleetClient learns about robots from the capabilities stream
  2. request/reply  — fleet[id].invoke(verb, **params) -> response data
  3. error handling — a refused command raises RobotResponseError with a stable code
  4. streaming      — fleet[id].subscribe_state() yields live telemetry
"""

from __future__ import annotations

import threading
import time

from open_robot_sdk.fleet import (
    FleetClient,
    RobotResponseError,
    VerbNotAdvertisedError,
)
from open_robot_sdk.fleet._inmemory_transport import InMemoryTransport

ROBOT_ID = "demo-bot-001"

# The capabilities advert is how a robot self-describes. FleetClient discovers a
# robot by receiving one of these on the "capabilities" stream, and uses the
# `commands` list to validate verbs before sending them.
ADVERT = {
    "spec_version": "1.0.0",
    "robot_id": ROBOT_ID,
    "vendor": "demo",
    "model": "bot",
    "node_version": "0.1.0",
    "commands": [
        {"verb": "robot.heartbeat"},
        {"verb": "robot.estop"},
        {"verb": "vendor.demo.bot.locomotion.set_velocity"},
    ],
    "streams": [{"name": "state", "schema": "demo.bot.state.v1", "rate_hz": 5.0}],
    "safety": {"heartbeat_timeout_ms": 1000, "estop_action": "set_action(DEFAULT)"},
}


def build_fake_robot() -> InMemoryTransport:
    """A transport wired to a fake robot: one advert, three verb handlers, and a
    background thread pushing state telemetry. This is the ONLY part that differs
    from talking to a real robot — everything below in main() is real SDK usage."""
    t = InMemoryTransport()

    # 1) Advertise the robot so FleetClient can discover it.
    t.push("capabilities", ADVERT)

    # 2) Register verb handlers. Each receives the request envelope (a dict with
    #    verb/target/params/...) and returns a response envelope.
    t.on("robot.heartbeat", lambda env: {"ok": True, "data": {"deadline_ms": 1000}})
    t.on("robot.estop", lambda env: {"ok": True, "data": {"applied": True}})

    def set_velocity(env: dict) -> dict:
        vx = (env.get("params") or {}).get("vx", 0.0)
        # A real robot would refuse motion without an authorized control slot;
        # we mimic that so the error path below is demonstrable.
        if abs(vx) > 1.0:
            return {"ok": False, "code": "INVALID_PARAMS", "msg": "vx out of range [-1, 1]"}
        return {"ok": True, "data": {"vx": vx, "accepted": True}}

    t.on("vendor.demo.bot.locomotion.set_velocity", set_velocity)
    return t


def pump_state(t: InMemoryTransport, stop: threading.Event) -> None:
    """Push a state telemetry envelope ~5 Hz until told to stop."""
    seq = 0
    while not stop.is_set():
        t.push(f"{ROBOT_ID}/state", {"source": ROBOT_ID, "seq": seq, "mode": "STAND", "vx": 0.0})
        seq += 1
        time.sleep(0.2)


def main() -> None:
    transport = build_fake_robot()

    # Start streaming telemetry in the background (a real robot publishes this).
    stop = threading.Event()
    pump = threading.Thread(target=pump_state, args=(transport, stop), daemon=True)
    pump.start()

    # ------------------------------------------------------------------ #
    # Everything from here down is the real, transport-agnostic SDK API.  #
    # Swap `transport=...` for WsTransport("wss://…", token="…") and this #
    # same code drives a real robot through the control plane.           #
    # ------------------------------------------------------------------ #
    with FleetClient(transport=transport) as fleet:
        # 1) DISCOVERY
        print("Waiting for robots…")
        if not fleet.wait_for_robots([ROBOT_ID], timeout_s=2.0):
            raise SystemExit("robot never advertised — did the fake robot start?")
        print(f"  discovered: {fleet.robots()}")

        robot = fleet[ROBOT_ID]
        print(f"  capabilities: vendor={robot.capabilities.vendor} "
              f"model={robot.capabilities.model} "
              f"verbs={sorted(robot.capabilities.verb_names())}")

        # 2) REQUEST/REPLY — invoke returns the response `data` dict.
        print("\nInvoking robot.heartbeat …")
        print("  ->", robot.invoke("robot.heartbeat"))

        print("Invoking set_velocity(vx=0.2) …   # params are keyword args")
        print("  ->", robot.invoke("vendor.demo.bot.locomotion.set_velocity", vx=0.2))

        # 3) ERROR HANDLING — a refusal raises RobotResponseError with a code.
        print("\nInvoking set_velocity(vx=9.0)  (out of range) …")
        try:
            robot.invoke("vendor.demo.bot.locomotion.set_velocity", vx=9.0)
        except RobotResponseError as e:
            print(f"  refused: code={e.code!r} msg={e.msg!r}")

        # …and an unadvertised verb is caught client-side before it hits the wire.
        try:
            robot.invoke("vendor.demo.bot.does_not_exist")
        except VerbNotAdvertisedError as e:
            print(f"  client-side guard: {e}")

        # 4) STREAMING — subscribe_state yields telemetry as it arrives.
        print("\nStreaming state for ~1s …")
        for state in robot.subscribe_state(timeout_s=1.0):
            print("  state:", state)
            if state["seq"] >= 4:
                break

        # Safe-stop before leaving.
        print("\nInvoking robot.estop …")
        print("  ->", robot.invoke("robot.estop"))

    stop.set()
    pump.join(timeout=1.0)
    print("\nDone. Now point WsTransport at a real control plane and the code above is unchanged.")


if __name__ == "__main__":
    main()
