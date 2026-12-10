"""Announce one robot until killed. Entry point for the two-process tier.

Run as ``python -m arp_sdk.discovery._announce_main <robot_id> [host_id]``.
Prints one line to stdout once the announcement is live, so a parent can wait
for readiness instead of sleeping and hoping.
"""

from __future__ import annotations

import os
import signal
import sys
import threading

from arp_sdk.discovery.announcer import Announcer
from arp_sdk.discovery.descriptors import PresenceDescriptor


def main(argv: list[str]) -> int:
    robot_id = argv[1] if len(argv) > 1 else "sim-001"
    host_id = argv[2] if len(argv) > 2 else "board-a"
    boot_id = argv[3] if len(argv) > 3 else None

    presence = PresenceDescriptor(robot_id=robot_id, host_id=host_id)
    if boot_id:
        presence.boot_id = boot_id

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())

    announcer = Announcer(presence)
    announcer.start()
    print(f"ready {robot_id} {presence.boot_id}", flush=True)
    stop.wait()
    announcer.close()
    # Leave immediately once the tokens are undeclared. zenoh's session
    # teardown can block past any reasonable terminate() grace period, and a
    # parent that has to SIGKILL its announcer cannot tell an orderly departure
    # from a crash -- which is the very signal liveliness carries.
    sys.stdout.flush()
    os._exit(0)


if __name__ == "__main__":
    raise SystemExit(main(sys.argv))
