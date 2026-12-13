# Multi-Robot Collaboration Example (2 Independent Processes)

Demonstrates a cross-process / cross-host two-robot collaborative workflow using `arp_sdk`:
- **Process A — Scout Robot (`tracer-mini-01`)**: patrols waypoints, detects target parcel coordinates (`world_xyz`) with hardware timestamps, and dispatches a structured handoff mission over TCP/HTTP to the Manipulator node.
- **Process B — Manipulator Robot (`rebot-b601-01`)**: runs as an independent OS process with its own `arp_sdk` controller, validates workspace limits, claims control, executes closed-loop approach → grasp → place at the shared coordinates, and returns a signed execution receipt to the Scout.

## Mode 1: Two-Terminal Deployment (Cross-Host / Cross-Process)

**Terminal 1 (Manipulator Node — Machine B / Process B):**
```bash
python examples/multi_robot_collab/run_collab.py --role manipulator --host 0.0.0.0 --port 19100
```

**Terminal 2 (Scout Node — Machine A / Process A):**
```bash
python examples/multi_robot_collab/run_collab.py --role scout --peer-url http://127.0.0.1:19100 --output collab_result.json
```

## Mode 2: Single-Command Two-Process Demo

Spawns both independent OS subprocesses automatically and archives the full cross-process collaboration log (with both PIDs, handoff payload, trajectory, and receipt):

```bash
python examples/multi_robot_collab/run_collab.py --all-in-one --output collab_result.json
```
