# Closed-Loop Motion Control Example

Demonstrates a complete closed-loop motion control workflow using `arp_sdk`:
1. Robot discovery & capability verification.
2. Control lease / heartbeat & safety bounds enforcement (out-of-range velocity rejected).
3. Multi-waypoint closed-loop feedback control (`read state → compute error → command velocity → verify convergence <= tolerance`).
4. Safe stop & clean session release, with full trajectory & error trace output.

## Quickstart (clean `arp-sdk` environment)

```bash
pip install arp-sdk
python examples/motion_closed_loop/run_motion_loop.py
```

## Live ARP 0.2 Execution Gateway mode (`robot-exec/1`)

```bash
python examples/motion_closed_loop/run_motion_loop.py \
  --execution-url ws://127.0.0.1:9000/execution/v1 \
  --token "$ARP_TOKEN" \
  --robot-id r1
```
