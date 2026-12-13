# Robot Perception Pipeline Example

Demonstrates subscribing to robot state and perception streams via `arp_sdk`,
running timestamped 3D target detection, validating freshness against a latency
budget, and emitting structured detection records.

## Quickstart (clean `arp-sdk` environment)

```bash
pip install arp-sdk
python examples/perception_pipeline/run_perception.py
```

## Connecting to a live gateway

```bash
python examples/perception_pipeline/run_perception.py \
  --ws-url ws://127.0.0.1:9000/ws \
  --token "$ARP_TOKEN" \
  --robot-id g1-perception-01 \
  --frames 20 \
  --output perception_report.json
```

## What is verified
1. Robot discovery from advertised `capabilities` metadata.
2. Continuous state & sensor frame subscription with monotonic `capture_utc_ns`.
3. Per-frame 3D object detection (`target_id`, `label`, `confidence`, `pose_xyz`, `frame_id`).
4. Timestamp freshness validation (`<= max_age_ms`) and JSON report export.
