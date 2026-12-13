# ARP SDK Examples

Three end-to-end reference projects demonstrating `arp-sdk` across perception,
closed-loop motion control, and multi-robot collaboration:

| Example | Directory | Highlights |
| :--- | :--- | :--- |
| **1. Robot Perception Pipeline** | [`perception_pipeline/`](perception_pipeline/) | Robot discovery, RGB-D/LiDAR state subscription, 3D target detection with `capture_utc_ns` freshness verification |
| **2. Closed-Loop Motion Control** | [`motion_closed_loop/`](motion_closed_loop/) | Safety velocity bounds rejection, multi-waypoint closed-loop convergence (`<= 0.02 m`), safe E-stop; supports live `robot-exec/1` WS gateway |
| **3. Multi-Robot Collaboration** | [`multi_robot_collab/`](multi_robot_collab/) | Two independent OS processes (`tracer-mini-01` scout + `rebot-b601-01` manipulator) exchanging target pose over TCP/HTTP and verifying closed-loop pick-and-place |

## Running All Three Examples

```bash
pip install arp-sdk
python examples/perception_pipeline/run_perception.py
python examples/motion_closed_loop/run_motion_loop.py
python examples/multi_robot_collab/run_collab.py --all-in-one
```

## Automated Verification

```bash
pytest examples/tests/test_three_examples.py -v
```
