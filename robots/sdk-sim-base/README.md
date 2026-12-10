# SDK navigation software fixture

`execution.yaml` is the gateway provider configuration, not a hardware profile.
The matching Dora graph is in a Dora Nav checkout
([dora-rs/dora-nav](https://github.com/dora-rs/dora-nav)), under `tests/sdk_execution/`.
Its `profile.yaml` supplies synthetic gate limits. The runtime harness substitutes
an isolated UDP port and injects the private credential through `SDK_SIM_NAV_TOKEN`.
Never reuse these limits or the fixture token on a robot.

`build_nav_execution` combines profiles with a supplied durable store, policy,
clock, session deadlines, renewal period, and recovery limits. It doesn't arm or
move anything. Run `recover()` before exposing ExecutionRpc, and run `poll()` on
a bounded supervision cadence. Stop serving when that supervision loop fails.
The Nav gate enforces lease expiry independently of gateway progress.

Only map-frame `move_to`, state observation and controlled stop are advertised.
There is no arm/grasp capability or hardware emergency-stop claim. The provider
binds a fixed Nav backend instance and rejects restart/clock/source mismatches.
Native source timestamps survive translation; receipt time is never substituted.
Static discovery describes configured support. `read_state` validates current
availability, and motion admission repeats that validation.

Reset reserves the next epoch durably while still latched. Only the corresponding
Nav acknowledgement, with no newer stop, clears that latch. Reply loss keeps the
new epoch fenced and requires reconciliation and another explicit reset. A
reset doesn't restore old tasks. All private requests carry `_backend_instance`.

Current runtime validation uses actual nav_command, goal_resume and cmd_gate,
a deliberately persistent test tracker, and synthetic feedback. The cross-process runner also exercises the actual A* planner and RPP
controller, with the same synthetic source-stamped chassis. Neither proves a hardware driver's hidden
command queue is drained: hardware admission requires queue/watchdog and feedback
evidence separately.
