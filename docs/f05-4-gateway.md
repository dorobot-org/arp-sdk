# Execution authority and motion quotas

The [execution gateway](../services/robot-gateway) manages authenticated sessions, claims and task deduplication. [PR #4](https://github.com/dorobot-org/arp-sdk/pull/4) covers vendor tools and [PR #9](https://github.com/dorobot-org/arp-sdk/pull/9) adds VLA execution. The settings below apply to execution RPCs. The SDK can also be used without running a gateway.

## Run one authority per robot

| Deployment | Lifecycle owner |
|---|---|
| [MCP host](../services/mcp-adapter/README.md) | The host runs recovery, supervision and shutdown. |
| Standalone WebSocket | Use `ws_adapter.build_app(rpc=rpc, supervise_period_s=period)` with a positive finite period, ASGI lifespan and a single asyncio worker. The caller closes the store. |
| WebSocket on a supervised RPC | Use `ws_adapter.build_app(rpc=rpc)`. The existing host owns the lifecycle. |

Select the supervision period against the shortest lease and the required response time. The standalone app waits for recovery before accepting traffic. If supervision or reconciliation exits, the app stops accepting frames and invalidates its sessions. A process crash still requires independent expiry checks at the executor. Sharing a database between separate issuing authorities cannot provide mutual exclusion.

## Configure accepted motion rates

This example is for simulation. Add the object to the gateway settings. Omit `motion_rate_limits` to keep the existing behavior.

```json
{
  "motion_rate_limits": {
    "max_rps_per_principal": 10,
    "principal_burst": 4,
    "max_rps_per_robot": 20,
    "robot_burst": 6
  }
}
```

Each new v1 or v2 motion consumes one token for its authenticated principal across robots and one for its physical robot across principals and resources. Buckets start full and refill at the configured rates. Deduplication precedes charging. Retries return the original task and rejected requests consume no tokens. Exhaustion returns `RATE_LIMITED`. Heartbeat, stop, release and query remain available. Vendor tool quotas are independent.

By default the task store persists both balances through a process restart on the same boot. WebSocket and MCP share them when they use one execution authority.

### Optional same-host ledger

Set `motion_rate_limits.shared_directory` to an absolute private local directory owned by the service account or root. Use trusted parents and mode 0700. All participants must agree on the account, limits, canonical robot IDs, principal mapping, boot ID and monotonic clock. Share only `motion-quotas.sqlite3` (0600). Keep the task store private.

The ledger uses `buckets_v1(key TEXT PRIMARY KEY, balance REAL, stamp INTEGER, boot TEXT)`. The key is the SHA-256 hex digest of UTF-8 compact JSON `[scope,owner]` with Python's default ASCII escaping. Scope is `robot` with the robot ID, or `principal` with the compact JSON **string** encoding `[tenant,subject]`. Use JSON null for an absent tenant. Stamp is monotonic nanoseconds. A different boot starts a fresh bucket.

The gateway attaches the ledger only during admission. A busy ledger rejects new admission with `STORE_UNAVAILABLE`. Stop and supervision do not depend on a ledger lock. Normal transaction rollback covers both buckets and task admission. With SQLite WAL a sudden host failure can interrupt a commit across files. Reconcile outstanding tasks before resuming. A quota balance cannot establish task completion or control ownership.

## Software verification

- [Motion limits](../services/robot-gateway/tests/execution/test_motion_rate_limits.py) cover retries, conflicts, refill, rollback, restarts and ledger contention.
- [Lifecycle tests](../services/ws-adapter/tests/test_execution_lifecycle.py) cover standalone and shared supervision. The [RPC suite](../services/robot-gateway/tests/execution/test_rpc.py) exercises expiry on a live application.
- [VLA tests](../services/robot-gateway/tests/execution/test_vla_policy.py) check the active task, epoch, lease and deadline after inference and before applying output.
- The [common verbs suite](../packages/arp-sdk/arp_sdk/conformance/suites/common_verbs.py) uses explicit session claims when a transport supplies `control_session(principal)`. The holder must be able to issue a command and a competing principal must be refused.

These checks use simulated backends. Deployment assumptions and reporting instructions are in [SECURITY.md](../SECURITY.md).
