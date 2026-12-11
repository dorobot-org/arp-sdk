"""Deterministic loopback gateway fixture for Python vs Rust cross-language parity.

Starts a real ExecutionCoordinator + SQLite TaskStore exposed over both WebSocket
and Zenoh on ephemeral loopback ports. Uses a deterministic FakeProvider subclass
that:
  - keeps tasks with x < 5.0 running until cancelled/stopped (tests watch + cancel + wait_stopped)
  - auto-completes tasks with x >= 5.0 after 30 ms (tests wait_task -> succeeded)
  - confirms stationary stop evidence immediately on cancel/revoke (tests wait_stopped)

Never touches physical hardware or real robot drivers.
"""

from __future__ import annotations

import asyncio
import json
import os
import signal
import sys
import tempfile
from contextlib import nullcontext
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "services/robot-gateway/tests"))

from execution.fake_provider import FakeProvider  # noqa: E402
from execution.test_coordinator import auth, make_service  # noqa: E402
from open_robot_sdk.testing import FakeClock  # noqa: E402
from robot_gateway.authz import Principal, StaticTokenVerifier  # noqa: E402
from robot_gateway.execution.store import TaskStore  # noqa: E402


class ParityFakeProvider(FakeProvider):
    """Deterministic FakeProvider that drives completion and stop-evidence transitions."""

    def __init__(self, clock: FakeClock) -> None:
        super().__init__(clock)
        self.coordinator = None

    async def dispatch(self, record):
        result = await super().dispatch(record)
        if result.get("kind") == "accepted":
            goal = record["backend_goal_id"]
            motion = record.get("motion") or {}
            if float(motion.get("x", 0.0)) >= 5.0:
                asyncio.create_task(self._complete_soon(goal))
        return result

    async def _complete_soon(self, goal: str) -> None:
        await asyncio.sleep(0.03)
        if goal in self.goals and self.goals[goal]["phase"] == "running":
            self.clock.advance_ns(10_000_000)
            self.complete(goal)
            self.stationary()
            if self.coordinator is not None:
                await self.coordinator.poll()
                await self.coordinator.poll()

    async def cancel(self, goal, epoch):
        await super().cancel(goal, epoch)
        self.clock.advance_ns(10_000_000)
        self.stationary()
        if self.coordinator is not None:
            asyncio.create_task(self._poll_soon())

    async def revoke(self, resource, epoch):
        res = await super().revoke(resource, epoch)
        self.clock.advance_ns(10_000_000)
        self.stationary()
        if self.coordinator is not None:
            asyncio.create_task(self._poll_soon())
        return res

    async def _poll_soon(self) -> None:
        await asyncio.sleep(0.01)
        if self.coordinator is not None:
            await self.coordinator.poll()


async def main() -> None:
    from robot_gateway.execution.rpc import ExecutionRpc
    from robot_gateway.transports.ws import WsExecutionServer
    from robot_gateway.transports.zenoh import ZenohExecutionServer

    directory = os.environ.get("SDK_FIXTURE_DIRECTORY")
    with (nullcontext(directory) if directory else tempfile.TemporaryDirectory()) as tmp:
        clock = FakeClock(boot_id="parity-boot", now_ns=0)
        with TaskStore(
            Path(tmp) / "tasks.sqlite",
            clock=clock,
            namespace_ttl_ns=60_000_000_000,
            history_ttl_ns=120_000_000_000,
            max_tasks=200,
        ) as store:
            provider = ParityFakeProvider(clock)
            coordinator, _ = make_service(store, clock, provider=provider)
            provider.coordinator = coordinator
            clock.advance_ns(20_000_000)
            await coordinator.rearm(auth(), "r1", "base", 1, "parity fixture startup")
            rpc = ExecutionRpc(
                coordinator,
                StaticTokenVerifier({"good": Principal("alice"), "other": Principal("bob")}),
            )
            ws = await WsExecutionServer.start(rpc, host="127.0.0.1", port=0)
            z = await ZenohExecutionServer.start(rpc, listen="tcp/127.0.0.1:0")
            print(json.dumps({"ws": ws.url, "zenoh": z.endpoint}), flush=True)

            done = asyncio.Event()
            for sig in (signal.SIGINT, signal.SIGTERM):
                asyncio.get_running_loop().add_signal_handler(sig, done.set)
            try:
                await done.wait()
            finally:
                await ws.close()
                await z.close()
                await coordinator.drain()


if __name__ == "__main__":
    asyncio.run(main())
