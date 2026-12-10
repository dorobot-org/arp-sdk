"""Loopback-only test service; synthetic clock/feedback. Never opens robot drivers."""
import asyncio
from contextlib import nullcontext
import os
import json
import signal
import sys
import tempfile
from pathlib import Path

ROOT=Path(__file__).resolve().parents[4]
sys.path.insert(0,str(ROOT/'services/robot-gateway/tests'))
from execution.test_coordinator import make_service, auth
from open_robot_sdk.testing import FakeClock
from robot_gateway.execution.store import TaskStore
from robot_gateway.authz import Principal, StaticTokenVerifier


async def main():
    from robot_gateway.execution.rpc import ExecutionRpc
    from robot_gateway.transports.zenoh import ZenohExecutionServer
    from robot_gateway.transports.ws import WsExecutionServer
    directory=os.environ.get("SDK_FIXTURE_DIRECTORY")
    with (nullcontext(directory) if directory else tempfile.TemporaryDirectory()) as tmp:
        clock=FakeClock(boot_id='test-boot',now_ns=0)
        with TaskStore(Path(tmp)/'tasks.sqlite',clock=clock,namespace_ttl_ns=2_000_000_000,history_ttl_ns=4_000_000_000,max_tasks=100) as store:
            c,p=make_service(store,clock)
            clock.advance_ns(20_000_000)
            await c.rearm(auth(),"r1","base",1,"fixture startup")
            rpc=ExecutionRpc(c,StaticTokenVerifier({'good':Principal('alice'),'other':Principal('bob')}))
            ws=await WsExecutionServer.start(rpc,host='127.0.0.1',port=0)
            z=await ZenohExecutionServer.start(rpc,listen='tcp/127.0.0.1:0')
            print(json.dumps(dict(ws=ws.url,zenoh=z.endpoint)),flush=True)
            done=asyncio.Event()
            for sig in (signal.SIGINT,signal.SIGTERM):asyncio.get_running_loop().add_signal_handler(sig,done.set)
            try:await done.wait()
            finally:
                await ws.close();await z.close();await c.drain()

if __name__=='__main__':asyncio.run(main())
