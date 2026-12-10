import subprocess
import sys
from pathlib import Path

ROOT=Path(__file__).resolve().parents[4]


def test_native_api_types_and_invalid_handle_are_checked(tmp_path):
    good=tmp_path/'good.py'
    good.write_text('''from arp_sdk import Client, TaskHandle, StopHandle
from arp_sdk.transports import WsTransport
client = Client(transport=WsTransport("ws://localhost:9999/execution/v1", "test"))
handle = TaskHandle(robot_id="r1", task_id="task1", service_epoch="s1")
async def example() -> None:
    await client.asyncio.get_task(handle)
    stop: StopHandle = await client.asyncio.stop("r1", "base", "stop1")
    await client.asyncio.wait_stopped(stop, timeout_s=1.0)
client.get_task(handle)
''')
    args=[sys.executable,'-m','mypy','--follow-imports=silent','--no-incremental',str(good)]
    result=subprocess.run(args,text=True,capture_output=True,timeout=60)
    assert result.returncode==0,result.stdout+result.stderr
    good.write_text(good.read_text()+'client.get_task("wrong handle")\n')
    result=subprocess.run(args,text=True,capture_output=True,timeout=60)
    assert result.returncode!=0 and 'incompatible type' in result.stdout,result.stdout+result.stderr
