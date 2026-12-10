"""Public native SDK operations in a separate process. Never writes service state."""
import argparse
import asyncio
import json
from pathlib import Path
import sys
from urllib.parse import urlparse
from open_robot_sdk import Client,TaskHandle,StopHandle
from open_robot_sdk.transports import WsTransport


class NativeCases:
    def __init__(self,config):
        url=urlparse(config['url'])
        if config.get('verified') is not True or url.scheme!='ws' or url.hostname!='127.0.0.1' or url.port in (None,6013,9998,9999) or url.path!='/execution/v1':raise ValueError('verified isolated WS required')
        self.config=config;self.client=Client(transport=WsTransport(config['url'],config['token']),request_timeout_s=3.,poll_interval_s=.05)
        self.robot=config['robot_id'];self.resource='base';self.session=None;self.requests={};self.tasks={};self.stops={};self.sequence=0
    async def command(self,command):
        op=command['op'];c=self.client.asyncio
        if op=='describe':return await c.describe(self.robot)
        if op=='read_state':return await c.read_state(self.robot)
        if op=='rearm':return await c.rearm(self.robot,self.resource,int(command['expected_epoch']),'P4A simulated recovery')
        if op=='open':
            self.session=await c.claim(await c.open_session(self.robot,self.resource));self.sequence=0
            return self.session._wire()  # native core owns automatic heartbeats
        if op=='open_unclaimed':
            # Stop-only caller: a stop ID needs a namespace issued by the running
            # gateway, and a latched resource (e.g. after restart) cannot be claimed.
            return (await c.open_session(self.robot,self.resource))._wire()
        if op=='submit':
            if self.session is None:raise ValueError('claimed session required')
            self.sequence+=1;request=dict(namespace_id=self.session.namespace_id,sequence=self.sequence);self.requests[str(self.sequence)]=request
            result=await c.submit_move_to(self.session,request,self.config['definition_version'],command['motion'])
            if result['kind']=='accepted':self.tasks[result['value']['task_id']]=TaskHandle(**result['value'])
            return dict(request_id=request,submission=result)
        if op=='lookup':
            request=command.get('request_id') or self.requests[str(command['sequence'])]
            result=await c.lookup_submission(self.robot,request)
            if result['kind']=='accepted':self.tasks[result['value']['task_id']]=TaskHandle(**result['value'])
            return dict(request_id=request,submission=result)
        if op=='task':return await c.get_task(self.tasks[command['task_id']])
        if op=='wait_task':return await c.wait_task(self.tasks[command['task_id']],timeout_s=command['timeout_s'])
        if op=='cancel':return await c.request_cancel(self.tasks[command['task_id']],command['request_id'])
        if op=='stop':
            handle=await c.stop(self.robot,self.resource,command['request_id']);self.stops[handle.stop_request_id]=handle;return handle._wire()
        if op=='stopped':
            handle=self.tasks[command['task_id']] if 'task_id' in command else self.stops[command['request_id']]
            return await c.wait_stopped(handle,timeout_s=command['timeout_s'])
        if op=='release':return await c.release_session(self.session)
        if op=='close':return await c.close()
        raise ValueError('unsupported public operation')


async def main(config):
    cases=NativeCases(config);reader=asyncio.StreamReader();protocol=asyncio.StreamReaderProtocol(reader)
    await asyncio.get_running_loop().connect_read_pipe(lambda:protocol,sys.stdin)
    try:
        while line:=await reader.readline():
            call=json.loads(line)
            try:reply=dict(id=call['id'],ok=True,value=await cases.command(call))
            except Exception as error:reply=dict(id=call.get('id'),ok=False,error=dict(code=getattr(error,'code',type(error).__name__),submission=getattr(error,'submission',None)))
            print(json.dumps(reply,allow_nan=False),flush=True)
            if call.get('op')=='close':return
    finally:await cases.client.asyncio.close()

if __name__=='__main__':
    parser=argparse.ArgumentParser();parser.add_argument('--config',required=True);args=parser.parse_args();asyncio.run(main(json.loads(Path(args.config).read_text())))
