"""Authenticated query/reply, including cursor-based event reads.

No unauthenticated pub/sub topic broadcasts private task state. Callbacks bridge
onto the gateway event loop, bounded before allocating tasks. No robot router is
selected implicitly; multicast scouting is disabled.
"""
import asyncio
import json
import socket
import threading
import zenoh

# Key space per schema: robot-exec/{v1,v2}/{robot_id|_discovery}/{rpc|events}.
VERSIONS = {'v1':'robot-exec/1','v2':'robot-exec/2'}


class ZenohExecutionServer:
    @classmethod
    async def start(cls,rpc,*,listen):
        self=cls()
        if listen=='tcp/127.0.0.1:0':
            # zenoh-python 1.8 doesn't expose bound listener locators. Test-only
            # ephemeral selection; bind races fail, never fall back to a router.
            with socket.socket() as probe:
                probe.bind(('127.0.0.1',0));listen=f'tcp/127.0.0.1:{probe.getsockname()[1]}'
        config=zenoh.Config()
        config.insert_json5('mode','"peer"')
        config.insert_json5('listen/endpoints',json.dumps([listen]))
        config.insert_json5('connect/endpoints','[]')
        config.insert_json5('scouting/multicast/enabled','false')
        config.insert_json5('scouting/gossip/enabled','false')
        self.session=await asyncio.to_thread(zenoh.open,config)
        self.endpoint=listen
        self.closed=False
        self.pending=set()
        slots=threading.BoundedSemaphore(64)
        loop=asyncio.get_running_loop()
        async def answer(query,key,robot,events,raw,token,schema):
            try:
                result=await rpc.handle_bytes(token,raw,route_robot=robot,events=events,schema=schema)
                query.reply(key,result)
            except Exception:
                query.reply_err('invalid request or unauthorized')
            finally:slots.release()
        def schedule(*args):
            if self.closed:slots.release();return
            task=asyncio.create_task(answer(*args));self.pending.add(task)
            task.add_done_callback(self.pending.discard)
        def receive(query):
            key=str(query.key_expr);parts=key.split('/')
            if self.closed or len(parts)!=4 or parts[0]!='robot-exec' or parts[1] not in VERSIONS or parts[3] not in ('rpc','events'):
                query.reply_err('invalid route');return
            raw=query.payload.to_bytes() if query.payload else b''
            token=query.attachment.to_bytes() if query.attachment else b''
            if len(raw)>1024*1024 or len(token)>8192 or not slots.acquire(blocking=False):
                query.reply_err('request bound exceeded');return
            try:
                token=token.decode('utf-8')
                # _discovery is a reserved route, never a RobotId route.
                robot=None if parts[2]=='_discovery' else parts[2]
                loop.call_soon_threadsafe(schedule,query,key,robot,parts[3]=='events',raw,token,VERSIONS[parts[1]])
            except Exception:
                slots.release();query.reply_err('invalid request')
        self.queryables=[self.session.declare_queryable(f'robot-exec/{version}/*/*',receive,complete=True)
                         for version in VERSIONS]
        return self

    async def close(self):
        self.closed=True
        for queryable in self.queryables:queryable.undeclare()
        for task in list(self.pending):task.cancel()
        await asyncio.gather(*self.pending,return_exceptions=True)
        await asyncio.to_thread(self.session.close)
