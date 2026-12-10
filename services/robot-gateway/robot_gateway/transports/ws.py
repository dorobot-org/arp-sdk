"""Bounded, authenticated WebSocket messages; sessions outlive individual sockets."""
from http import HTTPStatus
from open_robot_sdk import _native
from websockets.asyncio.server import serve

# Each path serves one schema; a frame of the other schema closes the connection like any invalid frame.
PATHS = {'/execution/v1':'robot-exec/1','/execution/v2':'robot-exec/2'}


async def handle_message(rpc, token, raw, schema='robot-exec/1'):
    if not isinstance(raw,(str,bytes)):raise ValueError('text or binary JSON required')
    if isinstance(raw,bytes):raw=raw.decode('utf-8')
    request=(_native.validate_request if schema=='robot-exec/1' else _native.validate_request_v2)(raw)
    return await rpc.handle(rpc.authenticate(token),request,route_robot=request['robot_id'],
                            events=request['operation']['op'] in ('watch_task','subscribe_state'),schema=schema)


class WsExecutionServer:
    @classmethod
    async def start(cls,rpc,*,host,port):
        self=cls()
        async def authenticate(connection,request):
            if request.path not in PATHS:return connection.respond(HTTPStatus.NOT_FOUND,'unknown endpoint')
            try:
                header=request.headers.get('Authorization','')
                if not header.startswith('Bearer ') or len(header)>8192:raise ValueError('invalid bearer')
                rpc.authenticate(header[7:])
            except Exception:return connection.respond(HTTPStatus.UNAUTHORIZED,'authentication required')
        async def connection(socket):
            token=socket.request.headers['Authorization'][7:]
            schema=PATHS[socket.request.path]
            try:
                async for raw in socket:
                    await socket.send((await handle_message(rpc,token,raw,schema)).decode())
            except Exception:
                await socket.close(code=1008,reason='invalid request or unavailable service')
        self.server=await serve(connection,host,port,process_request=authenticate,max_size=1024*1024,max_queue=8,close_timeout=1)
        self.url=f'ws://{host}:{self.server.sockets[0].getsockname()[1]}/execution/v1'
        self.url_v2=self.url[:-len('/execution/v1')]+'/execution/v2'
        return self

    async def close(self):
        self.server.close();await self.server.wait_closed()
