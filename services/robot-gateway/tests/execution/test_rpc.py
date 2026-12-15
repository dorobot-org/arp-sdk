"""Authorization and routing at the shared wire boundary."""
import asyncio
import json
import pytest
from open_robot_sdk import _native
from robot_gateway.authz import Principal, StaticTokenVerifier
from .test_coordinator import setup, auth


def request(op, params=None, robot='r1', **extra):
    return _native.encode_model('Request',dict(schema='robot-exec/1',call_id='test',robot_id=robot,
        operation=dict(op=op,params=params or {}),**extra))


def test_forged_principal_rejected(store,clock):
    async def run():
        from robot_gateway.execution.rpc import ExecutionRpc
        c,p,s=await setup(store,clock)
        rpc=ExecutionRpc(c,StaticTokenVerifier({'good':Principal('alice'),'other':Principal('bob')}))
        raw=json.loads(request('describe'));raw['principal']='alice'
        with pytest.raises(Exception):await rpc.handle_bytes('other',json.dumps(raw).encode(),route_robot='r1')
        denied=json.loads(await rpc.handle_bytes('other',request('describe'),route_robot='r1'))
        assert denied['outcome']['status']=='error'
        discovered=json.loads(await rpc.handle_bytes('other',request('discover',robot=None),route_robot=None))
        assert discovered['outcome']['value']==[]
    asyncio.run(run())


def test_wrong_robot_route_rejected(store,clock):
    async def run():
        from robot_gateway.execution.rpc import ExecutionRpc
        c,p,s=await setup(store,clock)
        rpc=ExecutionRpc(c,StaticTokenVerifier({'good':Principal('alice')}))
        reply=json.loads(await rpc.handle_bytes('good',request('describe'),route_robot='different'))
        assert reply['outcome']['error']['code']=='ROUTE_MISMATCH'
        # Owned session IDs must not bypass robot or resource routing either.
        for op,params in [('get_session',dict(session_id=s['session_id'])),
                          ('claim',dict(session_id=s['session_id'],resource='arm'))]:
            reply=json.loads(await rpc.handle_bytes('good',request(op,params,robot='different' if op=='get_session' else 'r1'),route_robot='different' if op=='get_session' else 'r1'))
            assert reply['outcome']['status']=='error'
    asyncio.run(run())


def test_rpc_public_task_and_session_operations(store,clock,motion):
    async def run():
        from robot_gateway.execution.rpc import ExecutionRpc
        c,p,s=await setup(store,clock)
        rpc=ExecutionRpc(c,StaticTokenVerifier({'good':Principal('alice')}))
        async def call(op,params=None):
            return json.loads(await rpc.handle_bytes('good',request(op,params),route_robot='r1'))['outcome']
        params=dict(session_id=s['session_id'],control_epoch=s['control_epoch'],request_id=dict(namespace_id=s['namespace_id'],sequence=1),definition_version='1',resource='base',motion=motion)
        accepted=await call('submit_move_to',params)
        assert accepted['value']['kind']=='accepted'
        await c.drain()
        task=accepted['value']['value']
        snap=await call('get_task',dict(task_id=task['task_id']))
        assert snap['value']['phase']=='running'
        replay=await call('lookup_submission',dict(request_id=params['request_id']))
        assert replay==accepted
        stopped=await call('stop',dict(resource='base',stop_request_id=s['namespace_id']+':stop'))
        assert stopped['value']['robot_id']=='r1'
        released=await call('release_session',dict(session_id=s['session_id']))
        assert released['value']['released']
        assert p.executions==1
    asyncio.run(run())


def test_watch_gap_recovers(store,clock,motion):
    async def run():
        from robot_gateway.execution.rpc import ExecutionRpc
        from .test_coordinator import submit
        c,p,s=await setup(store,clock)
        rpc=ExecutionRpc(c,StaticTokenVerifier({'good':Principal('alice')}))
        task=(await submit(c,s,motion))['value'];await c.drain()
        cursor=dict(service_epoch='old-service',event_seq=0)
        response=json.loads(await rpc.handle_bytes('good',request('watch_task',dict(task_id=task['task_id'],cursor=cursor)),route_robot='r1',events=True))
        events=response['outcome']['value']
        assert [e['kind'] for e in events]==['gap','task']
        assert events[-1]['value']['phase']=='running'
    asyncio.run(run())


def test_ws_and_zenoh_same_submission_outcome(store,clock,motion):
    async def run():
        from websockets.asyncio.client import connect
        from robot_gateway.execution.rpc import ExecutionRpc
        from robot_gateway.transports.ws import WsExecutionServer
        from robot_gateway.transports.zenoh import ZenohExecutionServer
        import zenoh
        c,p,s=await setup(store,clock)
        rpc=ExecutionRpc(c,StaticTokenVerifier({'good':Principal('alice'),'other':Principal('bob')}))
        ws=await WsExecutionServer.start(rpc,host='127.0.0.1',port=0)
        z=await ZenohExecutionServer.start(rpc,listen='tcp/127.0.0.1:0')
        config=zenoh.Config()
        config.insert_json5('mode','"client"');config.insert_json5('connect/endpoints',json.dumps([z.endpoint]))
        config.insert_json5('scouting/multicast/enabled','false')
        session=await asyncio.to_thread(zenoh.open,config)
        async def zcall(raw,route='r1',token='good',suffix='rpc'):
            def send():
                replies=list(session.get(f'robot-exec/v1/{route}/{suffix}',payload=raw,attachment=token,timeout=2.0))
                assert len(replies)==1
                assert replies[0].ok is not None
                return json.loads(replies[0].ok.payload.to_bytes())
            return await asyncio.to_thread(send)
        try:
            from websockets.exceptions import ConnectionClosed
            forged=json.loads(request('describe'));forged['principal']='alice'
            async with connect(ws.url,additional_headers={'Authorization':'Bearer good'}) as conn:
                await conn.send(json.dumps(forged))
                with pytest.raises(ConnectionClosed):await conn.recv()
            assert p.executions==0
            raw=request('submit_move_to',dict(session_id=s['session_id'],control_epoch=s['control_epoch'],request_id=dict(namespace_id=s['namespace_id'],sequence=1),definition_version='1',resource='base',motion=motion))
            async with connect(ws.url,additional_headers={'Authorization':'Bearer good'}) as conn:
                await conn.send(raw.decode());first=json.loads(await conn.recv())
            second=await zcall(raw)
            assert first==second
            await c.drain();assert p.executions==1
            assert (await zcall(request('describe'),route='wrong'))['outcome']['error']['code']=='ROUTE_MISMATCH'
            assert (await zcall(request('describe'),token='other'))['outcome']['status']=='error'
            assert (await zcall(raw,suffix='events'))['outcome']['status']=='error'
            task=first['outcome']['value']['value']
            denied=await zcall(request('get_task',dict(task_id=task['task_id'])),token='other')
            assert denied['outcome']['status']=='error'
        finally:
            await asyncio.to_thread(session.close);await ws.close();await z.close()
    asyncio.run(run())


def test_native_binding_network_transports(store,clock):
    async def run():
        from open_robot_sdk import Client
        from open_robot_sdk.transports import WsTransport, ZenohTransport
        from robot_gateway.execution.rpc import ExecutionRpc
        from robot_gateway.transports.ws import WsExecutionServer
        from robot_gateway.transports.zenoh import ZenohExecutionServer
        c,p,s=await setup(store,clock)
        rpc=ExecutionRpc(c,StaticTokenVerifier({'good':Principal('alice')}))
        ws=await WsExecutionServer.start(rpc,host='127.0.0.1',port=0)
        z=await ZenohExecutionServer.start(rpc,listen='tcp/127.0.0.1:0')
        try:
            for transport in (WsTransport(ws.url,'good'),ZenohTransport(z.endpoint,'good')):
                client=Client(transport=transport)
                assert (await client.asyncio.describe('r1'))['robot_id']=='r1'
                stream=client.subscribe_state('r1')
                event=await asyncio.wait_for(anext(stream),3)
                assert event['kind']=='state'
                stream.close()
                assert (await client.asyncio.close())['local_closed']
        finally:await ws.close();await z.close()
    asyncio.run(run())


def test_disconnect_no_motion_resubmit(store,clock,motion):
    async def run():
        from websockets.asyncio.server import serve
        from open_robot_sdk import Client
        from open_robot_sdk.handles import Session
        from open_robot_sdk.transports import WsTransport
        from robot_gateway.execution.rpc import ExecutionRpc
        from robot_gateway.transports.ws import handle_message
        c,p,s=await setup(store,clock)
        rpc=ExecutionRpc(c,StaticTokenVerifier({'good':Principal('alice')}))
        submissions=0
        async def connection(socket):
            nonlocal submissions
            raw=await socket.recv()
            result=await handle_message(rpc,'good',raw)
            if json.loads(raw)['operation']['op']=='submit_move_to':
                submissions+=1
                await c.drain()
                await socket.close();return # durable accept, then lose reply
            await socket.send(result.decode())
        async with serve(connection,'127.0.0.1',0) as server:
            url=f'ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/execution/v1'
            client=Client(transport=WsTransport(url,'good'))
            rid=dict(namespace_id=s['namespace_id'],sequence=1)
            result=await client.asyncio.submit_move_to(Session(**s),rid,'1',motion)
            assert result==dict(kind='unknown',value=rid)
            assert (await client.asyncio.lookup_submission('r1',rid))['kind']=='accepted'
            assert submissions==1 and p.executions==1
            await client.asyncio.close()
    asyncio.run(run())


def test_execution_asgi_mount_has_no_legacy_motion_route(store,clock):
    async def run():
        from robot_gateway.app import build_execution_rpc
        from ws_adapter.app import build_execution_app
        from starlette.testclient import TestClient
        c,p,s=await setup(store,clock)
        rpc=build_execution_rpc(c,verifier=StaticTokenVerifier({'good':Principal('alice')}))
        def connect():
            with TestClient(build_execution_app(rpc)) as client:
                with client.websocket_connect('/execution/v1',headers={'Authorization':'Bearer good'}) as ws:
                    ws.send_text(request('describe').decode())
                    assert ws.receive_json()['outcome']['value']['robot_id']=='r1'
                with pytest.raises(Exception):
                    with client.websocket_connect('/ws',headers={'Authorization':'Bearer good'}):pass
                with pytest.raises(Exception):
                    with client.websocket_connect('/execution/v1',headers={'Authorization':'Bearer invalid'}):pass
        await asyncio.to_thread(connect)
    asyncio.run(run())


def test_should_expire_disconnected_claim_when_ws_owns_supervision(store, clock):
    from starlette.testclient import TestClient
    from robot_gateway.execution.rpc import ExecutionRpc
    from ws_adapter.app import build_execution_app
    from .test_coordinator import make_service

    # Given: a standalone WS authority with a simulated backend and no external poll loop.
    c, provider = make_service(store, clock)
    rpc = ExecutionRpc(c, StaticTokenVerifier({"good": Principal("alice")}))
    clock.advance_ns(20_000_000)
    app = build_execution_app(rpc, supervise_period_s=0.005)
    with TestClient(app) as client:
        assert ("revoke", 1) in provider.calls  # recovery before service
        client.portal.call(clock.advance_ns, 20_000_000)
        with client.websocket_connect("/execution/v1", headers={"Authorization": "Bearer good"}) as ws:
            ws.send_bytes(request("rearm", dict(resource="base", expected_epoch=1, reason="startup")))
            assert ws.receive_json()["outcome"]["status"] == "ok"
            ws.send_bytes(request("open_session", dict(resource="base")))
            session_id = ws.receive_json()["outcome"]["value"]["session_id"]
            ws.send_bytes(request("claim", dict(resource="base", session_id=session_id)))
            assert ws.receive_json()["outcome"]["value"]["claimed"]

        # When: the logical lease expires after the client disconnects, with no further RPC.
        async def wait_for_revoke():
            assert c.sessions.resource("r1", "base").owner == session_id
            clock.advance_ns(c.sessions.session_timeout_ns)
            async with asyncio.timeout(2):
                while ("revoke", 2) not in provider.calls:
                    await asyncio.sleep(0.005)
            assert c.sessions.resource("r1", "base").owner is None

        # Then: the supervisor withdraws the claim and propagates a revoke.
        client.portal.call(wait_for_revoke)


def test_reserved_discovery_robot_rejected(store,clock):
    async def run():
        from robot_gateway.execution.rpc import ExecutionRpc
        c,p,s=await setup(store,clock)
        c.definitions['_discovery']=c.definitions['r1']
        with pytest.raises(ValueError,match='reserved'):
            ExecutionRpc(c,StaticTokenVerifier({}))
    asyncio.run(run())


def test_zenoh_lost_reply_is_unknown_without_resubmit(store,clock,motion):
    async def run():
        from open_robot_sdk import Client
        from open_robot_sdk.handles import Session
        from open_robot_sdk.transports import ZenohTransport
        from robot_gateway.execution.rpc import ExecutionRpc
        from robot_gateway.transports.zenoh import ZenohExecutionServer
        c,p,s=await setup(store,clock)
        submissions=0
        class LostReplyRpc(ExecutionRpc):
            async def handle_bytes(self,token,raw,**kwargs):
                nonlocal submissions
                result=await super().handle_bytes(token,raw,**kwargs)
                if json.loads(raw)['operation']['op']=='submit_move_to':
                    submissions+=1
                    await c.drain()
                    raise ConnectionError('injected reply loss after acceptance')
                return result
        rpc=LostReplyRpc(c,StaticTokenVerifier({'good':Principal('alice')}))
        z=await ZenohExecutionServer.start(rpc,listen='tcp/127.0.0.1:0')
        try:
            client=Client(transport=ZenohTransport(z.endpoint,'good'))
            rid=dict(namespace_id=s['namespace_id'],sequence=1)
            assert await client.asyncio.submit_move_to(Session(**s),rid,'1',motion)==dict(kind='unknown',value=rid)
            assert (await client.asyncio.lookup_submission('r1',rid))['kind']=='accepted'
            assert submissions==1 and p.executions==1
            await client.asyncio.close()
        finally:await z.close()
    asyncio.run(run())
