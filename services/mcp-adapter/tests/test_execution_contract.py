"""New MCP surface shares the same authority as a native SDK client."""
import asyncio
import json
from pathlib import Path
import sys
import pytest

ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0,str(ROOT/'services/robot-gateway/tests'))


def test_public_errors_import():
    from open_robot_sdk.errors import RobotNotFoundError,FleetError,SdkError
    from open_robot_sdk.fleet._errors import RobotNotFoundError as Historical
    assert RobotNotFoundError is Historical and issubclass(RobotNotFoundError,FleetError)
    assert issubclass(SdkError,Exception)


def test_mcp_and_sdk_share_task_authority(tmp_path):
    from mcp_adapter.connection import ExecutionConnection
    from execution.test_coordinator import make_service,auth
    from open_robot_sdk import Client,_native
    from open_robot_sdk.testing import FakeClock
    from open_robot_sdk.transports import WsTransport
    from robot_gateway.execution.store import TaskStore
    from robot_gateway.execution.rpc import ExecutionRpc
    from robot_gateway.transports.ws import WsExecutionServer
    from robot_gateway.authz import Principal,StaticTokenVerifier
    from robot_gateway.policy import Grant,Policy
    async def run():
        clock=FakeClock(boot_id='test-boot',now_ns=20_000_000)
        with TaskStore(tmp_path/'store.sqlite',clock=clock,namespace_ttl_ns=2_000_000_000,history_ttl_ns=4_000_000_000,max_tasks=100) as store:
            c,p=make_service(store,clock)
            c.sessions.policy=Policy([Grant('alice','r1',verb_allow=('execution.*',)),Grant('guest','r1',verb_allow=('execution.read',))])
            await c.rearm(auth(),'r1','base',1,'test')
            observation=dict(source_id='sim-camera',sample_id='real-fixture-frame',source_timestamp=dict(value_ns=20_000_000,clock_domain='test-boot',uncertainty_ns=0),max_age_ns=100_000_000)
            async def source(ref):return observation
            c.observation_source=source
            rpc=ExecutionRpc(c,StaticTokenVerifier({'good':Principal('alice'),'guest':Principal('guest')}))
            ws=await WsExecutionServer.start(rpc,host='127.0.0.1',port=0)
            client=Client(transport=WsTransport(ws.url,'good'))
            mcp=ExecutionConnection(rpc,token='good');guest=ExecutionConnection(rpc,token='guest')
            try:
                session=await client.asyncio.claim(await client.asyncio.open_session('r1','base'))
                motion=dict(frame='map',x=1.,y=0.,yaw=None,mode='observation_bound',observation=observation,limits=dict(linear_speed_m_s=.2,angular_speed_rad_s=.3),budget_ns=1_000_000_000,valid_until=None)
                result=await client.asyncio.submit_move_to(session,dict(namespace_id=session.namespace_id,sequence=1),'1',motion);await c.drain()
                params=dict(session_id=session.session_id,control_epoch=str(session.control_epoch),request_id=dict(namespace_id=session.namespace_id,sequence='2'),definition_version='1',resource='base',motion=json.loads(_native.encode_model('MoveTo',motion)))
                blocked=await mcp.call('robot_submit_move_to',dict(robot_id='r1',params=params))
                assert blocked.isError and blocked.structuredContent['error']['code']=='RESOURCE_BUSY'
                visible=await mcp.call('robot_get_task',dict(robot_id='r1',params=dict(task_id=result['value']['task_id'])))
                assert visible.structuredContent['value']['handle']['task_id']==result['value']['task_id']
                for name,params in [('robot_stop',dict(resource='base',stop_request_id=session.namespace_id+':stop')),('robot_rearm',dict(resource='base',expected_epoch=str(session.control_epoch),reason='forged authority'))]:
                    denied=await guest.call(name,dict(robot_id='r1',params=params))
                    assert denied.isError and denied.structuredContent['error']['code']=='PERMISSION_DENIED'
                assert p.executions==1 and not c.sessions.resource('r1','base').latched
                assert store.resource_status('r1','base')['task_id']==result['value']['task_id']
                # A trusted fixed-waypoint grant applies identically to MCP
                # and SDK; the adapter must not invent a stricter motion mode.
                static_motion=dict(motion,mode='static_target',observation=None)
                params=dict(session_id=session.session_id,control_epoch=str(session.control_epoch),request_id=dict(namespace_id=session.namespace_id,sequence='3'),definition_version='1',resource='base',motion=json.loads(_native.encode_model('MoveTo',static_motion)))
                blocked=await mcp.call('robot_submit_move_to',dict(robot_id='r1',params=params))
                assert blocked.isError and blocked.structuredContent['error']['code']=='RESOURCE_BUSY'
                from open_robot_sdk import TaskHandle
                await client.asyncio.request_cancel(TaskHandle(**result['value']),'cancel-first')
                p.stationary();await c.poll()
                accepted=await mcp.call('robot_submit_move_to',dict(robot_id='r1',params=params))
                assert not accepted.isError,accepted.structuredContent
                await c.drain();assert p.executions==2
                c.sessions.policy=Policy([Grant('alice','r1',verb_allow=('execution.*',),verb_deny=('execution.static_target',))])
                params['request_id']['sequence']='4'
                refused=await mcp.call('robot_submit_move_to',dict(robot_id='r1',params=params))
                assert refused.isError and refused.structuredContent['error']['code']=='PERMISSION_DENIED'
                from open_robot_sdk.errors import SdkError
                with pytest.raises(SdkError):
                    await client.asyncio.submit_move_to(session,dict(namespace_id=session.namespace_id,sequence=5),'1',static_motion)
                params['request_id']['sequence']='6'
                params['motion']=json.loads(_native.encode_model('MoveTo',dict(motion,observation=dict(observation,sample_id='invented'))))
                refused=await mcp.call('robot_submit_move_to',dict(robot_id='r1',params=params))
                assert refused.isError and refused.structuredContent['error']['code']=='OBSERVATION_UNAVAILABLE'
            finally:
                await mcp.close();await guest.close();await client.asyncio.close();await ws.close()
    asyncio.run(run())


def test_mcp_tool_schemas_come_from_shared_model():
    from mcp_adapter.tools import execution_tools
    from open_robot_sdk import _native
    tools=execution_tools()
    assert 'request' in json.loads(_native.contract_schemas())
    names={t.name for t in tools}
    assert {'robot_submit_move_to','robot_stop','robot_rearm','robot_open_session'}<=names
    assert not any('velocity' in name or 'estop' in name or 'arm_' in name for name in names)
    motion=next(t for t in tools if t.name=='robot_submit_move_to')
    assert '$defs' in motion.inputSchema


def test_legacy_default_entrypoints_disabled(monkeypatch):
    import open_robot_sdk.fleet
    def forbidden(*args, **kwargs):
        raise AssertionError("legacy entrypoint attempted to open network")
    monkeypatch.setattr(open_robot_sdk.fleet,"FleetClient",forbidden)
    import importlib.util
    from robot_gateway.app import main as gateway_main
    from mcp_adapter.app import main as mcp_main
    mains = [gateway_main, mcp_main]
    if importlib.util.find_spec("ws_adapter") is not None:
        from ws_adapter.app import main as ws_main
        mains.append(ws_main)
    for main in mains:
        with pytest.raises(RuntimeError,match='execution'):main()


def test_execution_http_session_cannot_be_reused_by_another_principal(tmp_path):
    import httpx
    from execution.test_coordinator import make_service
    from open_robot_sdk.testing import FakeClock
    from robot_gateway.execution.store import TaskStore
    from robot_gateway.execution.rpc import ExecutionRpc
    from robot_gateway.authz import Principal,StaticTokenVerifier
    from mcp_adapter.app import build_app
    async def run():
        clock=FakeClock(boot_id='test-boot',now_ns=20_000_000)
        with TaskStore(tmp_path/'store.sqlite',clock=clock,namespace_ttl_ns=2_000_000_000,history_ttl_ns=4_000_000_000,max_tasks=100) as store:
            c,p=make_service(store,clock)
            rpc=ExecutionRpc(c,StaticTokenVerifier({'owner':Principal('alice'),'other':Principal('alice',tenant='other')}))
            app=build_app(rpc=rpc)
            headers={'Authorization':'Bearer owner','Accept':'application/json, text/event-stream'}
            async with app.router.lifespan_context(app):
                async with httpx.AsyncClient(transport=httpx.ASGITransport(app=app),base_url='http://localhost') as client:
                    response=await client.post('/mcp/',headers=headers,json=dict(jsonrpc='2.0',id=1,method='initialize',params=dict(protocolVersion='2025-11-25',capabilities={},clientInfo=dict(name='test',version='1'))))
                    assert response.status_code==200,response.text
                    sid=response.headers['mcp-session-id']
                    headers.update({'mcp-session-id':sid,'mcp-protocol-version':'2025-11-25'})
                    init=await client.post('/mcp/',headers=headers,json=dict(jsonrpc='2.0',method='notifications/initialized'))
                    assert init.status_code==202
                    bad=await client.post('/mcp/',headers=dict(headers,Authorization='Bearer other'),json=dict(jsonrpc='2.0',id=2,method='tools/list',params={}))
                    assert bad.status_code in (403,404)
                    good=await client.post('/mcp/',headers=headers,json=dict(jsonrpc='2.0',id=3,method='tools/list',params={}))
                    assert good.status_code==200,good.text
                    assert 'robot_submit_move_to' in {t['name'] for t in good.json()['result']['tools']}
                    await client.delete('/mcp/',headers=headers)
    asyncio.run(run())
