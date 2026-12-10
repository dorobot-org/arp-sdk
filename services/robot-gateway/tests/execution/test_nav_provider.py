"""Private Nav mapping; all source data here is simulated."""
import asyncio
import copy
import pytest
from open_robot_sdk.errors import SdkError


def profile(robot='r1'):
    return dict(robot_id=robot, resource='base', simulation=True, definition_version='nav-sim-1',
        endpoint=dict(host='127.0.0.1',port=12001,timeout_s=.2,token_env='SDK_NAV_TEST_TOKEN'),
        versions=dict(schema='robot-exec/1',nav_api='nav-exec/1',nav='bc6eeb0',core='0.2.0a1',package='sdk-sim-base/1'),
        frames=['map'],limits=dict(linear_speed_m_s=.5,angular_speed_rad_s=.8),
        sources=dict(pose='simulated-localization',localization='simulated-localization',chassis='simulated-encoder',clock='local_boot_monotonic'),
        max_state_age_ns=100_000_000)


class NavRpc:
    def __init__(self,clock,robot='r1'):
        self.clock=clock;self.robot=robot;self.calls=[];self.instance='fake-nav';self.epoch=2;self.age=0
    async def call(self,op,params=None):
        p=params or {};self.calls.append((op,copy.deepcopy(p)))
        stamp=dict(value_ns=str(self.clock.monotonic_ns()-self.age),clock_domain=self.clock.boot_id,uncertainty_ns='0')
        state=dict(robot_id=self.robot,resource='base',boot_id=self.clock.boot_id,backend_instance=self.instance,control_epoch=str(self.epoch),armed=True,reason='lease')
        if op=='describe':return dict(state,operations=['describe','dispatch','lookup','cancel','read_state','renew','retire','revoke','rearm','state','evidence'],max_goals=128)
        if op=='read_state':
            def source(value):return dict(value=value,received_at_ns=str(self.clock.monotonic_ns()))
            return dict(gate=state,sources=dict(
                pose=source(dict(source_id='simulated-localization',source_timestamp=stamp,valid=True,simulated=True,frame="map",x=1.,y=2.,yaw=0.)),
                localization=source(dict(source_id='simulated-localization',source_timestamp=stamp,valid=True,simulated=True,status=0)),
                chassis=source(dict(source_id='simulated-encoder',source_timestamp=stamp,valid=True,simulated=True,fault_clear=True,local_reset_ready=True,linear_speed_m_s=0.,angular_speed_rad_s=0.))))
        if op in {'dispatch','lookup','cancel'}:
            return dict(backend_goal_id=p.get('goal_id',p.get('goal',{}).get('id')),backend_instance=self.instance,control_epoch='2',phase='cancelled' if op=='cancel' else 'accepted')
        if op=='evidence':raise OSError('no independent stop evidence')
        raise AssertionError(op)


async def provider(clock,robot='r1'):
    from robot_gateway.providers.nav import NavProvider
    rpc=NavRpc(clock,robot)
    p=await NavProvider.connect(profile(robot),clock=clock,rpc=rpc)
    return p,rpc


def test_goal_id_matches_persisted_record(store,clock,intent):
    async def run():
        p,rpc=await provider(clock)
        ns=store.issue_namespace('alice','r1');intent['control_epoch']=2
        record=store.accept('alice','r1',dict(namespace_id=ns,sequence=1),b'x',intent).dispatch
        result=await p.dispatch(record)
        assert result==dict(kind='accepted',value=record['backend_goal_id'])
        goal=next(value['goal'] for op,value in rpc.calls if op=='dispatch')
        assert goal['id']==record['backend_goal_id'] and goal['execution']['task_id']==record['task']['task_id']
        assert goal['execution']['hard_deadline_ns']==str(record['hard_deadline_ns'])
    asyncio.run(run())


def test_canceled_backend_is_not_stopped(clock):
    async def run():
        p,rpc=await provider(clock)
        assert await p.cancel('goal1',2) is None
        with pytest.raises(OSError):await p.read_evidence('base')
    asyncio.run(run())


def test_source_timestamp_preserved(clock):
    async def run():
        clock.advance_ns(50_000_000);p,rpc=await provider(clock);rpc.age=20_000_000
        state=await p.read_state()
        assert state['source_timestamp']==dict(value_ns=30_000_000,clock_domain='test-boot',uncertainty_ns=0)
        assert state['availability']['observed_at']==state['source_timestamp']
    asyncio.run(run())


def test_stale_capability_unavailable(clock):
    async def run():
        clock.advance_ns(200_000_000);p,rpc=await provider(clock);rpc.age=150_000_000
        with pytest.raises(SdkError):await p.read_state()
    asyncio.run(run())


def test_backend_restart_never_rebinds_existing_provider(clock):
    async def run():
        p,rpc=await provider(clock);rpc.instance='restarted'
        with pytest.raises(SdkError):await p.read_state()
        assert p.backend_instance=='fake-nav'
    asyncio.run(run())


@pytest.mark.parametrize('part',['pose','localization','chassis'])
def test_missing_source_timestamp_never_becomes_receipt_time(clock,part):
    async def run():
        p,rpc=await provider(clock)
        original=rpc.call
        async def stripped(op,params=None):
            value=await original(op,params)
            if op=='read_state':value['sources'][part]['value'].pop('source_timestamp')
            return value
        rpc.call=stripped
        with pytest.raises((SdkError,KeyError)):await p.read_state()
    asyncio.run(run())


def test_every_provider_call_is_instance_bound(clock):
    async def run():
        p,rpc=await provider(clock)
        await p.read_state();await p.lookup('one');await p.cancel('one',2)
        for op,params in rpc.calls:
            if op!='describe':assert params['_backend_instance']=='fake-nav'
    asyncio.run(run())


def test_actual_nav_evidence_pending_is_distinct_from_unknown(monkeypatch):
    import json,socket
    from robot_gateway.providers.nav import NavDatagramRpc
    async def run():
        monkeypatch.setenv('SDK_NAV_TEST_TOKEN','fixture')
        with socket.socket(socket.AF_INET,socket.SOCK_DGRAM) as server:
            server.bind(('127.0.0.1',0));server.setblocking(False)
            cfg=profile()['endpoint'];cfg['port']=server.getsockname()[1]
            rpc=NavDatagramRpc(cfg);loop=asyncio.get_running_loop()
            async def answer():
                raw,addr=await loop.sock_recvfrom(server,65536);r=json.loads(raw)
                reply=dict(v='nav-exec/1',id=r['id'],ok=False,value=None,state=dict(backend_instance='fake-nav',control_epoch='2',armed=True))
                await loop.sock_sendto(server,json.dumps(reply).encode(),addr)
            task=asyncio.create_task(answer())
            with pytest.raises(SdkError) as error:await rpc.call('evidence',dict(_backend_instance='fake-nav'))
            assert error.value.code=='STOP_PENDING'
            await task
    asyncio.run(run())

@pytest.mark.parametrize('mutation', ['frame','missing_mode','numeric_mode','wrong_mode'])
def test_read_state_rejects_odom_frame_and_source_mode_must_match(clock,mutation):
    async def run():
        p,rpc=await provider(clock);original=rpc.call
        async def altered(op,params=None):
            value=await original(op,params)
            if op=='read_state':
                pose=value['sources']['pose']['value']
                if mutation=='frame':pose['frame']='odom'
                elif mutation=='missing_mode':pose.pop('simulated')
                elif mutation=='numeric_mode':pose['simulated']=1
                else:pose['simulated']=False
            return value
        rpc.call=altered
        with pytest.raises((SdkError,ValueError)):await p.read_state()
    asyncio.run(run())
