import asyncio
import copy
import json
from pathlib import Path
import pytest
from open_robot_sdk.errors import SdkError
from .test_nav_provider import NavRpc, profile


def stamp(n):return dict(value_ns=str(n),uncertainty_ns='0',clock_domain='test-boot')
def reset():return dict(source_id='navcmd',source_instance='n1',seq='1')
def basis(odom=950,correction=600):
    def dep(role,n):return dict(role=role,source_id=role,source_instance=role+'1',generation='0',first_seq='1',last_seq='1',source_timestamp=stamp(n),first_timestamp=stamp(n),last_timestamp=stamp(n),max_gap_ns='0',complete=True)
    lo,hi=min(odom,correction),max(odom,correction);center=(lo+hi+1)//2
    return dict(schema='nav-source/1',source_id='simulated-localization',source_instance='f1',generation='1',seq='1',boot_id='test-boot',simulated=True,valid=True,reason='',config_revision='test',reset_ref=reset(),source_timestamp=dict(stamp(center),uncertainty_ns=str(center-lo)),dependencies=[dep('odom',odom),dep('correction',correction)])
def policy():return dict(bindings={'simulated-localization':'f1','navcmd':'n1','odom':'odom1','correction':'correction1'},roles={'odom':dict(max_age_ns='100',max_gap_ns='40'),'correction':dict(max_age_ns='600',max_gap_ns='40')})
def source_profile():
    p=profile();p['max_state_age_ns']=1000;p['source_validation']=dict(protocol='nav-source/1',policy=dict(pose=policy(),localization=policy()));return p
class SourceRpc(NavRpc):
    def __init__(self,clock):super().__init__(clock);self.basis=basis();self.snapshot=None;self.arrival=None
    async def call(self,op,params=None):
        v=await super().call(op,params)
        if op=='describe':v['source_protocol']='nav-source/1'
        if op=='read_state':
            v['reset_ref']=reset()
            for part in ('pose','localization'):
                x=v['sources'][part]['value'];x.update(basis=copy.deepcopy(self.basis),source_timestamp=copy.deepcopy(self.basis['source_timestamp']))
        if op in ('lookup','dispatch'):return dict(source_protocol='nav-source/1',snapshot=copy.deepcopy(self.snapshot or v),arrival=copy.deepcopy(self.arrival))
        return v
async def connect(clock):
    from robot_gateway.providers.nav import NavProvider
    rpc=SourceRpc(clock);p=await NavProvider.connect(source_profile(),clock=clock,rpc=rpc);return p,rpc
@pytest.mark.parametrize('odom,correction',[(800,600),(950,300)])
def test_per_role_age_rejects_stale_odom_and_correction(clock,odom,correction):
    async def run():
        clock.advance_ns(1000);p,rpc=await connect(clock);rpc.basis=basis(odom,correction)
        with pytest.raises((ValueError,SdkError)):await p.read_state()
    asyncio.run(run())
def test_verified_state_uses_earliest_dependency_deadline(clock):
    async def run():
        clock.advance_ns(1000);p,rpc=await connect(clock);v=await p.read_verified_state();assert v.fresh_until_ns==1050
        assert v.state['frame']=='map'
    asyncio.run(run())
@pytest.mark.parametrize('change',['missing','old','mode','mirror','boot'])
def test_source_protocol_and_reset_cannot_downgrade(clock,change):
    async def run():
        clock.advance_ns(1000);p,rpc=await connect(clock);old=rpc.call
        async def altered(op,params=None):
            v=await old(op,params)
            if op=='read_state':
                if change=='missing':v.pop('reset_ref')
                elif change=='old':v['reset_ref']['seq']='2'
                elif change=='mode':v['sources']['pose']['value']['basis']['simulated']=False
                elif change=='mirror':v['sources']['pose']['value']['source_timestamp']=stamp(999)
                else:v['sources']['pose']['value']['basis']['boot_id']='other'
            return v
        rpc.call=altered
        with pytest.raises((ValueError,KeyError,SdkError)):await p.read_state()
    asyncio.run(run())
def test_canonical_source_vectors():
    from robot_gateway.providers.nav_source import parse_basis
    root=Path(__file__).parents[1]/'fixtures/nav_source'
    import hashlib
    assert hashlib.sha256((root/'source_basis_v1.json').read_bytes()).hexdigest()==(root/'source_basis_v1.json.sha256').read_text().split()[0]
    for case in json.loads((root/'source_basis_v1.json').read_text())['cases']:
        if case['parse_ok']:parse_basis(case['basis'])
        else:
            with pytest.raises(ValueError):parse_basis(case['basis'])

def success(rpc):
    execution=dict(robot_id='r1',resource='base',task_id='task',backend_goal_id='goal',backend_instance='fake-nav',control_epoch='2',boot_id='test-boot',hard_deadline_ns='2000',limits=dict(linear_speed_m_s=.2,angular_speed_rad_s=.3))
    result=dict(goal=dict(frame='map',x=1.,y=2.,yaw=None),final_pose=dict(frame='map',x=1.,y=2.,yaw=0.,source_id='simulated-localization',source_timestamp=rpc.basis['source_timestamp']),completed_at=stamp(1000),tolerance=dict(position_m=.1,yaw_rad=.1),basis='dora-nav/rpp-controller')
    rpc.snapshot=dict(backend_goal_id='goal',backend_instance='fake-nav',control_epoch='2',phase='succeeded',result=result)
    rpc.arrival=dict(execution=execution,basis=copy.deepcopy(rpc.basis),completed_at=stamp(1000))


def test_arrival_basis_checked_at_completed_at_and_lookup_after_provider_recreation(clock):
    async def run():
        from robot_gateway.providers.nav import NavProvider
        clock.advance_ns(1000);p,rpc=await connect(clock);success(rpc)
        clock.advance_ns(1000)
        p=await NavProvider.connect(source_profile(),clock=clock,rpc=rpc)
        assert (await p.lookup('goal'))['phase']=='succeeded'
        with pytest.raises((ValueError,SdkError)):await p.read_state() # old success never refreshes state
        await p.cancel('goal',2) # cancel is intentionally not an envelope
    asyncio.run(run())

@pytest.mark.parametrize('change',['result','execution','deadline','basis','completed','protocol'])
def test_lookup_envelope_has_matching_result_and_arrival(clock,change):
    async def run():
        clock.advance_ns(1000);p,rpc=await connect(clock);success(rpc)
        if change=='result':rpc.snapshot['result']['final_pose']['source_timestamp']=stamp(999)
        elif change=='execution':rpc.arrival['execution']['control_epoch']='1'
        elif change=='deadline':rpc.arrival['execution']['hard_deadline_ns']='999'
        elif change=='basis':rpc.arrival['basis']=basis(800,600)
        elif change=='completed':rpc.arrival['completed_at']=stamp(999)
        else:
            old=rpc.call
            async def mismatch(op,params=None):
                v=await old(op,params)
                if op=='lookup':v['source_protocol']='wrong'
                return v
            rpc.call=mismatch
        with pytest.raises((ValueError,KeyError,SdkError)):await p.lookup('goal')
    asyncio.run(run())

def test_supervisor_deadline_cannot_exceed_provider_validity(store,clock,motion):
    async def run():
        from .test_coordinator import setup,submit
        from robot_gateway.execution.provider import VerifiedState
        c,p,s=await setup(store,clock);original=p.read_state;deadline=clock.monotonic_ns()+50
        async def verified():return VerifiedState(await original(),deadline)
        p.read_verified_state=verified
        h=(await submit(c,s,motion))['value'];await c.drain()
        assert c.supervisor._active[h['task_id']].fresh_until_ns==deadline
        clock.advance_ns(50);await c.poll()
        assert c.sessions.resource('r1','base').latched
    asyncio.run(run())

def test_verified_failure_never_falls_back(store,clock):
    async def run():
        from .test_coordinator import make_service
        c,p=make_service(store,clock)
        async def broken():raise ValueError('bad source')
        async def forbidden():raise AssertionError('fallback read')
        p.read_verified_state=broken;p.read_state=forbidden
        with pytest.raises(ValueError,match='bad source'):await c._read_provider_state(('r1','base'))
    asyncio.run(run())

def test_generic_provider_keeps_its_declared_non_map_frame(store,clock):
    async def run():
        from .test_coordinator import make_service
        c,p=make_service(store,clock);original=p.read_state
        async def odom():return dict(await original(),frame='odom')
        p.read_state=odom
        record=dict(task=dict(robot_id='r1'),resource='base',motion=dict(frame='odom'))
        assert await c._fresh(record)==100_000_000
        record['motion']['frame']='map'
        with pytest.raises(SdkError):await c._fresh(record)
    asyncio.run(run())
