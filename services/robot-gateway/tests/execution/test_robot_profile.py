import asyncio
import copy
import pytest
from .test_nav_provider import profile,provider


def test_switch_robot_config_without_nav_patch(clock):
    async def run():
        first,_=await provider(clock,'robot-a');second,_=await provider(clock,'robot-b')
        assert type(first) is type(second)
        assert first.definition['robot_id']=='robot-a' and second.definition['robot_id']=='robot-b'
        assert {x['name'] for x in first.definition['operations']}=={'move_to','read_state','stop'}
        assert first.definition['frames']==['map']
    asyncio.run(run())


@pytest.mark.parametrize('field,value',[('frames',['odom']),('simulation','true'),('max_state_age_ns',True)])
def test_invalid_profile_fails_closed(clock,field,value):
    from robot_gateway.providers.nav import NavProfile
    data=profile();data[field]=value
    with pytest.raises(ValueError):NavProfile.parse(data)


def test_two_robot_profiles_have_independent_authority(store,clock):
    from robot_gateway.app import build_nav_execution
    from robot_gateway.policy import Policy,Grant
    from .test_nav_provider import NavRpc
    from .test_coordinator import auth
    async def run():
        cfg=dict(session_timeout_ns=300_000_000,heartbeat_interval_ns=80_000_000,gate_lease_ns=100_000_000,renewal_period_ns=40_000_000,
                 provider_timeout_s=.2,recovery=dict(max_linear_speed=.01,max_angular_speed=.01,window_ns=20_000_000,max_age_ns=50_000_000))
        c=await build_nav_execution([profile('a'),profile('b')],store=store,clock=clock,
            policy=Policy([Grant('alice','*',verb_allow=('execution.*',))]),settings=cfg,
            rpc_factory=lambda p:NavRpc(clock,p['robot_id']))
        assert c._locks['a','base'] is not c._locks['b','base']
        c.sessions.queue_revoke(c.sessions.resource('a','base'),'test')
        assert store.resource_status('b','base')['reason']=='startup'
        assert c.definitions['a']['robot_id']=='a' and c.definitions['b']['robot_id']=='b'
    asyncio.run(run())


@pytest.mark.parametrize('make',['legacy','v2'])
def test_a_robot_exec_1_profile_serves_its_base(make):
    """A robot-exec/1 robot is one base (deferred minor, Task 8): another resource name is refused at load."""
    from robot_gateway.providers.nav import NavProfile
    from .test_nav_v2 import profile_v2
    data=profile() if make=='legacy' else profile_v2()
    NavProfile.parse(copy.deepcopy(data))
    data['resource']='arm'
    with pytest.raises(ValueError,match='base'):NavProfile.parse(data)


EXECUTION=dict(health_ttl_ns=300_000_000,lease_ttl_ns=200_000_000,renewal_period_ns=50_000_000,
               rearm_budgets_ns=dict(adapter=100_000_000,relay=200_000_000,provider=300_000_000))


@pytest.mark.parametrize('change',[
    lambda e:e.pop('lease_ttl_ns'),                                   # every value is the profile's, none defaulted
    lambda e:e.update(renewal_period_ns=200_000_000),                 # a renewal no shorter than the lease
    lambda e:e.update(health_ttl_ns=0),
    lambda e:e.update(lease_ttl_ns=1.5e8),                            # integers only
    lambda e:e['rearm_budgets_ns'].update(relay=50_000_000),          # adapter < relay < provider
    lambda e:e['rearm_budgets_ns'].pop('provider'),
    lambda e:e.update(extra=1),
    lambda e:e['rearm_budgets_ns'].update(provider=2_000_000_000),    # beyond the endpoint timeout (1 s)
])
def test_the_arm_execution_policy_is_exact(change):
    from robot_gateway.execution.robot_profile import RobotProfile
    from .test_aggregation import robot_profile
    p=robot_profile()
    p['components'][1]['execution']=copy.deepcopy(EXECUTION)
    assert RobotProfile.parse(copy.deepcopy(p)).components[1].execution==EXECUTION
    change(p['components'][1]['execution'])
    with pytest.raises(ValueError,match='execution|timeout'):RobotProfile.parse(p)
    del p['components'][1]['execution']
    assert RobotProfile.parse(p).components[1].execution is None, 'absent is none, never a default'
