"""Required file handoff from native production modules; no devices or graph."""
import asyncio
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import pytest
from open_robot_sdk.errors import SdkError
from open_robot_sdk.testing import FakeClock
from robot_gateway.providers.nav import NavProvider

NAMES=['SensorToState','FrozenImu','FrozenCorrection','InternalGapPropagation','AllInputsAndTicksStop','OldResetResult','WrongMode','LargeTimestamp']

def required(name):
    value=os.environ.get(name)
    assert value,f'{name} is required (this test never skips)'
    path=Path(value);assert path.is_absolute() and path.is_file(),name
    return path

def sha(path):return hashlib.sha256(path.read_bytes()).hexdigest()

def handoff():
    artifact=required('DORA_NAV_SOURCE_FIXTURE');manifest=required('DORA_NAV_SOURCE_MANIFEST');vectors=required('DORA_NAV_SOURCE_VECTORS')
    m=json.loads(manifest.read_text());data=json.loads(artifact.read_text())
    assert data['schema']=='nav-source-pipeline/1' and data['synthetic_geometry'] is True
    assert m['schema']=='nav-source-manifest/1'
    assert os.environ.get('DORA_NAV_SOURCE_RUN_ID')==m['run_id'] and m['run_id']
    assert artifact.stat().st_mtime_ns>=m['started_at_ns']
    assert sha(artifact)==m['artifact_sha256'] and sha(vectors)==m['vectors_sha256']
    sdk=Path(__file__).resolve().parents[4];nav=vectors.parents[2]
    assert sha(sdk/'services/robot-gateway/tests/fixtures/nav_source/source_basis_v1.json')==m['vectors_sha256']
    for root,key in [(sdk,'sdk_head'),(nav,'nav_head')]:
        assert subprocess.check_output(['git','-C',str(root),'rev-parse','HEAD'],text=True).strip()==m[key]
    assert [case['name'] for case in data['cases']]==NAMES
    return data

class Rpc:
    def __init__(self,case):self.case=case
    async def call(self,op,params=None):
        if op=='describe':return copy.deepcopy(self.case['describe'])
        if op=='read_state':return copy.deepcopy(self.case['read_state'])
        if op=='lookup':return copy.deepcopy(self.case['lookup'])
        raise AssertionError(op)

@pytest.mark.parametrize('name',NAMES)
def test_native_pipeline_through_real_provider(name):
    case=next(c for c in handoff()['cases'] if c['name']==name)
    async def run():
        clock=FakeClock(boot_id=case['boot_id'],now_ns=int(case['now_ns']))
        provider=await NavProvider.connect(case['profile'],clock=clock,rpc=Rpc(case))
        if name in {'SensorToState','LargeTimestamp'}:
            verified=await provider.read_verified_state()
            assert verified.state['source_timestamp']['clock_domain']==case['boot_id']
            source=case['read_state']['sources']['pose']['value']['source_timestamp']
            assert verified.state['source_timestamp']==dict(clock_domain=source['clock_domain'],value_ns=int(source['value_ns']),uncertainty_ns=int(source['uncertainty_ns']))
            assert verified.fresh_until_ns>clock.monotonic_ns()
            assert (await provider.lookup('pipeline-goal'))['phase']=='succeeded'
            if name=='LargeTimestamp':assert verified.state['source_timestamp']['value_ns']>2**53
        else:
            with pytest.raises((SdkError,ValueError,KeyError)):await provider.read_verified_state()
            assert (await provider.lookup('pipeline-goal'))['phase']!='succeeded'
    asyncio.run(run())

def test_handoff_rejects_stale_run(monkeypatch):
    handoff()
    monkeypatch.setenv('DORA_NAV_SOURCE_RUN_ID','previous-run')
    with pytest.raises(AssertionError):handoff()


def test_handoff_rejects_changed_bytes(tmp_path,monkeypatch):
    handoff()
    original=required('DORA_NAV_SOURCE_FIXTURE');changed=tmp_path/'changed.json'
    changed.write_bytes(original.read_bytes()+b'\n')
    monkeypatch.setenv('DORA_NAV_SOURCE_FIXTURE',str(changed))
    with pytest.raises(AssertionError):handoff()


def test_handoff_requires_explicit_paths(monkeypatch):
    monkeypatch.delenv('DORA_NAV_SOURCE_VECTORS',raising=False)
    with pytest.raises(AssertionError,match='DORA_NAV_SOURCE_VECTORS'):handoff()


def test_journal_replay_cannot_restore_a_withdrawn_provider_pose(monkeypatch):
    case=copy.deepcopy(handoff()['cases'][0])
    nav=required('DORA_NAV_SOURCE_VECTORS').parents[2]
    monkeypatch.syspath_prepend(str(nav/'modules/interface/nav_command'))
    from execution_journal import ExecutionJournal
    state=case['read_state'];gate=state['gate']
    policies=case['profile']['source_validation']['policy']
    journal=ExecutionJournal(robot_id=gate['robot_id'],resource=gate['resource'],boot_id=gate['boot_id'],backend_instance=gate['backend_instance'],max_goals=4,source_protocol='nav-source/1',source_bindings=policies['pose']['bindings']|policies['localization']['bindings'])
    journal.observe_gate(gate);journal.reset_ref=state['reset_ref']
    for name,entry in state['sources'].items():journal.observe_source(name,entry['value'],received_at_ns=int(entry['received_at_ns']))
    old=copy.deepcopy(state['sources']['pose']['value'])
    class LiveJournalRpc(Rpc):
        async def call(self,op,params=None):
            if op=='read_state':return journal.read_state()
            return await super().call(op,params)
    async def run():
        clock=FakeClock(boot_id=case['boot_id'],now_ns=int(case['now_ns']))
        async def provider():return await NavProvider.connect(case['profile'],clock=clock,rpc=LiveJournalRpc(case))
        p=await provider();await p.read_verified_state()
        bad=copy.deepcopy(old);bad['basis']['seq']=str(int(old['basis']['seq'])+1);bad['basis']['valid']=bad['valid']=False
        journal.observe_source('pose',bad,received_at_ns=clock.monotonic_ns())
        with pytest.raises((ValueError,KeyError,SdkError)):await p.read_verified_state()
        journal.observe_source('pose',old,received_at_ns=clock.monotonic_ns())
        restarted=await provider()
        with pytest.raises((ValueError,KeyError,SdkError)):await restarted.read_verified_state()
    asyncio.run(run())
