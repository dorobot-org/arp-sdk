import json
from pathlib import Path
import pytest


def test_report_preserves_origin_and_never_claims_aiep(tmp_path):
    from arp_sdk.conformance.execution import ExecutionReport
    report=ExecutionReport(backend='fake',transport='ws',versions=dict(schema='robot-exec/1',core='test',binding='test',gateway='test',nav=None))
    report.record('binding',passed=2,failed=0,skipped=[dict(name='hardware',reason='no hardware configuration')],origin='native-client/fake-feedback')
    path=tmp_path/'report.json';report.write(path)
    value=json.loads(path.read_text())
    assert value['aiep_conformance'] is False and value['hardware_validation'] is False
    assert value['cases'][0]['origin']=='native-client/fake-feedback'
    assert value['cases'][0]['skipped'][0]['reason']=='no hardware configuration'


def test_required_suite_skip_or_zero_tests_cannot_pass():
    from arp_sdk.conformance.execution import ExecutionReport
    for count,skip in [(0,[]),(1,[dict(name='required',reason='dependency missing')])]:
        report=ExecutionReport(backend='nav-sim',transport='zenoh',versions={})
        report.record('required',passed=count,failed=0,skipped=skip,origin='simulation',required=True)
        assert not report.passed


def test_partial_child_readiness_is_bounded_and_process_reaped(tmp_path):
    import subprocess,sys
    from arp_sdk.conformance.execution import GatewayProcess
    gateway=GatewayProcess(Path(__file__).resolve().parents[4],tmp_path,transport='ws')
    gateway.process=subprocess.Popen([sys.executable,'-u','-c',"import sys,time;sys.stdout.write('{');sys.stdout.flush();time.sleep(30)"],stdin=subprocess.PIPE,stdout=subprocess.PIPE)
    try:
        with pytest.raises(TimeoutError):gateway._line(timeout=.1)
    finally:gateway.__exit__(None,None,None)
    assert gateway.process.poll() is not None


def test_nav_runner_missing_dependencies_fails_without_skip(tmp_path):
    import os,subprocess,sys
    root=Path(__file__).resolve().parents[4]
    env={k:v for k,v in os.environ.items() if not k.startswith('DORA_SDK_')}
    result=subprocess.run([sys.executable,str(root/'tools/sdk/test_execution_stack.py'),'--backend','nav-sim','--transport','zenoh','--output',str(tmp_path)],env=env,capture_output=True,text=True,timeout=10)
    assert result.returncode==1
    report=json.loads((tmp_path/'report.json').read_text())
    assert report['passed'] is False
    assert report['cases'][0]['failed']==1 and report['cases'][0]['skipped']==[]


def test_a_gate_refuses_a_binding_other_than_the_one_under_test(tmp_path):
    # The execution runner names one binding in its report; a gate whose pytest
    # imports another copy (a source tree shadowing the installed wheel) must stop.
    import importlib.util,os,subprocess,sys
    root=Path(__file__).resolve().parents[4]
    actual=Path(importlib.util.find_spec('arp_sdk').origin).resolve().parent
    test=str(Path(__file__).resolve().with_name('test_logging.py'))
    def gate(expected):
        env=dict(os.environ,OPEN_ROBOT_SDK_EXPECTED_ORIGIN=str(expected))
        return subprocess.run([sys.executable,'-m','pytest',test,'-q','-p','no:cacheprovider','--import-mode=append'],
                              cwd=root,env=env,capture_output=True,text=True,timeout=120)
    wrong=gate(tmp_path)
    assert wrong.returncode!=0 and 'not the binding under test' in wrong.stdout+wrong.stderr,wrong.stdout+wrong.stderr
    same=gate(actual)
    assert same.returncode==0,same.stdout+same.stderr
