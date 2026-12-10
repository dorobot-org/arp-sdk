#!/usr/bin/env python3
"""Run required execution suites, preserving provenance and explicit failures."""
import argparse
import importlib.metadata
import json
import os
from pathlib import Path
import subprocess
import signal
import sys
import xml.etree.ElementTree as ET

ROOT=Path(__file__).resolve().parents[2]

def main():
    parser=argparse.ArgumentParser()
    parser.add_argument('--backend',choices=['fake','nav-sim'],required=True)
    parser.add_argument('--transport',choices=['ws','zenoh'],required=True)
    parser.add_argument('--output',type=Path,default=ROOT/'out/sdk-execution')
    args=parser.parse_args();args.output.mkdir(parents=True,exist_ok=True)
    if args.backend=='nav-sim' and args.transport!='zenoh':parser.error('nav-sim currently validates the Zenoh process chain')
    # A missing native package is an error, never a source/fake fallback.
    try:
        import arp_sdk
        from arp_sdk import _native
        from arp_sdk.conformance.execution import ExecutionReport
    except ImportError as error:
        (args.output/'report.json').write_text(json.dumps(dict(passed=False,error='native SDK dependency missing',detail=str(error))))
        return 1
    def git(path):
        p=subprocess.run(['git','rev-parse','HEAD'],cwd=path,capture_output=True,text=True,timeout=5)
        return p.stdout.strip() if p.returncode==0 else None
    def dirty(path):
        result=subprocess.run(['git','status','--porcelain'],cwd=path,capture_output=True,text=True,timeout=5)
        return bool(result.stdout.strip()) or result.returncode!=0
    nav=os.environ.get('DORA_SDK_ROOT')
    versions=dict(schema=_native.schema_version,core=_native.core_version,binding=importlib.metadata.version('arp-sdk'),
                  gateway=git(ROOT),sdk=git(ROOT),sdk_dirty=dirty(ROOT),nav=git(nav) if nav else None,nav_dirty=dirty(nav) if nav else None,python=sys.version.split()[0])
    report=ExecutionReport(backend=args.backend,transport=args.transport,versions=versions)
    if args.backend=='nav-sim':
        missing=[key for key in ('DORA_SDK_ROOT','DORA_SDK_CLI','DORA_SDK_PYTHON') if not os.environ.get(key)]
        if missing:
            report.record('nav-dependencies',passed=0,failed=1,skipped=[],origin='missing explicit dependency: '+','.join(missing))
            report.write(args.output/'report.json')
            return 1
    gateway=os.environ.get('SDK_GATEWAY_PYTHON',str(ROOT/'.venv/sdk311/bin/python'))
    # Every SDK gate must test the binding named in the report: the one imported above.
    binding=Path(arp_sdk.__file__).resolve().parent
    env=dict(os.environ,SDK_GATEWAY_PYTHON=gateway,OPEN_ROBOT_SDK_EXPECTED_ORIGIN=str(binding))
    def run(name,command,origin,*,junit=None,timeout=240):
        log=args.output/(name+'.log')
        try:
            with log.open('w') as output:
                proc=subprocess.Popen(command,cwd=ROOT,env=env,stdout=output,stderr=subprocess.STDOUT,start_new_session=True)
                try:proc.wait(timeout=timeout)
                except subprocess.TimeoutExpired:
                    # Let pytest unwind process fixtures before escalating.
                    os.killpg(proc.pid,signal.SIGINT)
                    try:proc.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        os.killpg(proc.pid,signal.SIGKILL);proc.wait(timeout=3)
                    raise
            if junit and junit.exists():
                cases=ET.parse(junit).findall('.//testcase')
                failed=sum(c.find('failure') is not None or c.find('error') is not None for c in cases)
                skips=[dict(name=c.attrib.get('name'),reason=c.find('skipped').attrib.get('message','unspecified')) for c in cases if c.find('skipped') is not None]
                passed=len(cases)-failed-len(skips)
                report.record(name,passed=passed,failed=max(failed,int(proc.returncode!=0)),skipped=skips,origin=origin)
            else:
                # Rust reports individual test count in its standard output.
                import re
                counts=re.findall(r'test result: ok\. (\d+) passed;',log.read_text())
                report.record(name,passed=sum(map(int,counts)),failed=int(proc.returncode!=0),skipped=[],origin=origin)
        except (OSError,subprocess.TimeoutExpired,ET.ParseError) as error:
            report.record(name,passed=0,failed=1,skipped=[],origin=origin)
            with log.open('a') as output:output.write('\nrunner failure: '+str(error)+'\n')
        report.cases[-1]['command']=command;report.cases[-1]['log']=str(log)
        report.write(args.output/'report.json')
        print(name+': '+('PASS' if not report.cases[-1]['failed'] and report.cases[-1]['passed'] and not report.cases[-1]['skipped'] else 'FAIL'),flush=True)
    def pytest(name,python,paths,origin,extra=None):
        junit=args.output/(name+'.xml')
        run(name,[python,'-m','pytest',*paths,'-q','--junitxml='+str(junit),*(extra or [])],origin,junit=junit)
    sdk='packages/arp-sdk/tests/execution/'
    # packages/arp-sdk/tests is a package, so pytest's default import mode would put
    # the source tree (no compiled _native) ahead of an installed wheel. Append keeps it last.
    append=['--import-mode=append']
    pytest('native-process-'+args.transport,sys.executable,[sdk+'test_e2e_faults.py'],'PyO3/Rust network client; synthetic provider',extra=[*append,'-k','process_fault_matrix and '+args.transport])
    pytest('binding-lifecycle',sys.executable,[sdk+'test_binding_values.py',sdk+'test_binding_lifecycle.py',sdk+'test_transport_bridge.py',sdk+'test_conformance_binding.py'],'real native binding; Python/scripted transport fixtures',extra=append)
    pytest('gateway-faults',gateway,['services/robot-gateway/tests/execution/test_coordinator.py','services/robot-gateway/tests/execution/test_store.py','services/robot-gateway/tests/execution/test_backend_rearm.py'],'SQLite + gateway; synthetic feedback; process-exit barriers')
    run('rust-network',['cargo','+1.98.1','test','--manifest-path','packages/arp-sdk/rust/Cargo.toml','-p','robot-client','--features','ws,zenoh','--test','network_transport'],'Rust client; real WS/Zenoh; synthetic gateway feedback',timeout=600)
    if args.backend=='nav-sim':
        missing=[key for key in ('DORA_SDK_ROOT','DORA_SDK_CLI','DORA_SDK_PYTHON') if not os.environ.get(key)]
        if missing:
            report.record('nav-process',passed=0,failed=1,skipped=[],origin='unavailable: '+','.join(missing))
        else:
            pytest('nav-process',sys.executable,[sdk+'test_e2e_faults.py'],'real Dora A*/RPP/gate + separate gateway + native Zenoh; simulated chassis',extra=[*append,'-k','nav_process'])
    report.write(args.output/'report.json')
    return 0 if report.passed else 1

if __name__=='__main__':sys.exit(main())
