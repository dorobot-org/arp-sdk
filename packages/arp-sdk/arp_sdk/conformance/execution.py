"""Execution conformance helpers. Software results never imply AIEP/hardware acceptance."""
from __future__ import annotations
from dataclasses import dataclass,field
import importlib.util
import json
import os
from pathlib import Path
import select
import signal
import socket
import subprocess
import time
from urllib.parse import urlparse

@dataclass
class ExecutionReport:
    backend: str
    transport: str
    versions: dict
    cases: list=field(default_factory=list)

    def record(self,name,*,passed,failed,skipped,origin,required=True):
        self.cases.append(dict(name=name,passed=passed,failed=failed,skipped=skipped,origin=origin,required=required))

    @property
    def passed(self):
        return bool(self.cases) and all(not c['failed'] and (not c['required'] or (c['passed']>0 and not c['skipped'])) for c in self.cases)

    def write(self,path):
        value=dict(format='sdk-execution-report/1',backend=self.backend,transport=self.transport,versions=self.versions,
            passed=self.passed,aiep_conformance=False,hardware_validation=False,cases=self.cases)
        Path(path).write_text(json.dumps(value,indent=2)+'\n')


class GatewayProcess:
    """Bounded test-process lifetime with explicit barrier/control messages.

    Requires an explicit repository root and a Python 3.11 gateway environment.
    Readiness is bounded even if a child writes a partial line then stalls.
    """
    def __init__(self,root,directory,*,transport,backend="fake",planner=True):
        self.root=Path(root);self.directory=Path(directory);self.transport=transport
        if transport not in ('ws','zenoh'):raise ValueError('unsupported test transport')
        self.directory.mkdir(parents=True,exist_ok=True)
        self.backend,self.planner=backend,planner
        self.process=None;self.nav_process=None;self.endpoint=None;self._buffer=b''

    def _line(self,timeout=15):
        end=time.monotonic()+timeout
        while b'\n' not in self._buffer:
            left=end-time.monotonic()
            if left<=0 or not select.select([self.process.stdout],[],[],left)[0]:raise TimeoutError('test gateway response deadline')
            chunk=os.read(self.process.stdout.fileno(),65536)
            if not chunk:raise RuntimeError('test gateway exited; see '+str(self.directory/'gateway.log'))
            self._buffer+=chunk
            if len(self._buffer)>1024*1024:raise RuntimeError('test gateway response bound exceeded')
        line,self._buffer=self._buffer.split(b'\n',1)
        return json.loads(line)

    def _start_nav(self):
        import yaml
        nav_root=Path(os.environ['DORA_SDK_ROOT'])
        spec=importlib.util.spec_from_file_location('sdk_nav_process_fixture',nav_root/'tests/sdk_execution/test_runtime.py')
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        directory=self.directory/'nav';directory.mkdir()
        flow,config=module.prepare(directory,os.environ['DORA_SDK_PYTHON'],planner=self.planner)
        self.nav_log=(directory/'dora.log').open('w')
        self.nav_process=subprocess.Popen([os.environ['DORA_SDK_CLI'],'run',str(flow),'--stop-after','45s'],cwd=directory,
            stdout=self.nav_log,stderr=subprocess.STDOUT,start_new_session=True)
        self.nav_rpc=module.Rpc(config)
        end=time.monotonic()+20
        while True:
            if self.nav_process.poll() is not None:raise RuntimeError('Nav fixture exited; inspect dora.log')
            try:
                if self.nav_rpc.call('describe').get('ok'):break
            except TimeoutError:pass
            if time.monotonic()>=end:raise TimeoutError('Nav startup deadline')
        profile=yaml.safe_load((self.root/'robots/sdk-sim-base/execution.yaml').read_text())
        profile['endpoint']['port']=config['port']
        (self.directory/'nav-profile.json').write_text(json.dumps(profile))
        return {profile['endpoint']['token_env']:config['token']}

    def __enter__(self):
        python=os.environ.get('SDK_GATEWAY_PYTHON',str(self.root/'.venv/sdk311/bin/python'))
        self.log=(self.directory/'gateway.log').open('w')
        try:
            env=dict(os.environ)
            if self.backend=='nav-sim':env.update(self._start_nav())
            self.process=subprocess.Popen([python,str(self.root/'tools/sdk/gateway_fixture.py'),'--directory',str(self.directory),'--transport',self.transport,'--backend',self.backend],
                stdin=subprocess.PIPE,stdout=subprocess.PIPE,stderr=self.log,start_new_session=True,env=env)
            self.endpoint=self._line()['endpoint']
            return self
        except BaseException:
            self.__exit__(None,None,None);raise

    def control(self,op,**params):
        self.process.stdin.write((json.dumps(dict(op=op,**params))+'\n').encode());self.process.stdin.flush()
        return self._line()

    def client(self):
        from arp_sdk import Client
        from arp_sdk.transports import WsTransport,ZenohTransport
        t=(WsTransport if self.transport=='ws' else ZenohTransport)(self.endpoint,'test')
        return Client(transport=t,request_timeout_s=2,poll_interval_s=.01)

    def ports_released(self):
        if not self.endpoint:return True
        port=int(self.endpoint.rsplit(':',1)[1].split('/')[0])
        with socket.socket() as sock:
            sock.settimeout(.2)
            return sock.connect_ex(('127.0.0.1',port))!=0

    def __exit__(self,*args):
        if self.process:
            if self.process.poll() is None:
                try:
                    self.process.stdin.write(b'{"op":"shutdown"}\n');self.process.stdin.flush()
                    self.process.wait(timeout=5)
                except (OSError,subprocess.TimeoutExpired):
                    self.process.kill();self.process.wait(timeout=3)
            for stream in (self.process.stdin,self.process.stdout):
                if stream:stream.close()
        if hasattr(self,'log'):self.log.close()
        if hasattr(self,'nav_rpc'):self.nav_rpc.close()
        if self.nav_process and self.nav_process.poll() is None:
            os.killpg(self.nav_process.pid,signal.SIGTERM)
            try:self.nav_process.wait(timeout=8)
            except subprocess.TimeoutExpired:
                os.killpg(self.nav_process.pid,signal.SIGKILL);self.nav_process.wait(timeout=3)
        if hasattr(self,'nav_log'):self.nav_log.close()
