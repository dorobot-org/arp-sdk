#!/usr/bin/env python3
"""Verify checksummed wheels in clean offline environments; never build source."""
from __future__ import annotations
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile
import zipfile


def digest(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


def sdk_wheels(directory):
    wheels = sorted(directory.glob('arp_sdk-*.whl'))
    if not wheels:
        raise ValueError('wheelhouse contains no SDK wheel')
    return wheels


def write_manifest(directory):
    wheels = sdk_wheels(directory)
    records=[]
    for wheel in wheels:
        if '-cp310-abi3-manylinux_' not in wheel.name:
            raise ValueError('expected audited cp310-abi3 manylinux wheel')
        with zipfile.ZipFile(wheel) as archive:
            metadata=archive.read(next(n for n in archive.namelist() if n.endswith('.dist-info/METADATA'))).decode()
            if '\nRequires-Dist:' in metadata:
                # Optional legacy extras are intentionally not part of the native
                # execution wheelhouse. There are no mandatory Python dependencies.
                deps=[line for line in metadata.splitlines() if line.startswith('Requires-Dist:') and 'extra ==' not in line]
                if deps:raise ValueError('mandatory dependencies need an offline wheelhouse lock: '+str(deps))
        records.append(dict(filename=wheel.name,sha256=digest(wheel),bytes=wheel.stat().st_size))
    root=Path(__file__).resolve().parents[2]
    def git(*args):return subprocess.check_output(['git','-C',str(root),*args],text=True).strip()
    manifest=dict(format_version=1,source_revision=git('rev-parse','HEAD'),source_dirty=bool(git('status','--porcelain','--untracked-files=normal')),core_version='0.2.0-alpha.2',binding_version='0.2.0a2',schema_version='robot-exec/1',test_hooks=False,wheels=records)
    (directory/'manifest.json').write_text(json.dumps(manifest,indent=2)+'\n')
    return manifest


def check_manifest(directory):
    actual=sdk_wheels(directory)
    manifest=json.loads((directory/'manifest.json').read_text())
    names=set()
    for item in manifest['wheels']:
        name=item['filename']
        if Path(name).name!=name or name in names:raise ValueError('invalid manifest filename')
        names.add(name)
        path=directory/name
        if not path.is_file() or digest(path)!=item['sha256']:
            raise ValueError('wheel SHA-256 mismatch: '+name)
    if names!={p.name for p in actual}:raise ValueError('manifest and wheelhouse disagree')
    return manifest


SMOKE=r'''
import importlib.metadata, json, pathlib, shutil, sys
assert shutil.which('cargo') is None
assert shutil.which('maturin') is None
from arp_sdk import Client, _native
from open_robot_sdk import Client as LegacyClient, _native as legacy_native
assert LegacyClient is Client and legacy_native is _native
from arp_sdk.testing import ScriptedTransport
from arp_sdk.transports import WsTransport, ZenohTransport
assert pathlib.Path(_native.__file__).is_relative_to(pathlib.Path(sys.prefix))
assert _native.__file__.endswith('.so')
assert _native.schema_version == 'robot-exec/1'
assert _native.core_version == '0.2.0-alpha.2'
assert importlib.metadata.version('arp-sdk') == '0.2.0a2'
t=ScriptedTransport(); t.reply('rearm',str(2**64-1))
c=Client(transport=t)
assert c.rearm('r1','base',2**64-2,'offline test') == 2**64-1
c.close()
base=pathlib.Path(_native.__file__).parent
assert (base/'py.typed').is_file()
assert (base/'_native.pyi').is_file() and (base/'client.pyi').is_file()
print(json.dumps(dict(python=sys.version,core=_native.core_version,schema=_native.schema_version,binding=importlib.metadata.version('arp-sdk'),native=str(_native.__file__),cargo_available=False,maturin_available=False)))
'''


def verify(directory, interpreters):
    manifest=check_manifest(directory)
    records=[]
    for interpreter in interpreters:
        interpreter=str(Path(interpreter).resolve())
        with tempfile.TemporaryDirectory(prefix='sdk-wheel-check-') as temporary:
            temp=Path(temporary);venv=temp/'venv'
            subprocess.run([interpreter,'-m','venv',str(venv)],check=True,timeout=60)
            python=venv/'bin/python'
            env={k:v for k,v in os.environ.items() if not k.startswith(('PYTHON','PIP_','CARGO','RUST','LD_LIBRARY_PATH'))}
            env.update(PATH=str(venv/'bin'),PIP_CONFIG_FILE=os.devnull,PIP_DISABLE_PIP_VERSION_CHECK='1',PIP_NO_INDEX='1')
            install=[str(python),'-I','-m','pip','install','--no-index','--only-binary=:all:','--find-links',str(directory),'arp-sdk==0.2.0a2']
            subprocess.run(install,check=True,env=env,cwd=temp,timeout=60,capture_output=True,text=True)
            smoke=subprocess.run([str(python),'-I','-c',SMOKE],check=True,env=env,cwd=temp,timeout=30,capture_output=True,text=True)
            record=json.loads(smoke.stdout)
            # A wheel for the opposite architecture must be rejected, without
            # attempting a source fallback or even installing its contents.
            current=platform.machine();other='x86_64' if current=='aarch64' else 'aarch64'
            source=next(p for p in sdk_wheels(directory) if p.name.endswith(current+'.whl'))
            wrong=temp/source.name.replace(current,other)
            wrong.write_bytes(source.read_bytes())
            reject=subprocess.run([str(python),'-I','-m','pip','install','--no-index','--no-deps',str(wrong)],env=env,cwd=temp,capture_output=True,text=True,timeout=30)
            if reject.returncode==0 or 'not a supported wheel' not in reject.stderr:
                raise ValueError('wrong-architecture wheel was not explicitly rejected: '+reject.stderr)
            record.update(offline=True,wrong_architecture_rejected=True)
            records.append(record)
    return dict(status='PASS',manifest=manifest,installations=records,hardware_verified=False,aiep_verified=False)


def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--wheelhouse',type=Path,required=True)
    parser.add_argument('--python',action='append',dest='interpreters')
    parser.add_argument('--write-manifest',action='store_true')
    parser.add_argument('--report',type=Path)
    args=parser.parse_args();directory=args.wheelhouse.resolve()
    try:
        if args.write_manifest:
            write_manifest(directory)
            return
        report=verify(directory,args.interpreters or [sys.executable])
        output=json.dumps(report,indent=2)+'\n'
        if args.report:
            args.report.parent.mkdir(parents=True,exist_ok=True);args.report.write_text(output)
        print(output)
    except (OSError,ValueError,KeyError,subprocess.SubprocessError) as error:
        if isinstance(error,subprocess.CalledProcessError):
            print(error.stderr or error.stdout or str(error),file=sys.stderr)
        else:print(str(error),file=sys.stderr)
        raise SystemExit(1)


if __name__=='__main__':main()
