"""The separate verifier must fail closed; actual wheels are tested by its CLI."""
import importlib.util
from pathlib import Path
import subprocess
import sys

ROOT=Path(__file__).resolve().parents[4]
SCRIPT=ROOT/'tools/sdk/verify_wheel.py'


def test_missing_wheelhouse_never_falls_back_to_source(tmp_path):
    result=subprocess.run([sys.executable,str(SCRIPT),'--wheelhouse',str(tmp_path/'missing')],capture_output=True,text=True,timeout=30)
    assert result.returncode!=0
    assert 'wheelhouse contains no SDK wheel' in result.stderr


def test_tampered_manifest_is_rejected_before_install(tmp_path):
    spec=importlib.util.spec_from_file_location('verify_wheel',SCRIPT)
    module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    wheel=tmp_path/'arp_sdk-0.2.0a2-cp310-abi3-manylinux_2_34_aarch64.whl'
    wheel.write_bytes(b'not a wheel')
    (tmp_path/'manifest.json').write_text('{"wheels":[{"filename":"'+wheel.name+'","sha256":"bad"}]}')
    import pytest
    with pytest.raises(ValueError,match='SHA-256'):module.check_manifest(tmp_path)
