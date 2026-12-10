import hashlib
import json
from pathlib import Path
import pytest
from robot_gateway.providers.nav_execution import parse_message, encode_message

VECTORS = Path(__file__).resolve().parent / '../fixtures/nav_execution/execution_v2.json'
CASES = json.loads(VECTORS.read_text()) if VECTORS.exists() else []

@pytest.mark.parametrize('case', CASES, ids=lambda c: c['name'])
def test_execution_vectors(case):
    if not case['valid']:
        with pytest.raises(ValueError): parse_message(case['kind'], case['raw'].encode())
    else:
        value = parse_message(case['kind'], case['raw'].encode())
        assert encode_message(case['kind'], value).decode() == case['canonical']

def test_owned_message_and_hash():
    assert len(CASES) > 30
    assert hashlib.sha256(VECTORS.read_bytes()).hexdigest() == VECTORS.with_suffix('.json.sha256').read_text().split()[0]
    case = next(c for c in CASES if c['kind'] == 'Binding' and c['valid'])
    obj = parse_message('Binding', case['raw'].encode())
    value = obj.value
    value['robot_id'] = 'modified'
    assert obj.value['robot_id'] != 'modified'
    with pytest.raises(ValueError): parse_message('Binding', b'{"robot_id":"r","robot_id":"r"}')
