"""Strict private execution wire codec. Generated package copies: do not edit.

Schema validation establishes structure only. Admission, identity binding,
expiry, permissions and deduplication belong to the consuming state machine.
"""
from dataclasses import dataclass
import json
import math
from pathlib import Path
import re

SCHEMA = json.loads(Path(__file__).with_name('execution_v2.schema.json').read_text())
MAX_BYTES = 65507
U64_MAX = 2**64 - 1


def uint64(value):
    if not isinstance(value, str) or not re.fullmatch(r'0|[1-9][0-9]{0,19}', value):
        raise ValueError('canonical uint64 string required')
    result = int(value)
    if result > U64_MAX:
        raise ValueError('uint64 overflow')
    return result


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError('duplicate field: ' + key)
        result[key] = value
    return result


def _bad(value):
    raise ValueError('non-finite JSON: ' + value)


def _tree(value, depth=0):
    if depth > 64:
        raise ValueError('JSON nesting limit')
    if isinstance(value, str):
        value.encode('utf-8', errors='strict')
    elif isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str): raise ValueError('non-string key')
            _tree(key, depth+1); _tree(item, depth+1)
    elif isinstance(value, list):
        for item in value: _tree(item, depth+1)
    elif value is None or type(value) is bool:
        return
    elif type(value) in (int, float):
        if not math.isfinite(value): raise ValueError('non-finite number')
    else:
        raise ValueError('unsupported JSON value')


def strict_loads(raw):
    try:
        if isinstance(raw, str): raw = raw.encode('utf-8')
        if not isinstance(raw, bytes) or len(raw) > MAX_BYTES: raise ValueError('wire size/type')
        value = json.loads(raw.decode('utf-8'), object_pairs_hook=_unique, parse_constant=_bad)
        _tree(value)
        return value
    except (UnicodeError, OverflowError, RecursionError) as error:
        raise ValueError('invalid JSON') from error


def _path(value, path):
    for part in path.split('.'): value = value[part]
    return value


def _same(a, b):
    # Python True == 1; protocol literals deliberately do not.
    return type(a) is type(b) and a == b


def _validate(rule, value):
    if 'ref' in rule:
        _validate(SCHEMA[rule['ref']], value)
        _semantic(rule['ref'], value)
        return
    if 'one_of' in rule:
        for candidate in rule['one_of']:
            try:
                _validate(candidate, value)
                return
            except (ValueError, KeyError, TypeError): pass
        raise ValueError('no matching message variant')
    if 'enum' in rule:
        if not any(_same(value, item) for item in rule['enum']): raise ValueError('invalid literal')
    elif 'fields' in rule:
        if type(value) is not dict: raise ValueError('object required')
        required, optional = rule['fields'], rule.get('optional', {})
        if not set(required) <= set(value) or set(value) - set(required) - set(optional):
            raise ValueError('missing or unexpected field')
        for key, item in value.items(): _validate(required.get(key, optional.get(key)), item)
    elif 'map' in rule:
        if type(value) is not dict or len(value) > rule['max']: raise ValueError('invalid map')
        for key, item in value.items():
            _validate({'type': 'id'}, key); _validate(rule['map'], item)
    else:
        kind = rule['type']
        if kind == 'u64':
            if uint64(value) < rule.get('min', 0): raise ValueError('uint64 lower bound')
        elif kind == 'id':
            if type(value) is not str or not re.fullmatch(r'[A-Za-z0-9_.:-]{1,128}', value): raise ValueError('identifier')
        elif kind == 'sha256':
            if type(value) is not str or not re.fullmatch(r'[0-9a-f]{64}', value): raise ValueError('sha256')
        elif kind == 'text':
            if type(value) is not str or not 0 < len(value.encode()) <= rule.get('max', 1024): raise ValueError('text length')
        elif kind == 'bool':
            if type(value) is not bool: raise ValueError('boolean required')
        elif kind == 'null':
            if value is not None: raise ValueError('null required')
        elif kind == 'number':
            if type(value) not in (int, float) or not math.isfinite(value) or value < rule.get('min', -math.inf): raise ValueError('finite number required')
        elif kind != 'json': raise ValueError('unknown rule')
    for op, left, right in rule.get('checks', []):
        a, b = _path(value, left), _path(value, right)
        good = _same(a, b) if op == 'eq' else (uint64(a) < uint64(b) if op == 'lt' else uint64(a) <= uint64(b))
        if not good: raise ValueError('inconsistent ' + left + '/' + right)


def _semantic(kind, value):
    if kind == 'SourceTime' and uint64(value['value_ns']) + uint64(value['uncertainty_ns']) > U64_MAX:
        raise ValueError('source upper overflow')
    if kind == 'FenceAck':
        request, receipt = value['request'], value['receipt']
        if request['kind'] == 'retire':
            if receipt.get('retired') is not True or receipt.get('backend_goal_id') != request['backend_goal_id']: raise ValueError('retire receipt')
        elif receipt.get('revoked') is not True: raise ValueError('revoke receipt')
    if kind == 'FenceContext': _semantic('FenceAck', value['ack'])
    if kind == 'DriverFeedback':
        if value['armed'] != (value['authorization']['state'] == 'armed'): raise ValueError('armed mirror')


def _canonical(value):
    return json.dumps(value, sort_keys=True, separators=(',', ':'), ensure_ascii=False, allow_nan=False).encode('utf-8')


@dataclass(frozen=True)
class Message:
    kind: str
    _wire: bytes

    @property
    def value(self):
        return strict_loads(self._wire)


def parse_message(kind, raw):
    try:
        value = strict_loads(raw)
        _validate(SCHEMA[kind], value)
        _semantic(kind, value)
        return Message(kind, _canonical(value))
    except (KeyError, TypeError, OverflowError, UnicodeError, RecursionError) as error:
        raise ValueError('invalid ' + str(kind)) from error


def encode_message(kind, value):
    if isinstance(value, Message):
        if value.kind != kind: raise ValueError('message kind mismatch')
        raw = value._wire
    else:
        _tree(value)
        raw = _canonical(value)
    return parse_message(kind, raw)._wire


def parse_binding(value):
    return parse_message('Binding', _canonical(value))
