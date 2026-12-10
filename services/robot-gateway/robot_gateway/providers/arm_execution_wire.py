"""Strict arm-exec/2 wire codec: the gateway's own validator for dora-moveit's pinned schema.

The schema (``arm_exec_v2.schema.json``) is a byte-identical copy of dora-moveit's, SHA-256 pinned (Task 9). Its
vocabulary is nav-exec/2's plus ``u32``, ``list`` and the ``within`` check (ARM_EXEC.md "Encoding"). Every key of a
spec applies, ``one_of`` needs exactly one match, map keys are free text, and ``text`` is bounded only by its own
``min``/``max``. Validation establishes structure only: identity, epochs, deadlines and thresholds belong to the
provider and the coordinator.
"""
from dataclasses import dataclass
import json
import math
from pathlib import Path
import re

MAX_BYTES = 65507
MAX_DEPTH = 64
U64_MAX = 2**64 - 1
U32_MAX = 2**32 - 1
_U64 = re.compile(r"0|[1-9][0-9]*")
_ID = re.compile(r"[A-Za-z0-9_.:-]{1,128}")
_SHA = re.compile(r"[0-9a-f]{64}")


def _load_schema():
    return json.loads(Path(__file__).with_name("arm_exec_v2.schema.json").read_text(encoding="utf-8"))


SCHEMA = _load_schema()


def uint64(value) -> int:
    if not isinstance(value, str) or not _U64.fullmatch(value):
        raise ValueError("canonical uint64 string required")
    result = int(value)
    if result > U64_MAX:
        raise ValueError("uint64 overflow")
    return result


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate field: " + key)
        result[key] = value
    return result


def _constant(name):
    raise ValueError("non-finite JSON: " + name)


def _float(text):
    value = float(text)
    if not math.isfinite(value):
        raise ValueError("non-finite number")
    return value


def _int(text):
    value = int(text)
    try:
        float(value)
    except OverflowError:
        raise ValueError("integer beyond float range") from None
    return value


def _depth(text: str) -> None:
    depth, in_string, escaped = 0, False, False
    for ch in text:
        if in_string:
            if escaped:
                escaped = False
            elif ch == "\\":
                escaped = True
            elif ch == '"':
                in_string = False
        elif ch == '"':
            in_string = True
        elif ch in "[{":
            depth += 1
            if depth > MAX_DEPTH:
                raise ValueError("JSON nesting limit")
        elif ch in "]}":
            depth -= 1


def _strings(value) -> None:
    if isinstance(value, str):
        value.encode("utf-8")
    elif isinstance(value, list):
        for item in value:
            _strings(item)
    elif isinstance(value, dict):
        for key, item in value.items():
            _strings(key)
            _strings(item)


def strict_loads(raw):
    """One datagram: UTF-8, at most 65507 bytes, nesting at most 64, no duplicate keys, finite numbers."""
    try:
        if isinstance(raw, str):
            raw = raw.encode("utf-8")
        if not isinstance(raw, (bytes, bytearray)) or len(raw) > MAX_BYTES:
            raise ValueError("wire size/type")
        text = bytes(raw).decode("utf-8")
        _depth(text)
        value = json.loads(text, object_pairs_hook=_unique, parse_constant=_constant, parse_float=_float, parse_int=_int)
        _strings(value)
        return value
    except (UnicodeError, OverflowError, RecursionError) as error:
        raise ValueError("invalid JSON") from error


def _number(value) -> bool:
    return type(value) in (int, float)


def _same(a, b) -> bool:
    """JSON equality: true never equals 1, 1 equals 1.0."""
    if type(a) is bool or type(b) is bool:
        return type(a) is type(b) and a == b
    if _number(a) and _number(b):
        return a == b
    if isinstance(a, list) and isinstance(b, list):
        return len(a) == len(b) and all(_same(x, y) for x, y in zip(a, b))
    if isinstance(a, dict) and isinstance(b, dict):
        return a.keys() == b.keys() and all(_same(a[k], b[k]) for k in a)
    return type(a) is type(b) and a == b


def _bounds(rule, n) -> None:
    if "min" in rule and n < rule["min"]:
        raise ValueError("below minimum")
    if "max" in rule and n > rule["max"]:
        raise ValueError("above maximum")


def _path(value, dotted):
    for part in dotted.split("."):
        if type(value) is not dict or part not in value:
            raise ValueError("check path missing: " + dotted)
        value = value[part]
    return value


def _ordered(value):
    if isinstance(value, str) and _U64.fullmatch(value):
        return int(value)
    if _number(value):
        return value
    raise ValueError("not comparable")


def _validate(rule, value) -> None:
    if type(rule) is not dict:
        raise ValueError("malformed schema rule")
    if "ref" in rule:
        _validate(SCHEMA[rule["ref"]], value)
    if "one_of" in rule:
        matched = 0
        for candidate in rule["one_of"]:
            try:
                _validate(candidate, value)
                matched += 1
            except (ValueError, KeyError, TypeError, OverflowError):
                pass
        if matched != 1:
            raise ValueError("exactly one alternative must match")
    if "fields" in rule or "optional" in rule:
        if type(value) is not dict:
            raise ValueError("object required")
        required, optional = rule.get("fields", {}), rule.get("optional", {})
        if not set(required) <= set(value) or set(value) - set(required) - set(optional):
            raise ValueError("missing or unexpected field")
        for key, item in value.items():
            _validate(required[key] if key in required else optional[key], item)
    if "map" in rule:
        if type(value) is not dict:
            raise ValueError("map required")
        _bounds(rule, len(value))
        for item in value.values():
            _validate(rule["map"], item)
    if "list" in rule:
        if type(value) is not list:
            raise ValueError("list required")
        _bounds(rule, len(value))
        for item in value:
            _validate(rule["list"], item)
    if "enum" in rule and not any(_same(value, item) for item in rule["enum"]):
        raise ValueError("invalid literal")
    if "type" in rule:
        _scalar(rule, value)
    for check in rule.get("checks", ()):
        _check(check, value)


def _scalar(rule, value) -> None:
    kind = rule["type"]
    if kind == "null":
        if value is not None:
            raise ValueError("null required")
    elif kind == "bool":
        if type(value) is not bool:
            raise ValueError("boolean required")
    elif kind == "json":
        return
    elif kind == "number":
        if not _number(value):
            raise ValueError("number required")
        _bounds(rule, value)
    elif kind == "u32":
        if type(value) is not int or not 0 <= value <= U32_MAX:
            raise ValueError("u32 integer required")
        _bounds(rule, value)
    elif kind == "u64":
        _bounds(rule, uint64(value))
    elif kind == "id":
        if type(value) is not str or not _ID.fullmatch(value):
            raise ValueError("identifier")
    elif kind == "text":
        if type(value) is not str:
            raise ValueError("text required")
        _bounds(rule, len(value.encode("utf-8")))
    elif kind == "sha256":
        if type(value) is not str or not _SHA.fullmatch(value):
            raise ValueError("sha256")
    else:
        raise ValueError("unknown rule type")


def _check(check, value) -> None:
    op = check[0]
    if op == "within":
        _, left, right, bound = check
        a, b, t = _path(value, left), _path(value, right), _path(value, bound)
        for side in (a, b):
            if type(side) is not dict or not all(_number(x) and math.isfinite(x) for x in side.values()):
                raise ValueError("within needs maps of numbers")
        if not _number(t) or not math.isfinite(t) or t < 0:
            raise ValueError("within needs a non-negative bound")
        if a.keys() != b.keys():
            raise ValueError("within: different key sets")
        if any(abs(a[k] - b[k]) > t for k in a):
            raise ValueError("within: outside tolerance")
        return
    _, left, right = check
    a, b = _path(value, left), _path(value, right)
    if op == "eq":
        good = _same(a, b)
    elif op == "lt":
        good = _ordered(a) < _ordered(b)
    elif op == "le":
        good = _ordered(a) <= _ordered(b)
    else:
        raise ValueError("unknown check")
    if not good:
        raise ValueError("inconsistent " + left + "/" + right)


def field_paths(schema: dict) -> tuple:
    """Every dotted path of every definition, prefixed by its kind, map/list elements as ``*`` (dora-moveit
    ``Schema.field_paths``): the input of the versions.yaml ``arm_exec`` fingerprint that SYNC.md pins."""
    out: dict = {}

    def walk(spec, prefix, stack):
        if "ref" in spec and spec["ref"] not in stack:
            walk(schema[spec["ref"]], prefix, stack + (spec["ref"],))
        for alt in spec.get("one_of", ()):
            walk(alt, prefix, stack)
        for group in ("fields", "optional"):
            for key, sub in spec.get(group, {}).items():
                out[f"{prefix}.{key}"] = None
                walk(sub, f"{prefix}.{key}", stack)
        for key in ("map", "list"):
            if key in spec:
                out[f"{prefix}.*"] = None
                walk(spec[key], f"{prefix}.*", stack)

    for kind, spec in schema.items():
        walk(spec, kind, (kind,))
    return tuple(out)


def canonical(value) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf-8")


@dataclass(frozen=True)
class Message:
    kind: str
    wire: bytes

    @property
    def value(self):
        return strict_loads(self.wire)


def parse_message(kind: str, raw) -> Message:
    if kind not in SCHEMA:
        raise ValueError("unknown arm-exec/2 kind " + repr(kind))
    try:
        value = strict_loads(raw)
        _validate(SCHEMA[kind], value)
        return Message(kind, canonical(value))
    except (KeyError, TypeError, OverflowError, UnicodeError, RecursionError) as error:
        raise ValueError("invalid " + kind) from error


def encode_message(kind: str, value) -> bytes:
    """The canonical bytes of a value the schema accepts."""
    if isinstance(value, Message):
        if value.kind != kind:
            raise ValueError("message kind mismatch")
        return value.wire
    try:
        raw = canonical(value)
    except (TypeError, ValueError) as error:
        raise ValueError("not canonicalisable") from error
    return parse_message(kind, raw).wire


def checked(kind: str, value):
    """The value, re-read through the schema (a structural copy)."""
    return parse_message(kind, encode_message(kind, value)).value
