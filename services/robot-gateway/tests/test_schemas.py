import pytest
from tests.conftest import FakeFleet, FakeRobotHandle, SAMPLE_ADVERT
from robot_gateway.catalog import Catalog
from robot_gateway.schemas import SchemaResolver
from robot_gateway.errors import InvalidParamsError

def _resolver(commands):
    advert = {**SAMPLE_ADVERT, "commands": commands}
    r = FakeRobotHandle(advert)
    return SchemaResolver(Catalog(FakeFleet({r.robot_id: r}))), r.robot_id

def test_passthrough_when_schema_is_label():
    res, rid = _resolver([{"verb": "v", "params_schema": "vendor.x.v1"}])
    res.validate(rid, "v", {"anything": 1})   # no raise

def test_passthrough_when_schema_null():
    res, rid = _resolver([{"verb": "v", "params_schema": None}])
    res.validate(rid, "v", {})                 # no raise

def test_inline_schema_accepts_valid():
    schema = {"type": "object", "required": ["vx"],
              "properties": {"vx": {"type": "number"}}}
    res, rid = _resolver([{"verb": "v", "params_schema": schema}])
    res.validate(rid, "v", {"vx": 0.5})        # no raise

def test_inline_schema_rejects_invalid():
    schema = {"type": "object", "required": ["vx"],
              "properties": {"vx": {"type": "number"}}}
    res, rid = _resolver([{"verb": "v", "params_schema": schema}])
    with pytest.raises(InvalidParamsError):
        res.validate(rid, "v", {"vx": "not-a-number"})

def test_unknown_verb_passthrough():
    res, rid = _resolver([{"verb": "v", "params_schema": None}])
    res.validate(rid, "other", {})             # no command entry -> no-op
