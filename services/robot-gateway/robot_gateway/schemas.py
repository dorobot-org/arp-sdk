"""Param validation shim. Inline JSON Schema (Spec v2) is enforced;
opaque string labels / null (Spec v1) pass through unchanged."""

from __future__ import annotations

import jsonschema

from robot_gateway.catalog import Catalog
from robot_gateway.errors import InvalidParamsError


class SchemaResolver:
    def __init__(self, catalog: Catalog) -> None:
        self._catalog = catalog

    def _schema_for(self, robot_id: str, verb: str):
        caps = self._catalog.capabilities(robot_id)
        for cmd in caps.commands:
            if isinstance(cmd, dict) and cmd.get("verb") == verb:
                return cmd.get("params_schema")
        return None

    def validate(self, robot_id: str, verb: str, params: dict) -> None:
        schema = self._schema_for(robot_id, verb)
        if not isinstance(schema, dict):
            # None or opaque string label (Spec v1) -> pass through.
            return
        try:
            jsonschema.validate(instance=params, schema=schema)
        except jsonschema.ValidationError as e:
            raise InvalidParamsError(str(e.message)) from e
