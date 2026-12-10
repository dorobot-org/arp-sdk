"""Verb <-> MCP tool-name mapping. MCP tool names allow [A-Za-z0-9_-] only,
so dots in verbs are replaced with underscores; a per-connection reverse map
recovers the exact verb for dispatch."""

from __future__ import annotations

import re

_ALLOWED = re.compile(r"[^A-Za-z0-9_-]")


def verb_to_tool_name(verb: str) -> str:
    return _ALLOWED.sub("_", verb)


class ToolNameCollisionError(ValueError):
    """Two advertised verbs sanitise to one MCP tool name (§16.4).

    Carries the wire code so the error mapper does not have to special-case
    this module. Subclasses ValueError because that is what this raised before
    the code was attached, and callers catching it should keep working.
    """

    code = "TOOL_NAME_COLLISION"

    def __init__(self, msg: str) -> None:
        super().__init__(msg)
        self.msg = msg


class ToolNameMap:
    """Immutable sanitized-name -> verb map, built once per bound robot."""

    def __init__(self, mapping: dict) -> None:
        self._by_name = dict(mapping)

    @classmethod
    def from_verbs(cls, verbs) -> "ToolNameMap":
        """Build the map, or raise :class:`ToolNameCollisionError`.

        SPEC-VENDOR-NODE-V2 §16.4: if two verbs sanitise to the same tool name,
        robot selection fails with TOOL_NAME_COLLISION. Raising a bare
        ValueError here would reach the caller as INTERNAL, which §18 reserves
        for implementation defects -- reporting a diagnosable advert problem as
        an adapter bug.
        """
        mapping: dict = {}
        for verb in verbs:
            name = verb_to_tool_name(verb)
            if name in mapping and mapping[name] != verb:
                raise ToolNameCollisionError(
                    f"tool-name collision: {verb!r} and {mapping[name]!r} "
                    f"both sanitize to {name!r}"
                )
            mapping[name] = verb
        return cls(mapping)

    def verb_for(self, tool_name: str):
        return self._by_name.get(tool_name)
