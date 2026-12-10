"""Key expressions for discovery (v1.3 §15.4).

Kept in one module because a typo in a key expression fails silently: a
subscriber simply never matches, which looks identical to nothing being
published.
"""

from __future__ import annotations

PREFIX = "openrobot/v1/robots"


def presence_key(robot_id: str) -> str:
    """Where a runtime announces the logical robot."""
    return f"{PREFIX}/{robot_id}/presence"


def host_presence_key(robot_id: str, host_id: str) -> str:
    """Where one board of that robot announces itself."""
    return f"{PREFIX}/{robot_id}/hosts/{host_id}/presence"


def capability_key(robot_id: str, capability_id: str, provider_id: str) -> str:
    return f"{PREFIX}/{robot_id}/capabilities/{capability_id}/{provider_id}"


def robot_presence_pattern() -> str:
    """Matches every robot's presence key, for scouting.

    A single-level wildcard, not ``**``: presence lives at a known depth, and
    ``**`` would also match host presence keys and count one robot twice.
    """
    return f"{PREFIX}/*/presence"


def robot_id_from_presence_key(key: str) -> str | None:
    """Robot id from a *robot* presence key, or None for anything else.

    ``openrobot/v1/robots/<id>/presence`` is five segments. A host presence key
    is seven and must not match: counting it as a robot would report one
    multi-board robot as several, which is precisely the condition §15.5 says
    to fail closed on.
    """
    parts = key.split("/")
    if len(parts) == 5 and parts[:3] == PREFIX.split("/") and parts[4] == "presence":
        return parts[3]
    return None
