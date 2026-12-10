"""Envelope construction + response parsing helpers.

Centralised here so :class:`FleetClient` + :class:`RobotProxy` + future
SDK code share exactly one source of truth for the §7 wire shape. If
the spec ever gains a new mandatory field, change it here.
"""

from __future__ import annotations

import uuid
from datetime import datetime, timezone
from typing import Optional


def now_iso() -> str:
    """ISO 8601 UTC timestamp with millisecond precision and ``Z`` suffix.

    Matches the shape produced by every vendor reference node so wire
    envelopes from the SDK and from the nodes are timestamp-shape
    identical.
    """
    return (
        datetime.now(timezone.utc)
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def build_request_envelope(
    *,
    verb: str,
    target: str,
    params: Optional[dict] = None,
    cmd_token: Optional[str] = None,
    request_id: Optional[str] = None,
) -> dict:
    """Build a §7.1 request envelope.

    ``request_id`` is auto-generated if not provided (UUID v4, per
    spec).

    ``auth.cmd_token`` is included if provided (identifies the
    controller for slot-ownership purposes per spec §10.3); the
    ``auth`` dict is otherwise empty.
    """
    auth: dict = {}
    if cmd_token is not None:
        auth["cmd_token"] = cmd_token
    return {
        "envelope_version": "1.0",
        "spec_version":     "1.0.0",
        "verb":             verb,
        "target":           target,
        "request_id":       request_id or str(uuid.uuid4()),
        "ts":               now_iso(),
        "auth":             auth,
        "params":           dict(params) if params else {},
    }
