"""Parse inbound / build outbound WS frames (spec §2). A frame is a JSON
object with a type discriminator ``t``."""

from __future__ import annotations

import json


class FrameError(Exception):
    """Malformed inbound frame."""


def parse_frame(text: str) -> dict:
    try:
        obj = json.loads(text)
    except Exception as e:
        raise FrameError(f"not JSON: {e}") from e
    if not isinstance(obj, dict) or "t" not in obj:
        raise FrameError("frame must be a JSON object with a 't' field")
    return obj


def res_frame(envelope: dict) -> dict:
    return {"t": "res", **envelope}


def msg_frame(sub_id: str, envelope: dict) -> dict:
    return {"t": "msg", "sub_id": sub_id, "envelope": envelope}


def end_frame(sub_id: str, *, reason: str = "") -> dict:
    f = {"t": "end", "sub_id": sub_id}
    if reason:
        f["reason"] = reason
    return f


def err_frame(code: str, msg: str, *, request_id: str = "", sub_id: str = "") -> dict:
    f = {"t": "err", "code": code, "msg": msg}
    if request_id:
        f["request_id"] = request_id
    if sub_id:
        f["sub_id"] = sub_id
    return f
