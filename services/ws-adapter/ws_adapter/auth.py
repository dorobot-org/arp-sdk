"""Extract the bearer token from WS upgrade headers."""

from __future__ import annotations

from typing import Optional


def bearer_from_headers(headers) -> Optional[str]:
    """headers: iterable of (name_bytes, value_bytes) (Starlette scope form)."""
    for name, value in headers:
        if name.lower() == b"authorization":
            v = value.decode()
            if v.startswith("Bearer "):
                return v[7:]
    return None
