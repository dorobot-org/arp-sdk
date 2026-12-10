"""One definition of "is the real eclipse-zenoh present?".

Both the stub that `conftest.py` installs and the guards that skip on it live
against this module, so the sentinel name exists once. Duplicating either the
name or the predicate is silent in the dangerous direction: a renamed flag
makes `getattr(..., False)` fall through to "real", and the discovery tests
quietly resume running against a MagicMock -- announcing into a Mock, browsing
a Mock, and reporting "no presence on the LAN", which is the misdiagnosis this
whole mechanism exists to prevent.
"""
from __future__ import annotations

import importlib.util
import sys

#: Set on the stub in `conftest.py`. A dunder deliberately: MagicMock
#: auto-creates ordinary attributes but not dunders, so this is False on the
#: real module and True only on the stub.
STUB_FLAG = "__arp_sdk_stub__"


def real_zenoh_available() -> bool:
    """True only for the genuine library, not the test stub."""
    mod = sys.modules.get("zenoh")
    if mod is not None:
        return not getattr(mod, STUB_FLAG, False)
    return importlib.util.find_spec("zenoh") is not None
