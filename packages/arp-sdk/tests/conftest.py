"""Test-support for the extracted open-robot-sdk.

``eclipse-zenoh`` is an *optional* extra ([zenoh]); the stdlib-only base install
(and the CI matrix, which installs only [ws,dev]) does not pull it in. The
ZenohTransport unit tests never touch the native library — they ``patch(
"zenoh.open", ...)`` — but ``unittest.mock.patch`` still needs ``zenoh`` to be
importable to resolve the target. When the real package is absent we register a
lightweight stub module so those tests run on any environment; when it is
installed (e.g. the [zenoh] extra) we leave it untouched.
"""

import sys
from unittest.mock import MagicMock

from ._zenoh import STUB_FLAG

try:  # pragma: no cover - trivial import guard
    import zenoh  # noqa: F401
except ImportError:
    # ImportError, not just ModuleNotFoundError: eclipse-zenoh ships a compiled
    # extension, and one that is present on disk but cannot load (ABI or GLIBC
    # mismatch, missing shared object) raises plain ImportError. Uncaught, that
    # escapes conftest and aborts the entire session with a collection error
    # rather than falling back to the stub.
    stub = MagicMock(name="zenoh")
    # Flagged, because this stub is indistinguishable from the real library to
    # `pytest.importorskip("zenoh")` -- it imports fine and answers every
    # attribute. The discovery conformance tests were guarded that way and so
    # ran against the mock: they announced into a Mock, browsed a Mock, and
    # failed with "no robot discovered on the LAN", which sends a reader to
    # check multicast and interfaces instead of to `pip install`.
    #
    # A dunder is deliberate: MagicMock auto-creates ordinary attributes but
    # NOT dunders, so `getattr(zenoh, "__arp_sdk_stub__", False)` is
    # False for the real module and True only here.
    setattr(stub, STUB_FLAG, True)
    sys.modules["zenoh"] = stub
