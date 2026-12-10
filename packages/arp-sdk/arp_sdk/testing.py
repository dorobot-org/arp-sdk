"""Explicit test facilities. FakeClock is input for fake backends, not Rust time."""
from ._native import ScriptedTransport, PythonTransport

class FakeClock:
    def __init__(self, *, boot_id: str, now_ns: int = 0):
        if not boot_id or type(now_ns) is not int or now_ns < 0:
            raise ValueError("explicit boot_id and nonnegative integer time required")
        self.boot_id = boot_id
        self._now_ns = now_ns

    def monotonic_ns(self) -> int:
        return self._now_ns

    def advance_ns(self, delta: int) -> None:
        if type(delta) is not int or delta < 0:
            raise ValueError("clock advance must be a nonnegative integer")
        self._now_ns += delta

__all__ = ["ScriptedTransport", "PythonTransport", "FakeClock"]
