"""Robot-local monotonic time with fail-closed suspend detection."""
from pathlib import Path
import time
from typing import Protocol
from .store import fail, uint


class Clock(Protocol):
    boot_id: str
    def monotonic_ns(self) -> int: ...


class SystemClock:
    """Linux robot-host clock; the tolerance is a measured deployment input."""
    def __init__(self, *, suspend_tolerance_ns: int):
        self._tolerance = uint(suspend_tolerance_ns)
        if self._tolerance == 0:
            raise fail("INVALID_ARGUMENT", "positive suspend tolerance required")
        self.boot_id = Path("/proc/sys/kernel/random/boot_id").read_text().strip()
        self._offset = time.clock_gettime_ns(time.CLOCK_BOOTTIME) - time.clock_gettime_ns(time.CLOCK_MONOTONIC)
        self._invalid = False

    def monotonic_ns(self) -> int:
        now = time.clock_gettime_ns(time.CLOCK_MONOTONIC)
        offset = time.clock_gettime_ns(time.CLOCK_BOOTTIME) - now
        self._invalid |= abs(offset - self._offset) > self._tolerance
        if self._invalid:
            raise fail("CLOCK_INVALID", "host suspend or clock discontinuity requires reconciliation")
        return now
