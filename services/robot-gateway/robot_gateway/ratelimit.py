"""Per-key token-bucket rate limiter with an injectable clock."""

from __future__ import annotations

import math
import os
import stat
from pathlib import Path
import threading
import time
from dataclasses import dataclass
from typing import Callable, Dict, Tuple


def refill(tokens: float, elapsed_s: float, rate_per_s: float, burst: int) -> float:
    return min(burst, tokens + elapsed_s * rate_per_s)


@dataclass(frozen=True)
class MotionRateLimits:
    """Limits for accepted motions across all transports of an execution authority."""

    max_rps_per_principal: float
    principal_burst: int
    max_rps_per_robot: float
    robot_burst: int
    shared_directory: str | None = None

    def __post_init__(self) -> None:
        for rate in (self.max_rps_per_principal, self.max_rps_per_robot):
            if type(rate) not in (int, float) or not math.isfinite(rate) or rate <= 0:
                raise ValueError("motion_rate_limits requires finite positive rates")
        for burst in (self.principal_burst, self.robot_burst):
            if type(burst) is not int or burst <= 0:
                raise ValueError("motion_rate_limits requires positive integer bursts")

        if self.shared_directory is not None:
            path = self.shared_directory
            if not isinstance(path, str) or not os.path.isabs(path):
                raise ValueError("motion_rate_limits needs an absolute shared_directory")
            info = os.lstat(path)
            if (not stat.S_ISDIR(info.st_mode) or info.st_uid not in (0, os.geteuid())
                    or info.st_mode & 0o022):
                raise ValueError("motion_rate_limits needs a trusted directory")

    def ledger_path(self) -> Path:
        """Only the optional quota ledger is shared. Never expose the task store to another writer."""
        path = Path(self.shared_directory) / "motion-quotas.sqlite3"
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
                raise ValueError("unsafe motion quota ledger")
        finally:
            os.close(fd)
        return path


class RateLimiter:
    def __init__(
        self,
        rate_per_s: float,
        burst: int,
        *,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        self._rate = float(rate_per_s)
        self._burst = float(burst)
        self._clock = clock
        self._lock = threading.Lock()
        self._buckets: Dict[str, Tuple[float, float]] = {}  # key -> (tokens, last_ts)

    def allow(self, key: str) -> bool:
        now = self._clock()
        with self._lock:
            tokens, last = self._buckets.get(key, (self._burst, now))
            tokens = refill(tokens, now - last, self._rate, self._burst)
            if tokens >= 1.0:
                self._buckets[key] = (tokens - 1.0, now)
                return True
            self._buckets[key] = (tokens, now)
            return False
