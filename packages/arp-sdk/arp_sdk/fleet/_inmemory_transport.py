"""In-process transport: send() calls a registered verb handler; subscribe()
yields pushed stream envelopes. No zenoh, no broker. For tests and local dev."""

from __future__ import annotations

import threading
import time
from collections import defaultdict, deque
from typing import Any, Callable, Iterator, Optional

from arp_sdk.transport import TransportTimeout


class InMemoryTransport:
    def __init__(self) -> None:
        self._handlers: dict = {}                       # verb -> callable(env) -> resp env
        self._lock = threading.Lock()
        self._buffers: dict = defaultdict(lambda: deque(maxlen=128))
        self._conds: dict = defaultdict(threading.Condition)
        self._closed = False

    # ---- test/dev setup ----
    def on(self, verb: str, handler: Callable[[dict], dict]) -> None:
        self._handlers[verb] = handler

    def push(self, stream: str, envelope: dict) -> None:
        cond = self._conds[stream]
        with self._lock:
            self._buffers[stream].append(dict(envelope))
        with cond:
            cond.notify_all()

    # ---- Transport ----
    def connect(self) -> None:
        self._closed = False

    def close(self) -> None:
        self._closed = True
        for cond in list(self._conds.values()):
            with cond:
                cond.notify_all()

    def send(self, envelope: dict, *, timeout_s: float) -> dict:
        handler = self._handlers.get(envelope.get("verb"))
        if handler is None:
            time.sleep(min(timeout_s, 0.01))
            raise TransportTimeout(f"no handler for {envelope.get('verb')!r}")
        return handler(dict(envelope))

    def subscribe(
        self, stream: str, *, timeout_s: Optional[float] = None, stop: Optional[Any] = None
    ) -> Iterator[dict]:
        def stopped() -> bool:
            return stop is not None and stop.is_set()
        cond = self._conds[stream]
        with self._lock:
            already = list(self._buffers[stream])
            seen = len(already)
        for env in already:
            yield env
        deadline = (time.monotonic() + timeout_s) if timeout_s is not None else None
        while not self._closed and not stopped():
            new: list = []
            with cond:
                while not self._closed and not stopped():
                    with self._lock:
                        buf = self._buffers[stream]
                        if len(buf) > seen:
                            new = list(buf)[seen:]
                            seen = len(buf)
                            break
                    if deadline is None:
                        cond.wait(timeout=1.0)
                    else:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            return
                        cond.wait(timeout=remaining)
            for env in new:
                yield env
