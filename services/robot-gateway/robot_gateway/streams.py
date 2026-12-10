"""Fan-out hub: one upstream subscription per (robot, stream), delivered
to N downstream subscriber queues. safety_event queues are unbounded and
never coalesced; state queues are bounded (drop-oldest) per subscriber."""

from __future__ import annotations

import queue
import threading
from typing import Dict, Iterator, List

_STATE_MAXLEN = 256


class StreamHub:
    def __init__(self, robot) -> None:
        self._robot = robot
        self._lock = threading.Lock()
        self._subs: Dict[str, List[queue.Queue]] = {}
        self._threads: Dict[str, threading.Thread] = {}
        self._closed = False

    def upstream_count(self, stream_name: str) -> int:
        with self._lock:
            return 1 if stream_name in self._threads else 0

    def subscribe(self, stream_name: str) -> Iterator[dict]:
        if stream_name not in ("state", "safety_event"):
            raise ValueError(f"unknown stream {stream_name!r}")
        maxsize = 0 if stream_name == "safety_event" else _STATE_MAXLEN
        q: queue.Queue = queue.Queue(maxsize=maxsize)
        with self._lock:
            self._subs.setdefault(stream_name, []).append(q)
            if stream_name not in self._threads:
                t = threading.Thread(target=self._pump, args=(stream_name,),
                                     name=f"stream-{stream_name}", daemon=True)
                self._threads[stream_name] = t
                t.start()
        return self._drain(q)

    def _pump(self, stream_name: str) -> None:
        source = (self._robot.subscribe_state if stream_name == "state"
                  else self._robot.subscribe_safety_events)
        for env in source():
            with self._lock:
                subs = list(self._subs.get(stream_name, []))
            for q in subs:
                if stream_name == "safety_event":
                    q.put(env)                       # never drop safety
                else:
                    if q.full():
                        try:
                            q.get_nowait()           # drop oldest state
                        except queue.Empty:
                            pass
                    try:
                        q.put_nowait(env)
                    except queue.Full:
                        pass
        # upstream exhausted -> signal end to all current subscribers
        with self._lock:
            for q in self._subs.get(stream_name, []):
                q.put(_END)

    def _drain(self, q: queue.Queue) -> Iterator[dict]:
        while True:
            env = q.get()
            if env is _END:
                return
            yield env

    def close(self) -> None:
        with self._lock:
            self._closed = True
            for subs in self._subs.values():
                for q in subs:
                    q.put(_END)


_END = object()
