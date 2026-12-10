"""WsTransport -- the 4a Transport over WebSocket (spec §2 framing). Purely
threaded (background reader + Event/Queue), mirroring ZenohTransport; no
asyncio. ``websockets`` is imported lazily so importing the fleet package does
not require it."""

from __future__ import annotations

import json
import logging
import queue
import threading
import time
import uuid
from typing import Any, Iterator, Optional

from arp_sdk.transport import TransportError, TransportTimeout

logger = logging.getLogger(__name__)


class WsTransport:
    def __init__(self, url: str, *, token: str = "", connect_timeout_s: float = 10.0) -> None:
        self._url = url
        self._token = token
        self._connect_timeout_s = float(connect_timeout_s)
        self._ws = None
        self._reader: Optional[threading.Thread] = None
        self._lock = threading.Lock()
        self._closed = False
        self._pending: dict = {}       # request_id -> threading.Event
        self._responses: dict = {}     # request_id -> response envelope
        self._subs: dict = {}          # sub_id -> queue.Queue of ("msg", env) / ("end", None)

    # ---- Transport ----
    def connect(self) -> None:
        import websockets.sync.client as wsc
        headers = {"Authorization": f"Bearer {self._token}"} if self._token else {}
        try:
            self._ws = wsc.connect(self._url, additional_headers=headers,
                                   open_timeout=self._connect_timeout_s)
        except Exception as e:
            raise TransportError(f"ws connect failed: {e}") from e
        self._closed = False
        self._reader = threading.Thread(target=self._reader_loop, name="ws-reader",
                                        daemon=True)
        self._reader.start()

    def close(self) -> None:
        with self._lock:
            if self._closed:
                return
            self._closed = True
            pending = list(self._pending.values())
            subs = list(self._subs.values())
        if self._ws is not None:
            try:
                self._ws.close()
            except Exception:
                pass
        for evt in pending:
            evt.set()                  # wake waiters -> they find no response -> TransportError
        for q in subs:
            q.put(("end", None))       # end subscribe iterators
        if self._reader is not None and self._reader is not threading.current_thread():
            self._reader.join(timeout=2.0)

    def send(self, envelope: dict, *, timeout_s: float) -> dict:
        req_id = envelope["request_id"]
        evt = threading.Event()
        with self._lock:
            if self._closed:
                raise TransportError("transport closed")
            self._pending[req_id] = evt
        try:
            self._ws.send(json.dumps({"t": "req", **envelope}))
        except Exception as e:
            with self._lock:
                self._pending.pop(req_id, None)
            raise TransportError(f"ws send failed: {e}") from e
        arrived = evt.wait(timeout=timeout_s)
        with self._lock:
            self._pending.pop(req_id, None)
            resp = self._responses.pop(req_id, None)
        if resp is not None:
            return resp
        if not arrived:
            raise TransportTimeout(
                f"no response for request_id={req_id!r} within {timeout_s}s")
        raise TransportError("transport closed while awaiting response")

    def subscribe(
        self, stream: str, *, timeout_s: Optional[float] = None,
        stop: Optional[Any] = None,
    ) -> Iterator[dict]:
        def stopped() -> bool:
            return stop is not None and stop.is_set()

        sub_id = uuid.uuid4().hex
        q: queue.Queue = queue.Queue()
        with self._lock:
            if self._closed:
                raise TransportError("transport closed")
            self._subs[sub_id] = q
        try:
            self._ws.send(json.dumps({"t": "sub", "sub_id": sub_id, "stream": stream}))
        except Exception as e:
            with self._lock:
                self._subs.pop(sub_id, None)
            raise TransportError(f"ws send failed: {e}") from e
        # When a `stop` event is supplied we can't block indefinitely on the
        # queue, or we'd never observe it; poll in short slices instead. The
        # idle-timeout semantics of `timeout_s` (reset on each envelope) are
        # preserved via `idle_deadline`.
        poll = 0.2
        idle_deadline = (time.monotonic() + timeout_s) if timeout_s is not None else None
        try:
            while not stopped():
                if idle_deadline is None:
                    wait = poll if stop is not None else None
                else:
                    remaining = idle_deadline - time.monotonic()
                    if remaining <= 0:
                        return                 # idle timeout
                    wait = remaining if stop is None else min(remaining, poll)
                try:
                    kind, payload = q.get(timeout=wait)
                except queue.Empty:
                    continue                   # poll again (stop / idle-deadline checked at top)
                if kind == "end":
                    return
                yield payload
                if idle_deadline is not None:
                    idle_deadline = time.monotonic() + timeout_s   # reset on each envelope
        finally:
            with self._lock:
                self._subs.pop(sub_id, None)
                closed = self._closed
            if not closed:
                try:
                    self._ws.send(json.dumps({"t": "unsub", "sub_id": sub_id}))
                except Exception:
                    pass

    # ---- reader ----
    def _reader_loop(self) -> None:
        try:
            while True:
                message = self._ws.recv()          # raises when closed
                try:
                    frame = json.loads(message)
                except Exception:
                    continue
                self._dispatch(frame)
        except Exception:
            pass
        finally:
            self._on_closed()

    def _dispatch(self, frame: dict) -> None:
        t = frame.get("t")
        if t in ("res", "err") and "request_id" in frame:
            rid = frame["request_id"]
            if t == "err":
                frame = {"ok": False, "code": frame.get("code", "INTERNAL"),
                         "msg": frame.get("msg", ""), "request_id": rid}
            with self._lock:
                self._responses[rid] = frame
                evt = self._pending.get(rid)
            if evt is not None:
                evt.set()
        elif "sub_id" in frame:
            sid = frame["sub_id"]
            with self._lock:
                q = self._subs.get(sid)
            if q is None:
                return
            if t == "msg":
                q.put(("msg", frame.get("envelope", {})))
            elif t in ("end", "err"):
                q.put(("end", None))

    def _on_closed(self) -> None:
        with self._lock:
            self._closed = True
            pending = list(self._pending.values())
            subs = list(self._subs.values())
        for evt in pending:
            evt.set()
        for q in subs:
            q.put(("end", None))
