"""ZenohTransport -- the production zenoh binding for the fleet SDK. Owns the
zenoh session, the four shared-namespace subscribers + the cmd/request
publisher, request_id->response correlation, and push->pull stream buffering.
``import zenoh`` is lazy (only connect() needs the native dep)."""

from __future__ import annotations

import json
import logging
import threading
import time
from collections import defaultdict, deque
from typing import Any, Iterator, Optional

from arp_sdk.transport import TransportTimeout

logger = logging.getLogger(__name__)


class ZenohTransport:
    def __init__(self, *, config: Any, key_prefix: str = "robot") -> None:
        # ``config`` is a zenoh.Config; kept as Any so importing this module
        # does not require zenoh.
        self._config = config
        self._key_prefix = key_prefix.rstrip("/")
        self._session = None
        self._subs: list = []
        self._cmd_request_pub = None
        self._lock = threading.Lock()
        self._responses: dict = {}                 # request_id -> envelope
        self._response_events: dict = {}           # request_id -> threading.Event
        self._buffers: dict = defaultdict(lambda: deque(maxlen=128))
        self._counts: dict = defaultdict(int)
        self._conds: dict = defaultdict(threading.Condition)
        self._scoped_pubs: dict = {}
        self._closed = False

    @classmethod
    def from_endpoint(
        cls,
        *,
        zenoh_endpoint: Optional[str] = None,
        connect_to: Optional[list] = None,
        config: Optional[Any] = None,
        key_prefix: str = "robot",
    ) -> "ZenohTransport":
        """Build a ZenohTransport from the same construction modes FleetClient
        historically accepted. Lazily imports zenoh to build the Config."""
        import zenoh
        modes = [bool(zenoh_endpoint), bool(connect_to), config is not None]
        if sum(modes) != 1:
            raise ValueError(
                "ZenohTransport.from_endpoint requires exactly one of "
                "zenoh_endpoint=, connect_to=, or config="
            )
        if config is not None:
            cfg = config
        else:
            cfg = zenoh.Config.from_json5(json.dumps({
                "scouting": {"multicast": {"enabled": False},
                             "gossip": {"enabled": False}},
                "listen": {"endpoints": [zenoh_endpoint] if zenoh_endpoint else []},
                "connect": {"endpoints": list(connect_to or [])},
            }))
        return cls(config=cfg, key_prefix=key_prefix)

    @property
    def session(self):
        """The live zenoh session, or None before connect().

        Exposed so discovery can share one session with the data plane rather
        than opening a second: two sessions per process would double the
        scouting traffic and let presence and commands disagree about whether
        the peer is reachable.
        """
        return self._session

    # ---- Transport ----
    def connect(self) -> None:
        import zenoh
        self._closed = False
        self._session = zenoh.open(self._config)
        for suffix, handler in (
            ("capabilities", self._on_capabilities),
            ("cmd/response", self._on_cmd_response),
            ("state", lambda s: self._on_stream(s, "state")),
            ("safety_event", lambda s: self._on_stream(s, "safety_event")),
        ):
            # Two shapes, because deployments use both. A bridge serving one
            # robot may publish on `robot/<suffix>`; the conformance zenoh
            # bridge scopes per robot and publishes on `robot/<robot_id>/
            # <suffix>` (zenoh_bridge_node sets key_prefix=f"robot/{robot_id}"
            # unless overridden). Subscribing only to the unscoped shape is why
            # a client pointed at a real robot saw nothing at all -- and saw it
            # silently, because a subscription that matches no key is
            # indistinguishable from a robot that is not publishing.
            for pattern in (f"{self._key_prefix}/{suffix}",
                            f"{self._key_prefix}/*/{suffix}"):
                self._subs.append(
                    self._session.declare_subscriber(pattern, handler))
        self._cmd_request_pub = self._session.declare_publisher(
            f"{self._key_prefix}/cmd/request")
        logger.info(
            "ZenohTransport connected; subscribed on %s/<suffix> and "
            "%s/*/<suffix>", self._key_prefix, self._key_prefix)

    def close(self) -> None:
        self._closed = True
        for cond in list(self._conds.values()):
            with cond:
                cond.notify_all()
        for sub in self._subs:
            try:
                sub.undeclare()
            except Exception:
                logger.debug("sub undeclare failed", exc_info=True)
        self._subs.clear()
        for pub in list(self._scoped_pubs.values()):
            try:
                pub.undeclare()
            except Exception:
                logger.debug("scoped pub undeclare failed", exc_info=True)
        self._scoped_pubs.clear()
        if self._cmd_request_pub is not None:
            try:
                self._cmd_request_pub.undeclare()
            except Exception:
                logger.debug("pub undeclare failed", exc_info=True)
            self._cmd_request_pub = None
        if self._session is not None:
            try:
                self._session.close()
            except Exception:
                logger.exception("zenoh session close failed")
            self._session = None

    def publisher_for(self, robot_id: str):
        """A cmd/request publisher scoped to one robot.

        Requests must be addressed to the key the target actually subscribes
        to. Discovery can find a robot on the scoped shape while commands go
        to the unscoped one, which fails as a timeout rather than as a routing
        error -- so the scoped publisher is created on demand once the robot is
        known.
        """
        key = f"{self._key_prefix}/{robot_id}/cmd/request"
        pub = self._scoped_pubs.get(robot_id)
        if pub is None:
            pub = self._session.declare_publisher(key)
            self._scoped_pubs[robot_id] = pub
        return pub

    def send(self, envelope: dict, *, timeout_s: float) -> dict:
        if self._cmd_request_pub is None:
            raise TransportTimeout("transport not connected")
        req_id = envelope["request_id"]
        evt = threading.Event()
        with self._lock:
            self._response_events[req_id] = evt
        try:
            self._cmd_request_pub.put(json.dumps(envelope).encode("utf-8"))
            arrived = evt.wait(timeout=timeout_s)
        finally:
            with self._lock:
                self._response_events.pop(req_id, None)
        if not arrived:
            raise TransportTimeout(
                f"no cmd_response for request_id={req_id!r} within {timeout_s}s")
        with self._lock:
            response = self._responses.pop(req_id, None)
        if response is None:
            raise TransportTimeout(f"response slot empty for {req_id!r}")
        return response

    def subscribe(
        self, stream: str, *, timeout_s: Optional[float] = None, stop: Optional[Any] = None
    ) -> Iterator[dict]:
        def stopped() -> bool:
            return stop is not None and stop.is_set()
        cond = self._conds[stream]
        with self._lock:
            already = list(self._buffers[stream])
            seen = self._counts[stream]
        for env in already:
            yield env
        deadline = (time.monotonic() + timeout_s) if timeout_s is not None else None
        while not self._closed and not stopped():
            new: list = []
            with cond:
                while not self._closed and not stopped():
                    with self._lock:
                        total = self._counts[stream]
                        if total > seen:
                            delta = total - seen
                            buf = self._buffers[stream]
                            new = list(buf)[-delta:] if delta < len(buf) else list(buf)
                            seen = total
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

    # ---- zenoh callbacks (background threads; brief) ----
    def _decode(self, sample) -> Optional[dict]:
        try:
            return json.loads(sample.payload.to_bytes().decode("utf-8"))
        except Exception:
            logger.debug("envelope decode failed", exc_info=True)
            return None

    def _push(self, stream: str, envelope: dict) -> None:
        cond = self._conds[stream]
        with self._lock:
            self._buffers[stream].append(envelope)
            self._counts[stream] += 1
        with cond:
            cond.notify_all()

    def _on_capabilities(self, sample) -> None:
        env = self._decode(sample)
        if env is not None:
            self._push("capabilities", env)

    def _on_cmd_response(self, sample) -> None:
        env = self._decode(sample)
        if env is None:
            return
        req_id = env.get("request_id", "")
        if not req_id:
            return
        with self._lock:
            self._responses[req_id] = env
            evt = self._response_events.get(req_id)
        if evt is not None:
            evt.set()

    def _on_stream(self, sample, stream_name: str) -> None:
        env = self._decode(sample)
        if env is None:
            return
        source = env.get("source")            # spec §7.3: source carries robot_id
        if not source:
            return
        self._push(f"{source}/{stream_name}", env)
