"""FleetClient -- discover robots via the capabilities stream; dispatch typed
commands via RobotProxy. Talks to robots through an injected Transport
(ZenohTransport by default); owns the catalog and protocol interpretation, not
the wire."""

from __future__ import annotations

import logging
import threading
import time
from typing import Iterator, Optional

from arp_sdk.transport import Transport, TransportTimeout
from arp_sdk.errors import (
    FleetTimeoutError,
    RobotNotFoundError,
    RobotResponseError,
)
from arp_sdk.fleet._proxy import RobotProxy
from arp_sdk.fleet._types import Capabilities

logger = logging.getLogger(__name__)


class FleetClient:
    """Connect to a fleet through a Transport; build a live capabilities
    catalog; dispatch typed commands to robots via RobotProxy.

    Construction (pass exactly one of):
      * ``transport=<Transport>``                       -- inject any transport
      * ``zenoh_endpoint="tcp/host:7447"``              -- listen (default zenoh)
      * ``connect_to=["tcp/host:7447"]``                -- connect out (zenoh)
      * ``config=<zenoh.Config>``                       -- full zenoh control
    """

    def __init__(
        self,
        *,
        transport: Optional[Transport] = None,
        zenoh_endpoint: Optional[str] = None,
        connect_to: Optional[list] = None,
        config=None,
        key_prefix: str = "robot",
        connect_timeout_s: float = 10.0,
    ) -> None:
        zenoh_modes = [bool(zenoh_endpoint), bool(connect_to), config is not None]
        if sum([transport is not None] + zenoh_modes) != 1:
            raise ValueError(
                "FleetClient requires exactly one of transport=, zenoh_endpoint=, "
                "connect_to=, or config="
            )
        if transport is not None:
            self._transport = transport
        else:
            from arp_sdk.fleet._zenoh_transport import ZenohTransport
            self._transport = ZenohTransport.from_endpoint(
                zenoh_endpoint=zenoh_endpoint, connect_to=connect_to,
                config=config, key_prefix=key_prefix)
        self._connect_timeout_s = float(connect_timeout_s)

        self._lock = threading.Lock()
        self._catalog: dict = {}                 # robot_id -> Capabilities
        self._discovery: Optional[threading.Thread] = None
        self._stop = threading.Event()

    @classmethod
    def discover(cls, *, multicast: bool = True, connect_to: Optional[list] = None,
                 key_prefix: str = "robot", connect_timeout_s: float = 10.0) -> "FleetClient":
        """Build a client that finds its robot instead of being told where it is.

        open-robot-stack v1.3 §15.5. Returns an *unopened* client; entering the
        context connects, exactly as the endpoint-addressed constructors do.

        Internally this supplies the existing ``config=`` construction path, so
        the invariant that exactly one of ``transport``, ``zenoh_endpoint``,
        ``connect_to`` or ``config`` is given still holds and no existing caller
        changes.

        ``connect_to`` is the §15.6 fallback: an explicit endpoint used when
        scouting cannot work. It belongs to deployment configuration, never to
        application source -- an application that names an address has given up
        the portability this method exists to provide.
        """
        from arp_sdk.discovery.announcer import scout_config
        return cls(config=scout_config(multicast=multicast, connect=connect_to),
                   key_prefix=key_prefix, connect_timeout_s=connect_timeout_s)

    def wait_for_single_robot(self, timeout_s: float = 5.0):
        """Wait for exactly one logical robot, then return a proxy for it.

        Fails closed on more than one (§15.5): selecting one of two would
        command a robot the caller never chose.

        Presence is what is awaited here. A capability-dependent call on the
        returned proxy additionally needs that robot's advert to have arrived,
        which is the data plane's business and not discovery's.
        """
        from arp_sdk.discovery.browser import DiscoveryBrowser
        from arp_sdk.fleet._proxy import RobotProxy

        session = getattr(self._transport, "session", None)
        browser = DiscoveryBrowser(session=session)
        browser.start()
        try:
            robot_id = browser.wait_for_single_robot(timeout_s=timeout_s)
        finally:
            browser.close()
        return RobotProxy(self, robot_id)

    def discovery_diagnostics(self, settle_s: float = 1.0) -> dict:
        """Programmatic §15.9 report. The robot-stack CLI wraps this."""
        import time as _time
        from arp_sdk.discovery.browser import DiscoveryBrowser
        browser = DiscoveryBrowser(session=getattr(self._transport, "session", None))
        browser.start()
        try:
            _time.sleep(settle_s)
            return browser.diagnostics()
        finally:
            browser.close()

    # ---- context manager ----
    def __enter__(self) -> "FleetClient":
        self._transport.connect()
        self._stop.clear()
        self._discovery = threading.Thread(
            target=self._discover, name="fleet-discovery", daemon=True)
        self._discovery.start()
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self._stop.set()
        self._transport.close()          # ends the capabilities iterator
        if self._discovery is not None:
            self._discovery.join(timeout=2.0)
            self._discovery = None
        return None

    def _discover(self) -> None:
        for advert in self._transport.subscribe("capabilities"):
            if self._stop.is_set():
                return
            try:
                caps = Capabilities.from_advert(advert)
            except ValueError:
                logger.debug("capabilities missing required fields: %r", advert)
                continue
            with self._lock:
                self._catalog[caps.robot_id] = caps

    # ---- discovery ----
    def robots(self) -> list:
        with self._lock:
            return sorted(self._catalog.keys())

    def wait_for_robots(self, robot_ids: list, *, timeout_s: float = 10.0) -> bool:
        deadline = time.monotonic() + float(timeout_s)
        wanted = set(robot_ids)
        while True:
            with self._lock:
                if wanted <= set(self._catalog.keys()):
                    return True
            if time.monotonic() >= deadline:
                return False
            time.sleep(0.05)

    def __getitem__(self, robot_id: str) -> RobotProxy:
        with self._lock:
            if robot_id not in self._catalog:
                known = sorted(self._catalog.keys())
                raise RobotNotFoundError(
                    f"no capabilities advert for {robot_id!r} yet; known: {known}")
        return RobotProxy(self, robot_id)

    def robot(self, robot_id: str) -> RobotProxy:
        return self[robot_id]

    # ---- internals used by RobotProxy (unchanged signatures) ----
    def _get_capabilities(self, robot_id: str) -> Capabilities:
        with self._lock:
            caps = self._catalog.get(robot_id)
        if caps is None:
            raise RobotNotFoundError(
                f"no capabilities advert for {robot_id!r}; known: {self.robots()}")
        return caps

    def _send_and_wait(self, envelope: dict, *, timeout_s: float) -> dict:
        try:
            response = self._transport.send(envelope, timeout_s=timeout_s)
        except TransportTimeout as e:
            raise FleetTimeoutError(
                f"no cmd_response for verb={envelope['verb']!r} "
                f"target={envelope['target']!r} request_id={envelope['request_id']!r} "
                f"within {timeout_s}s") from e
        if not response.get("ok"):
            raise RobotResponseError(
                code=str(response.get("code") or "INTERNAL"),
                msg=str(response.get("msg") or ""),
                robot_id=envelope["target"],
                verb=envelope["verb"],
                details=dict(response.get("data") or {}),
            )
        return dict(response.get("data") or {})

    def _subscribe_stream(
        self, robot_id: str, stream_name: str, *, timeout_s: Optional[float],
        stop=None,
    ) -> Iterator[dict]:
        return self._transport.subscribe(f"{robot_id}/{stream_name}",
                                         timeout_s=timeout_s, stop=stop)
