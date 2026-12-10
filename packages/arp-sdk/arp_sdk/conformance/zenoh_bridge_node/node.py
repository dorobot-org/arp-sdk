"""open-robot-conformance zenoh-bridge — bridges dora I/O ↔ Zenoh keyexpressions.

For real-zenoh-transport conformance testing. Mirrors a vendor node's
four output streams (cmd_response, capabilities, state, safety_event)
into per-robot Zenoh keyexpressions, and forwards Zenoh cmd_request
PUTs back into the dora dataflow.

Used by ``arp_sdk.conformance.transports.zenoh_transport.ZenohTransport``
to drive a vendor node under conformance via a real network transport.

This module is testing-only Python; the production zenoh-bridge is a
Rust binary. Both honor the same dora
plugin.yaml shape, so a future Rust replacement is drop-in.

Mode C SAFETY: imports only zenoh + pyarrow + stdlib at module level.
No vendor SDKs, no open_robot_app runtime types. ``dora`` is lazy-imported
inside ``main()`` so import-time consumers (e.g. unit tests) do not
require dora-rs.

Keyexpression layout (per-robot scoping, spec §6 line 100):

    robot/<robot_id>/cmd/request    (harness  -> bridge -> dora cmd_request)
    robot/<robot_id>/cmd/response   (dora cmd_response -> bridge -> harness)
    robot/<robot_id>/capabilities   (dora capabilities -> bridge -> harness)
    robot/<robot_id>/state          (dora state        -> bridge -> harness)
    robot/<robot_id>/safety_event   (dora safety_event -> bridge -> harness)
"""

from __future__ import annotations

import json
import logging
import os
import threading
from typing import Any, Optional

import pyarrow as pa
import zenoh

logger = logging.getLogger(__name__)


# Dora input port -> Zenoh keyexpression suffix.
# Kept module-level so unit tests can assert the mapping without
# instantiating the class or opening a zenoh session.
_PORT_TO_KEY_SUFFIX: dict[str, str] = {
    "cmd_response": "cmd/response",
    "capabilities": "capabilities",
    "state": "state",
    "safety_event": "safety_event",
}


def _build_zenoh_config() -> zenoh.Config:
    """Loopback-only zenoh config — no multicast, no gossip.

    Reads:
      ZENOH_LISTEN_ENDPOINT   (default ``tcp/127.0.0.1:0`` — ephemeral)
      ZENOH_CONNECT_ENDPOINTS (comma-separated; default empty)

    Multicast + gossip are explicitly disabled so conformance runs do
    not see traffic from other zenoh sessions on the LAN.
    """
    listen = os.environ.get("ZENOH_LISTEN_ENDPOINT", "tcp/127.0.0.1:0")
    connect_raw = os.environ.get("ZENOH_CONNECT_ENDPOINTS", "").strip()
    connect = [s.strip() for s in connect_raw.split(",") if s.strip()]
    conf_json = json.dumps({
        "scouting": {
            "multicast": {"enabled": False},
            "gossip": {"enabled": False},
        },
        "listen": {"endpoints": [listen] if listen else []},
        "connect": {"endpoints": connect},
    })
    return zenoh.Config.from_json5(conf_json)


def _decode_dora_value(value: Any) -> Optional[dict]:
    """Decode a dora INPUT event's pyarrow value to a JSON object.

    Returns ``None`` on any failure — the caller decides whether to
    log/drop. The vendor reference nodes wrap envelopes as
    ``pa.array([json.dumps(env)])``, so we expect a single-element
    string array, but we tolerate dict items too (some testbeds
    round-trip differently).
    """
    if value is None:
        return None
    try:
        decoded = value.to_pylist() if hasattr(value, "to_pylist") else list(value)
    except Exception:  # noqa: BLE001 — defensive
        return None
    if not decoded:
        return None
    raw = decoded[0]
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, (bytes, bytearray)):
        try:
            raw = raw.decode("utf-8")
        except UnicodeDecodeError:
            return None
    if isinstance(raw, str):
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            return None
    return None


class ZenohBridgeNode:
    """State holder for the bridge. ``main()`` drives the dora event
    loop; zenoh callbacks fire on zenoh-managed threads.
    """

    ROBOT_ID_ENV_VAR = "ROBOT_ID"
    KEY_PREFIX_ENV_VAR = "ZENOH_KEY_PREFIX"
    CAPABILITIES_REPUBLISH_ENV_VAR = "ZENOH_BRIDGE_CAPABILITIES_REPUBLISH_S"

    def __init__(self) -> None:
        self._robot_id = os.environ.get(self.ROBOT_ID_ENV_VAR, "")
        if not self._robot_id:
            raise RuntimeError(
                f"{self.ROBOT_ID_ENV_VAR} env var must be set for the "
                f"zenoh_bridge_node — it identifies the bridge instance"
            )
        # Per spec §6.1 (lines 90 + 100): two valid topology patterns.
        #   - Per-instance (default): robot/<robot_id>/cmd/request etc.
        #     One bridge per robot; harness scopes by keyexpr.
        #   - Shared (fleet): robot/cmd/request etc. — all bridges
        #     subscribe to the same key; the vendor node's on_event
        #     filters by envelope.target. This is what spec §6.1
        #     describes as the canonical multi-robot deployment.
        # Switch via ZENOH_KEY_PREFIX env var. Default: per-instance.
        custom_prefix = os.environ.get(self.KEY_PREFIX_ENV_VAR, "").strip()
        if custom_prefix:
            self._key_prefix = custom_prefix.rstrip("/")
        else:
            self._key_prefix = f"robot/{self._robot_id}"
        self._session: Optional[zenoh.Session] = None
        self._cmd_request_sub: Optional[zenoh.Subscriber] = None
        self._dora_node: Optional[Any] = None
        # Per-output-port publisher (suffix -> publisher).
        self._publishers: dict[str, Any] = {}

        # Capabilities re-publish (env-gated, default OFF). Vendor nodes
        # publish capabilities ONCE at startup (spec §12.1) which is
        # before any subscriber may have peered to the bridge. Zenoh is
        # not a retained-message bus, so first-PUT messages are lost if
        # no peer is connected at PUT time.
        #
        # Setting ZENOH_BRIDGE_CAPABILITIES_REPUBLISH_S=N>0 caches the
        # most recent capabilities envelope and re-publishes it every N
        # seconds, so any late-joining subscriber catches it within one
        # interval. Useful for operational deployments where the SDK
        # consumer may start AFTER the dora dataflow.
        #
        # Default 0 (disabled) — preserves spec §12.1 "advert published
        # exactly once on init" semantics for conformance runs.
        try:
            self._republish_period_s = float(
                os.environ.get(self.CAPABILITIES_REPUBLISH_ENV_VAR, "0")
            )
        except ValueError:
            self._republish_period_s = 0.0
        self._cached_capabilities_bytes: Optional[bytes] = None
        self._cache_lock = threading.Lock()
        self._republish_stop = threading.Event()
        self._republish_thread: Optional[threading.Thread] = None

    # ---- public introspection (used by tests) ----

    @property
    def robot_id(self) -> str:
        return self._robot_id

    @property
    def key_prefix(self) -> str:
        return self._key_prefix

    # ---- zenoh lifecycle ----

    def open_zenoh(self) -> None:
        """Open the zenoh session and declare publishers for all four
        output streams.

        Publishers are declared up-front so that the harness side, which
        is already subscribed (subscribe-before-publish, see
        ZenohTransport), receives messages from the very first PUT.
        """
        conf = _build_zenoh_config()
        self._session = zenoh.open(conf)
        logger.info(
            "zenoh session opened; key_prefix=%s", self._key_prefix
        )
        for suffix in _PORT_TO_KEY_SUFFIX.values():
            key = f"{self._key_prefix}/{suffix}"
            self._publishers[suffix] = self._session.declare_publisher(key)

    def attach_dora(self, dora_node: Any) -> None:
        """Bind a dora.Node and declare the cmd_request subscriber.

        Subscriber is declared AFTER ``dora_node`` is attached so the
        callback always has a target to forward to.
        """
        self._dora_node = dora_node
        if self._session is None:
            raise RuntimeError("open_zenoh() must be called before attach_dora()")
        key = f"{self._key_prefix}/cmd/request"
        self._cmd_request_sub = self._session.declare_subscriber(
            key, self._on_zenoh_cmd_request,
        )
        logger.info("zenoh subscriber attached on %s", key)

    def attach_publisher(self, suffix: str, publisher: Any) -> None:
        """Test seam: inject a fake publisher for one keyexpression suffix.

        Lets unit tests exercise ``handle_dora_event`` without opening a
        real zenoh session. Acceptable suffix values: those in
        ``_PORT_TO_KEY_SUFFIX.values()``.
        """
        self._publishers[suffix] = publisher

    def attach_dora_node_only(self, dora_node: Any) -> None:
        """Test seam: attach a dora_node stub without declaring a
        zenoh subscriber. Lets unit tests exercise the
        ``_on_zenoh_cmd_request`` callback in isolation.
        """
        self._dora_node = dora_node

    # ---- zenoh -> dora forwarding ----

    def _on_zenoh_cmd_request(self, sample: Any) -> None:
        """Zenoh callback (zenoh-managed thread) — forward to dora.

        Brief: decode payload, ``dora_node.send_output(...)``. The dora
        Node.send_output is documented thread-safe.
        """
        if self._dora_node is None:
            return
        try:
            payload_bytes = sample.payload.to_bytes()
            envelope = json.loads(payload_bytes.decode("utf-8"))
        except Exception:
            logger.exception("zenoh-bridge: failed to decode cmd_request payload")
            return
        try:
            self._dora_node.send_output(
                "cmd_request",
                pa.array([json.dumps(envelope)]),
            )
        except Exception:
            logger.exception("zenoh-bridge: failed to forward cmd_request to dora")

    # ---- dora -> zenoh forwarding ----

    def handle_dora_event(self, event: dict, dora_node: Any) -> None:
        """Dispatch one dora INPUT event to the matching zenoh
        publisher.

        ``dora_node`` is accepted for protocol parity with
        ConformanceDriverNode but is unused here (the bridge does not
        emit back into dora in response to its own inputs).

        Non-INPUT events and inputs on unmapped ports are silently
        dropped. Undecodable payloads are silently dropped (matches
        driver_node behaviour).

        DIAGNOSTIC: set ZENOH_BRIDGE_TRACE=1 in env to surface every
        event the bridge sees (type, id, decode-success, PUT-success).
        Useful when capabilities/state aren't reaching the harness side
        and we need to know whether the bridge is even being called.
        """
        trace = os.environ.get("ZENOH_BRIDGE_TRACE", "0") == "1"
        if trace:
            logger.info(
                "TRACE: event type=%r id=%r has_value=%s",
                event.get("type"), event.get("id"), event.get("value") is not None,
            )
        if event.get("type") != "INPUT":
            return
        eid = event.get("id")
        if eid is None:
            return
        suffix = _PORT_TO_KEY_SUFFIX.get(eid)
        if suffix is None:
            logger.debug("zenoh-bridge: ignoring unmapped port %r", eid)
            return
        envelope = _decode_dora_value(event.get("value"))
        if envelope is None:
            if trace:
                logger.info("TRACE: decode returned None for id=%r", eid)
            return
        publisher = self._publishers.get(suffix)
        if publisher is None:
            logger.warning(
                "zenoh-bridge: no publisher registered for suffix %r", suffix
            )
            return
        try:
            payload = json.dumps(envelope).encode("utf-8")
            publisher.put(payload)
            if trace:
                logger.info(
                    "TRACE: PUT ok suffix=%r key=%s/%s bytes=%d",
                    suffix, self._key_prefix, suffix, len(payload),
                )
        except Exception:
            logger.exception(
                "zenoh-bridge: PUT failed on suffix %r", suffix
            )
            return
        # Cache capabilities for periodic re-publish (env-gated; see __init__).
        # Cached AFTER successful PUT so we don't broadcast a stale advert if
        # the very first one failed for some reason.
        if suffix == "capabilities":
            with self._cache_lock:
                self._cached_capabilities_bytes = payload

    def start_capabilities_republish(self) -> None:
        """Start the periodic capabilities re-publish worker if enabled.

        No-op when ``ZENOH_BRIDGE_CAPABILITIES_REPUBLISH_S`` is 0 (default).
        Idempotent.
        """
        if self._republish_period_s <= 0:
            return
        if self._republish_thread is not None:
            return
        self._republish_stop.clear()
        self._republish_thread = threading.Thread(
            target=self._republish_loop,
            name="zenoh-bridge-capabilities-republish",
            daemon=True,
        )
        self._republish_thread.start()
        logger.info(
            "capabilities re-publish enabled at %.2fs interval",
            self._republish_period_s,
        )

    def _republish_loop(self) -> None:
        """Worker: re-publish the cached capabilities envelope on a fixed
        interval. Skips if cache is still empty (no capabilities seen yet).
        """
        trace = os.environ.get("ZENOH_BRIDGE_TRACE", "0") == "1"
        while not self._republish_stop.wait(self._republish_period_s):
            with self._cache_lock:
                payload = self._cached_capabilities_bytes
            if payload is None:
                continue
            publisher = self._publishers.get("capabilities")
            if publisher is None:
                continue
            try:
                publisher.put(payload)
                if trace:
                    logger.info(
                        "TRACE: capabilities re-publish bytes=%d",
                        len(payload),
                    )
            except Exception:
                logger.exception(
                    "zenoh-bridge: capabilities re-publish failed"
                )

    def close(self) -> None:
        """Tear down zenoh subscriber + publishers + session. Idempotent.

        Subscribers/publishers are released implicitly when the session
        closes, but we ``undeclare`` explicitly for cleanliness.
        """
        # Stop the capabilities re-publish worker before tearing down
        # the publishers it writes to.
        self._republish_stop.set()
        if self._republish_thread is not None:
            self._republish_thread.join(timeout=2.0)
            self._republish_thread = None
        if self._cmd_request_sub is not None:
            try:
                self._cmd_request_sub.undeclare()
            except Exception:
                logger.debug("zenoh subscriber undeclare failed", exc_info=True)
            self._cmd_request_sub = None
        for suffix, pub in list(self._publishers.items()):
            try:
                pub.undeclare()
            except Exception:
                logger.debug(
                    "zenoh publisher undeclare failed (%s)", suffix, exc_info=True
                )
        self._publishers.clear()
        if self._session is not None:
            try:
                self._session.close()
            except Exception:
                logger.exception("zenoh session close failed")
            self._session = None


def main() -> None:
    """Dora-rs entry point.

    Sequence:
      1. open zenoh session + declare publishers (subscribe-before-
         publish is the harness's responsibility; we just need our
         publishers up first)
      2. construct dora.Node (lazy import — keeps the module Mode-C safe)
      3. declare the cmd_request zenoh subscriber after binding the
         dora_node so the callback always has a target
      4. drive the dora event loop, forwarding each INPUT to zenoh
      5. on shutdown, close zenoh subscribers/publishers/session and
         the dora node (the latter is closed by dora itself when its
         iterator exits)
    """
    logging.basicConfig(level=os.environ.get("LOG_LEVEL", "INFO"))
    bridge = ZenohBridgeNode()
    bridge.open_zenoh()
    # Import dora lazily so import-time consumers (e.g. unit tests that
    # only need handle_dora_event) do not require dora-rs installed.
    from dora import Node  # noqa: PLC0415
    dora_node = Node()
    bridge.attach_dora(dora_node)
    bridge.start_capabilities_republish()  # no-op unless env enables it
    try:
        for event in dora_node:
            try:
                bridge.handle_dora_event(event, dora_node)
            except Exception:
                logger.exception("zenoh-bridge failed on event")
    finally:
        bridge.close()


if __name__ == "__main__":
    main()
