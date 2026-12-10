"""Generate dora dataflow YAMLs for conformance testing.

Two flavors:

  generate_dataflow_yaml — driver_node (Unix-domain-socket bridge)
      + vendor_node. Wires:
          conformance_driver/cmd_request  ->  vendor_node/cmd_request
          vendor_node/cmd_response        ->  conformance_driver/cmd_response
          vendor_node/capabilities        ->  conformance_driver/capabilities
          vendor_node/state               ->  conformance_driver/state
          vendor_node/safety_event        ->  conformance_driver/safety_event

  generate_zenoh_dataflow_yaml — zenoh_bridge_node + vendor_node.
      Same wiring as above, just with ``zenoh_bridge`` as the bridge
      node id; the bridge talks to the harness over Zenoh
      keyexpressions instead of a Unix socket. Vendor side is
      identical, only the bridge node differs.

The bridge entrypoints are this package's
``arp_sdk.conformance.{driver_node,zenoh_bridge_node}.__main__``
files (resolved to their absolute paths so dora can load them
without PYTHONPATH gymnastics). The vendor_node entrypoint and env
vars are caller-supplied in both cases.
"""

from __future__ import annotations

import os
import tempfile
from pathlib import Path
from typing import Optional

import yaml


def package_root() -> str:
    """Directory holding the importable ``arp_sdk`` package."""
    return str(Path(__file__).resolve().parents[3])


def _node_exec(script_path: str, python_executable: Optional[str]) -> dict:
    """How dora should launch a Python node.

    Given no interpreter, dora runs a bare ``.py`` path with whatever Python it
    resolves itself, which is not necessarily the one running the harness.
    Naming the interpreter explicitly (``path: <python>``, ``args: <script>``)
    keeps the node in the caller's environment, so the dora binding, pyarrow
    and this package are the versions the caller installed.
    """
    if python_executable is None:
        return {"path": script_path}
    return {"path": python_executable, "args": script_path}


def _with_pythonpath(env: dict) -> dict:
    """Prepend this package's root to the node's PYTHONPATH.

    An installed copy of ``arp_sdk`` elsewhere on the interpreter's path
    would otherwise shadow this one, and the failure reads oddly: the package
    imports fine, but a submodule that exists only here does not.
    """
    out = dict(env)
    existing = out.get("PYTHONPATH")
    out["PYTHONPATH"] = f"{package_root()}{os.pathsep}{existing}" if existing else package_root()
    return out


def _vendor_inputs(vendor_tick_ms: Optional[int]) -> dict:
    inputs = {"cmd_request": "conformance_driver/cmd_request"}
    if vendor_tick_ms is not None:
        inputs["tick"] = f"dora/timer/millis/{int(vendor_tick_ms)}"
    return inputs


def driver_main_path() -> str:
    """Absolute filesystem path to the conformance_driver dora entrypoint.

    Resolves to ``arp_sdk/conformance/driver_node/__main__.py``.
    """
    return str(Path(__file__).resolve().parents[1] / "driver_node" / "__main__.py")


def zenoh_bridge_main_path() -> str:
    """Absolute filesystem path to the zenoh_bridge_node dora entrypoint.

    Resolves to ``arp_sdk/conformance/zenoh_bridge_node/__main__.py``.
    """
    return str(
        Path(__file__).resolve().parents[1] / "zenoh_bridge_node" / "__main__.py"
    )


def sim_vendor_main_path() -> str:
    """Absolute path to the simulated vendor node's dora entrypoint.

    Resolves to ``arp_sdk/conformance/sim_vendor_node/__main__.py``.
    """
    return str(
        Path(__file__).resolve().parents[1] / "sim_vendor_node" / "__main__.py"
    )


def generate_dataflow_yaml(
    *,
    vendor_node_main_path: str,
    vendor_env: dict,
    control_socket_path: str,
    vendor_tick_ms: Optional[int] = None,
    python_executable: Optional[str] = None,
    out_path: Optional[str] = None,
) -> str:
    """Build a dataflow YAML wiring conformance_driver + vendor_node.

    Args:
        vendor_node_main_path: absolute path to the vendor's ``__main__.py``
            (e.g. ``tools/vendor_entrypoints/agibot_a2_main.py``, which is the
            dora-runnable wrapper around the externally-installed
            ``demo_navi_node`` package).
        vendor_env: environment variables for the vendor node process
            (ROBOT_ID, HEARTBEAT_TIMEOUT_MS, ROBOT_NAVI_DISABLE_ROSPY, etc.).
        control_socket_path: filesystem path the driver_node should bind
            its Unix domain socket on. Injected into the driver_node env as
            CONFORMANCE_CONTROL_SOCKET.
        vendor_tick_ms: when set, wires a ``tick`` input from
            ``dora/timer/millis/<n>`` into the vendor node. A node whose
            watchdog runs on its own thread needs this: dora outputs may only
            be sent from the event loop, so without a timer a safety event
            raised while no request is in flight has no opportunity to leave
            the process. Omitted by default, since a node driven purely by
            requests does not need waking.
        out_path: optional explicit output path. When None, writes to a
            tempfile (caller is responsible for cleanup).

    Returns:
        Absolute path to the written YAML file.
    """
    driver_main = driver_main_path()

    dataflow = {
        "nodes": [
            {
                "id": "conformance_driver",
                **_node_exec(driver_main, python_executable),
                "env": _with_pythonpath({"CONFORMANCE_CONTROL_SOCKET": control_socket_path}),
                "inputs": {
                    "cmd_response": "vendor_node/cmd_response",
                    "capabilities": "vendor_node/capabilities",
                    "state": "vendor_node/state",
                    "safety_event": "vendor_node/safety_event",
                },
                "outputs": ["cmd_request"],
            },
            {
                "id": "vendor_node",
                **_node_exec(vendor_node_main_path, python_executable),
                "env": _with_pythonpath(vendor_env),
                "inputs": _vendor_inputs(vendor_tick_ms),
                "outputs": [
                    "cmd_response",
                    "capabilities",
                    "state",
                    "safety_event",
                ],
            },
        ],
    }

    if out_path is None:
        fd, out_path = tempfile.mkstemp(suffix=".yml", prefix="open-robot-conformance-")
        os.close(fd)
    with open(out_path, "w") as f:
        yaml.safe_dump(dataflow, f, sort_keys=False)
    return out_path


def generate_zenoh_dataflow_yaml(
    *,
    vendor_node_main_path: str,
    vendor_env: dict,
    robot_id: str,
    harness_listen_endpoint: str,
    python_executable: Optional[str] = None,
    out_path: Optional[str] = None,
) -> str:
    """Build a dataflow YAML wiring zenoh_bridge + vendor_node.

    Mirrors ``generate_dataflow_yaml`` but uses the zenoh_bridge_node
    as the bridge — the harness talks to it over Zenoh
    keyexpressions instead of a Unix socket.

    Args:
        vendor_node_main_path: absolute path to the vendor's
            ``__main__.py``.
        vendor_env: environment variables for the vendor node process
            (ROBOT_ID, HEARTBEAT_TIMEOUT_MS, etc.). Note: the bridge
            also receives ROBOT_ID via its own env (so both halves of
            the bridge agree on the per-robot key prefix).
        robot_id: per-robot scope for the zenoh keyexpression prefix.
            Injected into the bridge node's env as ROBOT_ID.
        harness_listen_endpoint: TCP endpoint string the harness side
            is listening on (e.g. ``tcp/127.0.0.1:47123``). The bridge
            connects out to this endpoint to peer with the harness.
            Injected into the bridge env as ZENOH_CONNECT_ENDPOINTS.
        out_path: optional explicit output path. When None, writes to
            a tempfile (caller is responsible for cleanup).

    Returns:
        Absolute path to the written YAML file.
    """
    bridge_main = zenoh_bridge_main_path()

    dataflow = {
        "nodes": [
            {
                "id": "zenoh_bridge",
                **_node_exec(bridge_main, python_executable),
                "env": {
                    "ROBOT_ID": robot_id,
                    "ZENOH_CONNECT_ENDPOINTS": harness_listen_endpoint,
                },
                "inputs": {
                    "cmd_response": "vendor_node/cmd_response",
                    "capabilities": "vendor_node/capabilities",
                    "state": "vendor_node/state",
                    "safety_event": "vendor_node/safety_event",
                },
                "outputs": ["cmd_request"],
            },
            {
                "id": "vendor_node",
                **_node_exec(vendor_node_main_path, python_executable),
                "env": _with_pythonpath(vendor_env),
                "inputs": {
                    "cmd_request": "zenoh_bridge/cmd_request",
                },
                "outputs": [
                    "cmd_response",
                    "capabilities",
                    "state",
                    "safety_event",
                ],
            },
        ],
    }

    if out_path is None:
        fd, out_path = tempfile.mkstemp(
            suffix=".yml", prefix="open-robot-conformance-zenoh-"
        )
        os.close(fd)
    with open(out_path, "w") as f:
        yaml.safe_dump(dataflow, f, sort_keys=False)
    return out_path


def _node_id_safe(robot_id: str) -> str:
    """Translate a robot_id into a dora-node-id-safe token.

    Dora prefers ``[A-Za-z0-9_]`` for node IDs; robot_ids commonly use
    hyphens (``demo-navi-001``). Replace hyphens with underscores so node
    IDs like ``vendor_demo_navi_001`` are accepted by dora's parser.
    """
    return robot_id.replace("-", "_")


def generate_fleet_dataflow_yaml(
    *,
    robots: list[dict],
    harness_listen_endpoint: str,
    key_prefix: str = "robot",
    out_path: Optional[str] = None,
) -> str:
    """Build a multi-vendor dataflow YAML for the fleet integration test.

    Spec §6.1 (lines 90 + 100) describes the shared-topic deployment:
    multiple vendor nodes share ``robot/cmd/request`` and
    ``robot/cmd/response``; routing happens by the ``target`` field in
    the envelope, not by topic. This template generator produces one
    (vendor, zenoh-bridge) pair per robot, with every bridge sharing
    the same Zenoh keyexpression prefix (``ZENOH_KEY_PREFIX``).

    Each entry in ``robots`` must be a dict with:
        - ``vendor_main_path``: absolute path to the vendor's
          ``__main__.py``
        - ``robot_id``: per-robot scope (passed to both the vendor and
          the bridge as ``ROBOT_ID``)
        - ``env``: vendor-specific env vars (e.g. ``A2_FAKE_HTTP=1``,
          ``ROBOT_NAVI_DISABLE_RC=1``). ``ROBOT_ID`` is force-set by this
          generator so callers do not need to repeat it here.

    Dora node id scheme (``-`` replaced with ``_``):
        - ``vendor_<robot_id_underscored>``
        - ``bridge_<robot_id_underscored>``

    Wiring is local per pair: vendor outputs flow to that pair's
    bridge; bridge cmd_request flows to that pair's vendor. There is
    no cross-pair dora wiring — every node-to-node link inside dora
    stays within its own robot pair. The cross-vendor visibility comes
    from the shared ``ZENOH_KEY_PREFIX`` at the zenoh layer.

    Args:
        robots: per-robot specs (see above).
        harness_listen_endpoint: TCP endpoint string the harness side
            listens on (e.g. ``tcp/127.0.0.1:47123``). Each bridge
            connects out to this single endpoint via
            ``ZENOH_CONNECT_ENDPOINTS``.
        key_prefix: shared zenoh keyexpression prefix for all bridges
            (default ``robot``). Per spec §6.1 line 100 the canonical
            shared-fleet prefix is just ``robot/``.
        out_path: optional explicit output path. When None, writes to
            a tempfile (caller is responsible for cleanup).

    Returns:
        Absolute path to the written YAML file.
    """
    if not robots:
        raise ValueError("generate_fleet_dataflow_yaml: robots must be non-empty")

    bridge_main = zenoh_bridge_main_path()
    nodes: list[dict] = []

    for spec in robots:
        try:
            vendor_main_path = spec["vendor_main_path"]
            robot_id = spec["robot_id"]
        except KeyError as exc:
            raise ValueError(
                f"generate_fleet_dataflow_yaml: each robot entry must "
                f"contain 'vendor_main_path' and 'robot_id'; missing {exc}"
            ) from exc
        vendor_env = dict(spec.get("env", {}))
        # ROBOT_ID is authoritative — force-set to the robot_id from
        # the spec so a stale env value cannot diverge the vendor and
        # bridge identities.
        vendor_env["ROBOT_ID"] = robot_id

        slug = _node_id_safe(robot_id)
        vendor_node_id = f"vendor_{slug}"
        bridge_node_id = f"bridge_{slug}"

        nodes.append({
            "id": bridge_node_id,
            "path": bridge_main,
            "env": {
                "ROBOT_ID": robot_id,
                "ZENOH_KEY_PREFIX": key_prefix,
                "ZENOH_CONNECT_ENDPOINTS": harness_listen_endpoint,
            },
            "inputs": {
                "cmd_response": f"{vendor_node_id}/cmd_response",
                "capabilities": f"{vendor_node_id}/capabilities",
                "state": f"{vendor_node_id}/state",
                "safety_event": f"{vendor_node_id}/safety_event",
            },
            "outputs": ["cmd_request"],
        })
        nodes.append({
            "id": vendor_node_id,
            "path": vendor_main_path,
            "env": vendor_env,
            "inputs": {
                "cmd_request": f"{bridge_node_id}/cmd_request",
            },
            "outputs": [
                "cmd_response",
                "capabilities",
                "state",
                "safety_event",
            ],
        })

    dataflow = {"nodes": nodes}

    if out_path is None:
        fd, out_path = tempfile.mkstemp(
            suffix=".yml", prefix="open-robot-conformance-fleet-"
        )
        os.close(fd)
    with open(out_path, "w") as f:
        yaml.safe_dump(dataflow, f, sort_keys=False)
    return out_path
