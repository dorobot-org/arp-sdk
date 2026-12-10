#!/usr/bin/env python3
"""Compute a component's capabilities pin offline, for a robot-exec/2 profile (design 2026-12-06 §1.3).

    pin_capabilities.py --nav-root <Dora Nav checkout> [--robot NAV_ROBOT_ID] [--app-port] [--execution-mode]
                        [--operator-resets] [--capabilities-config NAV_CAPABILITIES_CONFIG]

Prints the pin for the profile's base component: {"api", "min_version", "digest", "component_robot"}. Give the same
inputs as the deployed run: the robot id (omit it when NAV_ROBOT_ID is unset), whether the app port is on, execution
mode, sequenced operator resets, and the NAV_CAPABILITIES_CONFIG file. The digest is nav_command's own
config_sha256 of build_capabilities(...); port numbers and instance_id are not part of it, so this offline value
equals the one the running server reports.

Read-only and offline: it loads nav_command.py from the checkout without writing bytecode, and opens no socket.
It never contacts a running robot.
"""
from __future__ import annotations

import argparse
import importlib.util
import json
import sys
import uuid
from pathlib import Path


def load_nav_command(root: Path):
    path = root / "modules/interface/nav_command/nav_command.py"
    if not path.is_file():
        raise SystemExit(f"no nav_command.py under {root}")
    sys.dont_write_bytecode = True
    spec = importlib.util.spec_from_file_location("nav_command_pinned", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def nav_pin(root: Path, *, robot=None, app_port=False, execution_mode=False, operator_resets=False, config=None):
    nc = load_nav_command(root)
    loaded = nc.load_capabilities_config(str(config)) if config else None
    # Placeholder ports and instance: neither is hashed.
    caps = nc.build_capabilities(robot, uuid.uuid4(), operator_port=1, app_port=2 if app_port else None,
                                 config=loaded, execution_mode=execution_mode, operator_resets=operator_resets)
    major, minor = (int(x) for x in caps["version"].split("."))
    return dict(api=caps["api"], min_version=[major, minor], digest=caps["config_sha256"], component_robot=robot)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--nav-root", required=True, type=Path)
    parser.add_argument("--robot", default=None, help="NAV_ROBOT_ID of the deployed run (omit when unset)")
    parser.add_argument("--app-port", action="store_true", help="the app port is on (NAV_API_PORT not off)")
    parser.add_argument("--execution-mode", action="store_true")
    parser.add_argument("--operator-resets", action="store_true")
    parser.add_argument("--capabilities-config", type=Path, default=None)
    a = parser.parse_args(argv)
    print(json.dumps(nav_pin(a.nav_root, robot=a.robot, app_port=a.app_port, execution_mode=a.execution_mode,
                             operator_resets=a.operator_resets, config=a.capabilities_config)))


if __name__ == "__main__":
    main()
