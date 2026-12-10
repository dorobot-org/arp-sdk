"""Regenerate vectors.json from the two owners' own capabilities builders (offline, read-only).

    python generate_vectors.py --nav-root <Dora Nav checkout> --arm-root <dora-moveit checkout> > vectors.json

The Nav root must be at the commit recorded in NAV_SOURCE and the dora-moveit root at ARM_SOURCE (aaa8af1, dora-moveit
master with arm-exec/2 merged; its unmanaged payload is byte-identical to the first read, eccb451).
Both builders are pure functions: nothing here opens a socket or contacts a robot. Run it with an interpreter that
has numpy, pyarrow and PyYAML (dora-moveit imports them). The invalid vectors are edits of the valid ones.
"""
from __future__ import annotations

import argparse
import copy
import json
import sys
from pathlib import Path

NAV_SOURCE = dict(repo="Dora Nav", branch="feat/nav-api-1-5-capabilities", commit="2811c6e1",
                  rebased_from="08132118", function="nav_command.observed_capabilities(build_capabilities(...), None)")
ARM_SOURCE = dict(repo="dora-moveit (EPYC)", commit="aaa8af1042008908ca342a4d3daf069e1e9f50fd", first_read="eccb451",
                  function="dora_moveit.arm_api.capabilities.build_capabilities",
                  description="conformance/ref_arm_package/arms/ref_arm.arm.yaml",
                  doc="docs/ARM_API.md 'Capabilities' example (same description_sha256)")
NAV_INSTANCE = "5a0f3c2e-8d4b-4f6a-9c1e-2b7d9e0a1f34"
ARM_INSTANCE = "1e04c6eb-0c34-472c-8352-97554bff09df"   # the ARM_API.md example's instance_id
NAV_LIMITS = {"limits": {"max_linear": 0.3, "max_angular": 0.1472072816879318, "max_reverse": 0.2}}


def nav_payloads(root: Path):
    sys.path.insert(0, str(root / "modules/interface/nav_command"))
    import nav_command as nc
    common = dict(operator_port=22102, app_port=None, execution_mode=True, operator_resets=True)
    with_limits = nc.observed_capabilities(nc.build_capabilities("p4b-hunter", NAV_INSTANCE, config=NAV_LIMITS,
                                                                 **common), None)
    unverified = nc.observed_capabilities(nc.build_capabilities("p4b-hunter", NAV_INSTANCE, config=None, **common),
                                          None)
    return with_limits, unverified


def arm_payload(root: Path):
    """The arm payload and its digest input: description_sha256 hashes {description, config}, and the description
    (description_plain) is not in the payload, so the vector carries it for the SDK to recompute the digest."""
    sys.path.insert(0, str(root / "dora_moveit"))
    from dora_moveit.arm_api.capabilities import build_capabilities, description_plain
    from dora_moveit.description.arm import load_arm_description
    desc = load_arm_description(root / "dora_moveit/dora_moveit/conformance/ref_arm_package/arms/ref_arm.arm.yaml")
    plain = build_capabilities(desc, "main", "gripper", None, 30.0, 9988, 9989, ARM_INSTANCE)
    # arm-exec/2 mode: arm_command needs ARM_API_APP_PORT=off and its motion verbs list no port (ARM_EXEC.md).
    managed = build_capabilities(desc, "main", "gripper", None, 30.0, 9988, None, ARM_INSTANCE, managed=True)
    return plain, managed, description_plain(desc)


def pin(payload, *, min_version=None, robot=True):
    field = {"nav_api": "config_sha256", "arm_api": "description_sha256"}[payload["api"]]
    return dict(api=payload["api"], min_version=min_version or [int(x) for x in payload["version"].split(".")],
                digest=payload[field], component_robot=payload["robot"] if robot else None)


def edited(payload, change):
    out = copy.deepcopy(payload)
    change(out)
    return out


def main(argv=None):
    args = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    args.add_argument("--nav-root", required=True, type=Path)
    args.add_argument("--arm-root", required=True, type=Path)
    a = args.parse_args(argv)
    nav, nav_unverified = nav_payloads(a.nav_root)
    arm, arm_managed, arm_description = arm_payload(a.arm_root)
    valid = [
        dict(name="nav_api_1_5_managed_with_limits", source=NAV_SOURCE, payload=nav, pin=pin(nav),
             expect=dict(limits=dict(verified=True, max_linear=0.3, max_angular=0.1472072816879318, max_reverse=0.2,
                                     reverse=True), resources=["base"])),
        dict(name="nav_api_1_5_managed_without_limits_config", source=NAV_SOURCE, payload=nav_unverified,
             pin=pin(nav_unverified), expect=dict(limits=dict(verified=False), resources=["base"])),
        dict(name="arm_api_1_0_reference_arm_with_gripper", source=ARM_SOURCE, payload=arm, pin=pin(arm),
             description=arm_description, expect=dict(resources=["arm", "gripper"])),
        dict(name="arm_api_1_0_managed_reference_arm_with_gripper", source=dict(ARM_SOURCE, managed=True),
             payload=arm_managed, pin=pin(arm_managed), description=arm_description,
             expect=dict(resources=["arm", "gripper"])),
    ]

    def setkey(key, value):
        def change(p):
            p[key] = value
        return change

    def dropkey(key):
        def change(p):
            del p[key]
        return change

    invalid = [
        dict(name="wrong_api", payload=edited(nav, setkey("api", "arm_api")), pin=pin(nav), code="BACKEND_IDENTITY"),
        dict(name="lower_minor", payload=edited(nav, setkey("version", "1.4")), pin=pin(nav), code="BACKEND_VERSION"),
        dict(name="other_major", payload=edited(arm, setkey("version", "2.0")), pin=pin(arm), code="BACKEND_VERSION"),
        dict(name="instance_id_not_uuid4", payload=edited(arm, setkey("instance_id",
             "1e04c6eb-0c34-172c-8352-97554bff09df")), pin=pin(arm), code="BACKEND_IDENTITY"),
        dict(name="instance_id_not_canonical", payload=edited(nav, setkey("instance_id", NAV_INSTANCE.upper())),
             pin=pin(nav), code="BACKEND_IDENTITY"),
        dict(name="digest_not_hex", payload=edited(nav, setkey("config_sha256", "z" * 64)), pin=pin(nav),
             code="BACKEND_IDENTITY"),
        dict(name="digest_field_missing", payload=edited(arm, dropkey("description_sha256")), pin=pin(arm),
             code="BACKEND_IDENTITY"),
        dict(name="digest_differs_from_pin", payload=nav, pin=dict(pin(nav), digest="0" * 64),
             code="BACKEND_IDENTITY"),
        dict(name="robot_differs_from_pin", payload=arm, pin=dict(pin(arm), component_robot="other_arm"),
             code="BACKEND_IDENTITY"),
        dict(name="units_not_m_and_rad", payload=edited(nav, setkey("units", {"position": "mm", "angle": "rad"})),
             pin=pin(nav), code="BACKEND_IDENTITY"),
        dict(name="nav_limits_partly_null", payload=edited(nav, lambda p: p["limits"].update(max_reverse=None)),
             pin=pin(nav), code="BACKEND_IDENTITY"),
        dict(name="nav_resource_not_base", payload=edited(nav, setkey("resources", ["arm"])), pin=pin(nav),
             code="BACKEND_IDENTITY"),
        dict(name="arm_resources_without_arm", payload=edited(arm, setkey("resources", ["gripper"])), pin=pin(arm),
             code="BACKEND_IDENTITY"),
        dict(name="managed_command_ports_missing", payload=edited(arm_managed, lambda p: p["commands"]["move_named"]
             .pop("ports")), pin=pin(arm_managed), code="BACKEND_IDENTITY"),
        dict(name="managed_command_port_blank", payload=edited(arm_managed, lambda p: p["commands"]["move_named"]
             .update(ports=[""])), pin=pin(arm_managed), code="BACKEND_IDENTITY"),
    ]
    json.dump(dict(schema="capabilities-vectors/1", valid=valid, invalid=invalid), sys.stdout, indent=1,
              sort_keys=True)
    sys.stdout.write("\n")


if __name__ == "__main__":
    main()
