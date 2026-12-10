"""The shared capabilities contract (packages/arp-sdk/contracts/capabilities, spec §1).

A component's ``capabilities`` (``nav_api`` 1.5 or ``arm_api`` 1.0) is checked against the pin its robot profile
records. Everything here fails closed: a payload that is not exactly what the pin allows raises ``CapabilityError``
with ``BACKEND_VERSION`` (an incompatible or malformed version) or ``BACKEND_IDENTITY`` (anything else), and the
caller marks the provider invalid. The digest is compared with the pin, never recomputed: pins are computed offline
from the owners' own builders (tools/pin_capabilities.py). A newer minor version and unknown fields are accepted.
"""
from __future__ import annotations

import copy
import math
import re
from dataclasses import dataclass
from typing import Any, Optional

from open_robot_sdk.errors import SdkError

DIGEST_FIELD = {"nav_api": "config_sha256", "arm_api": "description_sha256"}
NAV_LIMIT_KEYS = ("max_linear", "max_angular", "max_reverse")
ARM_RESOURCES = (["arm"], ["arm", "gripper"])
GRIPPER_KINDS = ("gripper",)            # arm_api 1.0: end_effector is null or {"kind": "gripper"}
_VERSION = re.compile(r"(0|[1-9][0-9]{0,8})\.(0|[1-9][0-9]{0,8})")
_UUID4 = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")
_HEX64 = re.compile(r"[0-9a-f]{64}")


class CapabilityError(SdkError):
    """The component's capabilities do not match its pin; the provider is invalid."""
    category = "execution"
    retry_advice = "never"

    def __init__(self, code: str, detail: str):
        super().__init__(detail)
        self.code, self.detail = code, detail


@dataclass(frozen=True)
class CapabilityPin:
    """What a robot profile pins for one component: interface, minimum MAJOR.MINOR, digest, component name."""
    api: str
    min_version: tuple[int, int]
    digest: str
    component_robot: Optional[str]

    def __post_init__(self):
        if self.api not in DIGEST_FIELD:
            raise ValueError(f"capabilities pin: unknown api {self.api!r}")
        version = tuple(self.min_version)
        if len(version) != 2 or not all(type(x) is int and x >= 0 for x in version):
            raise ValueError("capabilities pin: min_version must be (major, minor) non-negative integers")
        object.__setattr__(self, "min_version", version)
        if not isinstance(self.digest, str) or not _HEX64.fullmatch(self.digest):
            raise ValueError("capabilities pin: digest must be 64 lowercase hex characters")
        if self.component_robot is not None and (not isinstance(self.component_robot, str)
                                                 or not self.component_robot):
            raise ValueError("capabilities pin: component_robot must be a non-empty string or null")


@dataclass(frozen=True)
class CheckedCapabilities:
    """A payload that matched its pin. ``limits`` is normalized per api (README "Checked limits")."""
    api: str
    version: tuple[int, int]
    instance_id: str
    digest: str
    resources: tuple[str, ...]
    limits: dict
    frames: tuple[str, ...]
    units: dict
    raw: dict
    # nav_api only: true once the chassis reported a boolean rc, false when its state has none, null before any
    # chassis state was seen. Observed, never configuration, so not in the digest.
    rc: Optional[bool] = None


def _identity(detail: str) -> CapabilityError:
    return CapabilityError("BACKEND_IDENTITY", f"capabilities: {detail}")


def _number(value: Any, what: str, *, positive: bool = False, non_negative: bool = False) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        raise _identity(f"{what} must be a finite number")
    if positive and value <= 0:
        raise _identity(f"{what} must be positive")
    if non_negative and value < 0:
        raise _identity(f"{what} must not be negative")
    return float(value)


def _names(value: Any, what: str, *, allow_empty: bool = False) -> list:
    if (not isinstance(value, list) or (not value and not allow_empty)
            or not all(isinstance(x, str) and x for x in value) or len(set(value)) != len(value)):
        raise _identity(f"{what} must be a list of unique non-empty strings")
    return list(value)


def _version(payload: dict, pin: CapabilityPin) -> tuple[int, int]:
    raw = payload.get("version")
    match = _VERSION.fullmatch(raw) if isinstance(raw, str) else None
    if match is None:
        raise CapabilityError("BACKEND_VERSION", f"capabilities: version {raw!r} is not MAJOR.MINOR")
    version = (int(match.group(1)), int(match.group(2)))
    if version[0] != pin.min_version[0] or version[1] < pin.min_version[1]:
        raise CapabilityError("BACKEND_VERSION", "capabilities: {} {} does not satisfy the pinned {}.{}".format(
            pin.api, raw, *pin.min_version))
    return version


def _common(payload: dict, pin: CapabilityPin) -> tuple:
    if "robot" not in payload or payload["robot"] != pin.component_robot:
        raise _identity(f"robot {payload.get('robot')!r} is not the pinned {pin.component_robot!r}")
    instance = payload.get("instance_id")
    if not isinstance(instance, str) or not _UUID4.fullmatch(instance):
        raise _identity("instance_id must be a canonical lowercase uuid4")
    digest = payload.get(DIGEST_FIELD[pin.api])
    if not isinstance(digest, str) or not _HEX64.fullmatch(digest):
        raise _identity(f"{DIGEST_FIELD[pin.api]} must be 64 lowercase hex characters")
    if digest != pin.digest:
        raise _identity(f"{DIGEST_FIELD[pin.api]} differs from the pinned configuration")
    resources = _names(payload.get("resources"), "resources")
    commands = payload.get("commands")
    if not isinstance(commands, dict) or not all(
            isinstance(name, str) and name and isinstance(spec, dict) and isinstance(spec.get("params"), dict)
            for name, spec in commands.items()):
        raise _identity("commands must map each command to {ports, params}")
    for name, spec in commands.items():
        # An empty ports list: advertised, accepted on no interface port (arm_api managed for arm-exec/2).
        _names(spec.get("ports"), f"commands.{name}.ports", allow_empty=True)
    frames = _names(payload.get("frames"), "frames")
    units = payload.get("units")
    if (not isinstance(units, dict) or units.get("position") != "m" or units.get("angle") != "rad"
            or not all(isinstance(k, str) and isinstance(v, str) for k, v in units.items())):
        raise _identity("units must name position m and angle rad")
    ports = payload.get("ports")
    if not isinstance(ports, dict) or "app" not in ports or not all(
            (port is None and key == "app") or (type(port) is int and 0 < port < 65536)
            for key, port in ((k, ports.get(k)) for k in ("operator", "app"))):
        raise _identity("ports must be {operator: port, app: port or null}")
    return instance, digest, resources, frames, dict(units)


def _nav_limits(payload: dict, resources: list) -> dict:
    if resources != ["base"]:
        raise _identity("nav_api offers exactly the base resource")
    limits = payload.get("limits")
    if not isinstance(limits, dict):
        raise _identity("limits must be an object")
    values = [limits.get(k) for k in NAV_LIMIT_KEYS + ("reverse",)]
    if all(k in limits for k in NAV_LIMIT_KEYS + ("reverse",)) and all(v is None for v in values):
        return {"verified": False}       # no limits configuration: profile values only, recorded unverified
    out = {k: _number(limits.get(k), f"limits.{k}", non_negative=True) for k in NAV_LIMIT_KEYS}
    if type(limits.get("reverse")) is not bool or limits["reverse"] != (out["max_reverse"] > 0):
        raise _identity("limits.reverse must be true exactly when max_reverse is positive")
    return dict(verified=True, **out, reverse=limits["reverse"])


def _joints(chain: dict, where: str) -> list:
    joints = chain.get("joints")
    if not isinstance(joints, list) or not joints:
        raise _identity(f"{where}.joints must be a non-empty list")
    out = []
    for index, joint in enumerate(joints):
        if not isinstance(joint, dict) or not isinstance(joint.get("name"), str) or not joint["name"]:
            raise _identity(f"{where}.joints[{index}] needs a name")
        lower = _number(joint.get("lower"), f"{where}.joints[{index}].lower")
        upper = _number(joint.get("upper"), f"{where}.joints[{index}].upper")
        if not lower < upper:
            raise _identity(f"{where}.joints[{index}]: lower must be below upper")
        velocity = _number(joint.get("velocity"), f"{where}.joints[{index}].velocity", positive=True)
        out.append(dict(name=joint["name"], lower=lower, upper=upper, velocity=velocity))
    _names([j["name"] for j in out], f"{where}.joints names")
    return out


def _workspace(value: Any) -> Optional[dict]:
    if value is None:
        return None
    if not isinstance(value, dict) or not all(isinstance(value.get(k), list) and len(value[k]) == 3
                                              for k in ("min", "max")):
        raise _identity("limits.workspace must be null or {min: [x, y, z], max: [x, y, z]}")
    low = [_number(x, "limits.workspace.min") for x in value["min"]]
    high = [_number(x, "limits.workspace.max") for x in value["max"]]
    if not all(a <= b for a, b in zip(low, high)):
        raise _identity("limits.workspace min must not exceed max")
    return {"min": low, "max": high}


def _arm_limits(payload: dict, resources: list) -> dict:
    effector = payload.get("end_effector", ...)
    if effector is not None and (not isinstance(effector, dict) or effector.get("kind") not in GRIPPER_KINDS):
        raise _identity("end_effector must be null or {kind: gripper}")
    if resources not in ARM_RESOURCES or (resources == ["arm", "gripper"]) != (effector is not None):
        raise _identity("arm_api offers arm, plus gripper exactly when end_effector is not null")
    limits, tolerances, chains = payload.get("limits"), payload.get("tolerances"), payload.get("chains")
    if not isinstance(limits, dict) or not isinstance(tolerances, dict):
        raise _identity("limits and tolerances must be objects")
    if not isinstance(chains, list) or not chains or not all(isinstance(c, dict) for c in chains):
        raise _identity("chains must be a non-empty list")
    _names([c.get("name") for c in chains], "chains names")
    commandable = []
    for chain in chains:
        where = f"chains.{chain['name']}"
        if type(chain.get("commandable")) is not bool:
            raise _identity(f"{where}.commandable must be a boolean")
        joints = _joints(chain, where)
        poses = _names(chain.get("named_poses"), f"{where}.named_poses", allow_empty=True)
        if chain["commandable"]:
            commandable.append((joints, poses))
    if len(commandable) != 1:
        raise _identity("exactly one chain must be commandable")
    gripper = None
    if effector is not None:
        gripper = dict(kind=effector["kind"], command_timeout_s=_number(
            tolerances.get("ee_timeout_s"), "tolerances.ee_timeout_s", positive=True))
    return dict(verified=True,
                max_relative_step_m=_number(limits.get("max_relative_step_m"), "limits.max_relative_step_m",
                                            positive=True),
                workspace=_workspace(limits.get("workspace", ...)),
                motion_timeout_s=_number(limits.get("motion_timeout_s"), "limits.motion_timeout_s", positive=True),
                joints=commandable[0][0], named_poses=commandable[0][1], gripper=gripper)


def check_capabilities(payload: Any, pin: CapabilityPin) -> CheckedCapabilities:
    """Check one ``capabilities`` payload against its pin; raise ``CapabilityError`` unless it matches."""
    if not isinstance(payload, dict):
        raise _identity("payload must be an object")
    if payload.get("api") != pin.api:
        raise _identity(f"api {payload.get('api')!r} is not the pinned {pin.api!r}")
    version = _version(payload, pin)
    instance, digest, resources, frames, units = _common(payload, pin)
    limits = (_nav_limits if pin.api == "nav_api" else _arm_limits)(payload, resources)
    rc = payload.get("rc") if pin.api == "nav_api" else None
    if rc is not None and type(rc) is not bool:
        raise _identity("rc must be a boolean or null")
    return CheckedCapabilities(api=pin.api, version=version, instance_id=instance, digest=digest,
                               resources=tuple(resources), limits=limits, frames=tuple(frames), units=units,
                               raw=copy.deepcopy(payload), rc=rc)
