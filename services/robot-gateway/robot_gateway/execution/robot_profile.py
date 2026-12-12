"""A robot made of components (design 2026-12-06 §1.2, §1.3, §3.1).

A robot-exec/2 profile is the base's nav-exec/2 profile plus ``components``, listed base, arm, gripper:

    {"resource": "base", "kind": "mobile_base", "provider": "nav-exec/2", "capabilities": PIN,
     "frames": {"map": "map"}, "reverse_speed_m_s": 0.2}
    {"resource": "arm", "kind": "arm", "provider": "arm-exec/2", "capabilities": PIN,
     "frames": {"base": "arm_base"}, "endpoint": {"host": "127.0.0.1", "port", "timeout_s", "token_env"}}
    {"resource": "gripper", "kind": "gripper", "provider": "arm-exec/2"}

An arm-only robot (an arm and maybe its gripper, no base: a table-top arm) has no Nav profile. Its profile is

    {"robot_id", "definition_version", "simulation", "versions": {"schema": "robot-exec/2", "core", "package"},
     "components": [arm, gripper?], "policies"?: {"gripper_during_arm"}}

It is served with robot-exec/2 only, drives nowhere (zero ``static_limits``) and has no still-base rule.

PIN is ``{"api", "min_version": [MAJOR, MINOR], "digest", "component_robot"}``, computed offline by
``tools/pin_capabilities.py``. ``frames`` maps each component frame to a robot frame; components of different
providers never share a robot frame. The gripper rides the arm's provider, pin, endpoint and frames. The base's
endpoint, limits and robot frames are the Nav profile's own.

The definition is assembled from the profile and each provider's checked capabilities. Capabilities never widen the
profile: a profile limit above its capability limit, or a component the capabilities do not match exactly, is
``DEFINITION_MISMATCH``.
"""
from __future__ import annotations

import copy
import math
from dataclasses import dataclass
from typing import Optional

from open_robot_sdk import _native
from open_robot_sdk.errors import SdkError

from ..providers.capabilities import CapabilityPin, CheckedCapabilities
from .store import fail

KINDS = {"base": "mobile_base", "arm": "arm", "gripper": "gripper"}
PROVIDERS = {"base": "nav-exec/2", "arm": "arm-exec/2", "gripper": "arm-exec/2"}
APIS = {"nav-exec/2": "nav_api", "arm-exec/2": "arm_api"}
ORDER = ("base", "arm", "gripper")
FIELDS = {"base": {"resource", "kind", "provider", "capabilities", "frames", "reverse_speed_m_s"},
          "arm": {"resource", "kind", "provider", "capabilities", "frames", "endpoint"},
          "gripper": {"resource", "kind", "provider"}}
# Optional on the arm only, user decisions: its stop-evidence thresholds (without them the arm is never rearmed),
# its execution policy (health and lease TTLs, renewal period, rearm budgets; without it no arm motion runs), and
# optional Tier A/B continuous vla_policy configuration (default_endpoint, tiers, timeout & kinematic bounds).
OPTIONAL_FIELDS = {"base": set(), "arm": {"stop_evidence", "execution", "vla_policy"}, "gripper": set()}
VLA_POLICY_REQUIRED = ("tiers", "max_cloud_timeout_ms", "max_vel_rad_s", "max_acc_rad_s2")
VLA_POLICY_OPTIONAL = ("default_endpoint", "control_hz", "tail_hold_steps")
EXECUTION = ("health_ttl_ns", "lease_ttl_ns", "renewal_period_ns", "rearm_budgets_ns")
REARM_BUDGETS = ("adapter", "relay", "provider")
# max_age_ns: the arm domain's own evidence freshness (EPYC loopback F1); the base keeps its recovery.max_age_ns.
STOP_EVIDENCE = ("stillness_rad", "window_ns", "max_gap_ns", "max_age_ns")
# backend_versions keys per api (spec §1.2): its version and its configuration digest.
VERSION_KEYS = {"nav_api": ("nav_api_version", "nav_config_sha256"),
                "arm_api": ("arm_api_version", "arm_description_sha256")}
# arm_api 1.0 gripper verb: normalized position (1 open, 0 closed) and effort, both 0..1 (spec §2.2).
GRIPPER_POSITION = dict(min=0.0, max=1.0, open=1.0, closed=0.0)
GRIPPER_EFFORT = dict(min=0.0, max=1.0)
BASE_LIMITS = (("linear_speed_m_s", "max_linear"), ("angular_speed_rad_s", "max_angular"),
               ("reverse_speed_m_s", "max_reverse"))
ONE_PROVIDER = "one provider per resource; a robot with more than one component requires robot-exec/2"
# An arm-only robot's profile (EPYC loopback F2, 2026-12-07): the robot-wide fields, no Nav fields.
ARM_ONLY_FIELDS = {"robot_id", "definition_version", "simulation", "versions", "components"}
ARM_ONLY_VERSIONS = {"schema", "core", "package"}


@dataclass(frozen=True)
class ComponentProfile:
    resource: str
    kind: str
    provider: str
    pin: CapabilityPin
    frames_map: dict
    endpoint: dict
    limits: Optional[dict] = None       # the base's MobileBaseLimits; arm and gripper limits come from capabilities
    stop_evidence: Optional[dict] = None  # the arm's (shared by its gripper); None refuses arm rearm
    execution: Optional[dict] = None      # the arm's (shared by its gripper); None refuses arm motions
    vla_policy: Optional[dict] = None     # optional Tier A/B continuous vla_policy config on the arm


@dataclass(frozen=True)
class RobotProfile:
    robot_id: str
    definition_version: str
    simulation: bool
    versions: dict
    components: tuple
    policies: dict          # arm_requires_still_base, gripper_during_arm (design §3.2), both default true

    @property
    def has_base(self) -> bool:
        return any(c.resource == "base" for c in self.components)

    @property
    def has_arm(self) -> bool:
        return any(c.resource == "arm" for c in self.components)

    @property
    def arm(self) -> ComponentProfile:
        return next(c for c in self.components if c.resource == "arm")

    @classmethod
    def parse(cls, raw) -> "RobotProfile":
        if not isinstance(raw, dict) or "components" not in raw:
            raise ValueError("a robot-exec/2 profile lists its components")
        entries = raw["components"]
        if isinstance(entries, list) and not any(isinstance(e, dict) and e.get("resource") == "base" for e in entries):
            return cls._arm_only(raw)
        from ..providers.nav import NavProfile
        value = NavProfile.parse(raw).value
        return cls(robot_id=value["robot_id"], definition_version=value["definition_version"],
                   simulation=value["simulation"], versions=copy.deepcopy(value["versions"]),
                   components=parse_components(value), policies=parse_policies(value))

    @classmethod
    def _arm_only(cls, raw: dict) -> "RobotProfile":
        """A robot without a base: no Nav profile, served with robot-exec/2 only (robot-exec/1 needs a base)."""
        if not ARM_ONLY_FIELDS <= set(raw) <= ARM_ONLY_FIELDS | {"policies"}:
            raise ValueError("an arm-only profile has exactly robot_id, definition_version, simulation, versions and "
                             "components (optional policies); a profile with Nav fields lists its base among its "
                             "components")
        value = copy.deepcopy(raw)
        versions = value["versions"]
        if (not isinstance(versions, dict) or set(versions) != ARM_ONLY_VERSIONS
                or not all(isinstance(v, str) and v for v in versions.values())):
            raise ValueError("an arm-only profile's versions are exactly schema, core and package, non-empty strings")
        if versions["schema"] != "robot-exec/2":
            raise ValueError("a robot without a base is served with robot-exec/2 only")
        if type(value["simulation"]) is not bool:
            raise ValueError("simulation is a boolean")
        if not isinstance(value["definition_version"], str) or not value["definition_version"]:
            raise ValueError("definition_version is a non-empty string")
        try:
            _native.validate_model("Revoke", dict(robot_id=value["robot_id"], resource="arm",
                                                  backend_instance="profile", control_epoch=1, reason="validation"))
        except SdkError as error:
            raise ValueError("robot_id is not a valid robot id") from error
        return cls(robot_id=value["robot_id"], definition_version=value["definition_version"],
                   simulation=value["simulation"], versions=versions,
                   components=parse_components(value, base=False), policies=parse_policies(value, base=False))


def _pin(raw, api: str) -> CapabilityPin:
    if not isinstance(raw, dict) or set(raw) != {"api", "min_version", "digest", "component_robot"}:
        raise ValueError("capabilities pin: exactly api, min_version, digest, component_robot")
    if raw["api"] != api:
        raise ValueError(f"capabilities pin: this provider speaks {api}")
    version = raw["min_version"]
    if not isinstance(version, list) or len(version) != 2:
        raise ValueError("capabilities pin: min_version is [MAJOR, MINOR]")
    return CapabilityPin(raw["api"], tuple(version), raw["digest"], raw["component_robot"])


def _frames(raw, resource: str) -> dict:
    if (not isinstance(raw, dict) or not raw
            or not all(isinstance(k, str) and k and isinstance(v, str) and v for k, v in raw.items())
            or len(set(raw.values())) != len(raw)):
        raise ValueError(f"{resource} frames must map each component frame to a distinct robot frame")
    return dict(raw)


def _endpoint(raw, resource: str) -> dict:
    if not isinstance(raw, dict) or set(raw) != {"host", "port", "timeout_s", "token_env"} or raw["host"] != "127.0.0.1":
        raise ValueError(f"{resource} endpoint must be robot-local loopback")
    if type(raw["port"]) is not int or not 0 < raw["port"] < 65536:
        raise ValueError(f"{resource} endpoint needs an explicit UDP port")
    timeout = raw["timeout_s"]
    if type(timeout) not in (int, float) or not math.isfinite(timeout) or not 0 < timeout < 60:
        raise ValueError(f"{resource} endpoint needs a bounded timeout")
    if not isinstance(raw["token_env"], str) or not raw["token_env"].isidentifier():
        raise ValueError(f"{resource} endpoint needs a credential environment name")
    return dict(raw)


def _stop_evidence(raw) -> Optional[dict]:
    """The arm's stop-evidence thresholds, exactly as the profile gives them; absent means none (never a default)."""
    if raw is None:
        return None
    usage = ("stop_evidence: stillness_rad >= 0, window_ns > 0, max_gap_ns > 0, max_age_ns > 0 (integer ns), "
             "optional simulated flag")
    if not isinstance(raw, dict) or not set(STOP_EVIDENCE) <= set(raw) <= {*STOP_EVIDENCE, "simulated"}:
        raise ValueError(usage)
    stillness = raw["stillness_rad"]
    if type(stillness) not in (int, float) or not math.isfinite(stillness) or stillness < 0:
        raise ValueError(usage)
    if any(type(raw[k]) is not int or not 0 < raw[k] < 2**64 for k in ("window_ns", "max_gap_ns", "max_age_ns")):
        raise ValueError(usage)
    if type(raw.get("simulated", False)) is not bool:
        raise ValueError(usage)
    return dict(raw)


def _execution(raw, endpoint: dict) -> Optional[dict]:
    """The arm's execution policy, exactly as the profile gives it; absent means none (never a default)."""
    if raw is None:
        return None
    usage = ("execution: health_ttl_ns, lease_ttl_ns, renewal_period_ns (0 < period < lease) and rearm_budgets_ns "
             "{adapter < relay < provider}, positive integer ns; optional simulated flag")
    if not isinstance(raw, dict) or not set(EXECUTION) <= set(raw) <= {*EXECUTION, "simulated"}:
        raise ValueError(usage)
    if any(type(raw[k]) is not int or not 0 < raw[k] < 2**64 for k in EXECUTION[:3]):
        raise ValueError(usage)
    if raw["renewal_period_ns"] >= raw["lease_ttl_ns"] or type(raw.get("simulated", False)) is not bool:
        raise ValueError(usage)
    budgets = raw["rearm_budgets_ns"]
    if not isinstance(budgets, dict) or set(budgets) != set(REARM_BUDGETS):
        raise ValueError(usage)
    times = [budgets[k] for k in REARM_BUDGETS]
    if any(type(t) is not int or not 0 < t < 2**64 for t in times) or times != sorted(set(times)):
        raise ValueError(usage)
    if endpoint["timeout_s"] * 1e9 <= budgets["provider"]:
        raise ValueError("arm endpoint timeout must exceed the rearm provider budget")
    return copy.deepcopy(raw)


def _vla_policy(raw) -> Optional[dict]:
    """Optional Tier A/B continuous vla_policy profile config on the arm; absent means disabled."""
    if raw is None:
        return None
    usage = (
        "vla_policy: tiers (subset of edge/cloud), max_cloud_timeout_ms > 0, max_vel_rad_s > 0, "
        "max_acc_rad_s2 > 0; optional default_endpoint, control_hz in [10, 200], tail_hold_steps >= 0"
    )
    allowed = set(VLA_POLICY_REQUIRED) | set(VLA_POLICY_OPTIONAL)
    if not isinstance(raw, dict) or not set(VLA_POLICY_REQUIRED) <= set(raw) <= allowed:
        raise ValueError(usage)
    tiers = raw["tiers"]
    if (
        not isinstance(tiers, list)
        or not tiers
        or len(set(tiers)) != len(tiers)
        or any(t not in ("edge", "cloud") for t in tiers)
    ):
        raise ValueError(usage)
    if type(raw["max_cloud_timeout_ms"]) is not int or not 0 < raw["max_cloud_timeout_ms"] < 2**64:
        raise ValueError(usage)
    for key in ("max_vel_rad_s", "max_acc_rad_s2"):
        val = raw[key]
        if type(val) not in (int, float) or not math.isfinite(val) or val <= 0.0:
            raise ValueError(usage)
    if "default_endpoint" in raw and raw["default_endpoint"] is not None:
        ep = raw["default_endpoint"]
        if not isinstance(ep, str) or not (ep.startswith("http://") or ep.startswith("https://")):
            raise ValueError("vla_policy default_endpoint must be an http:// or https:// URL")
    if "control_hz" in raw:
        hz = raw["control_hz"]
        if type(hz) not in (int, float) or not math.isfinite(hz) or not 10.0 <= hz <= 200.0:
            raise ValueError(usage)
    if "tail_hold_steps" in raw:
        tail = raw["tail_hold_steps"]
        if type(tail) is not int or tail < 0:
            raise ValueError(usage)
    return copy.deepcopy(raw)


POLICY_DEFAULTS = {"arm_requires_still_base": True, "gripper_during_arm": True}


def parse_policies(value: dict, *, base: bool = True) -> dict:
    """The profile's optional ``policies``; each flag defaults to the conservative value. A robot without a base has
    no base to hold still: arm_requires_still_base is false and not configurable."""
    raw = value.get("policies", {})
    if not base:
        if not isinstance(raw, dict) or set(raw) - {"gripper_during_arm"} or not all(type(v) is bool for v in raw.values()):
            raise ValueError("policies: optional boolean gripper_during_arm (an arm-only robot has no base to hold "
                             "still)")
        return dict(POLICY_DEFAULTS, arm_requires_still_base=False, **raw)
    if not isinstance(raw, dict) or set(raw) - set(POLICY_DEFAULTS) or not all(type(v) is bool for v in raw.values()):
        raise ValueError("policies: optional booleans arm_requires_still_base and gripper_during_arm")
    return dict(POLICY_DEFAULTS, **raw)


def parse_components(value: dict, *, base: bool = True) -> tuple:
    """The components of an already-checked Nav profile ``value`` (``base``), or of an arm-only profile; ValueError
    unless exact."""
    entries = value["components"]
    if not isinstance(entries, list) or not entries:
        raise ValueError("components must list at least one component")
    resources = []
    for entry in entries:
        resource = entry.get("resource") if isinstance(entry, dict) else None
        if resource not in KINDS:
            raise ValueError("component resource must be base, arm or gripper")
        if resource in resources:
            raise ValueError(f"{ONE_PROVIDER}: {resource} is listed twice")
        resources.append(resource)
    if base and "base" not in resources:
        raise ValueError("a robot's components include its base")
    if not base and "base" in resources:
        raise ValueError("a base component needs the Nav profile fields")
    if "gripper" in resources and "arm" not in resources:
        raise ValueError("a gripper component needs its arm")
    if resources != sorted(resources, key=ORDER.index):
        raise ValueError("components are listed base, arm, gripper")
    out = {}
    for entry in entries:
        resource = entry["resource"]
        if not FIELDS[resource] <= set(entry) <= FIELDS[resource] | OPTIONAL_FIELDS[resource]:
            hint = " (the gripper rides the arm's provider, pin, endpoint and frames)" if resource == "gripper" else ""
            optional = f" (optional: {', '.join(sorted(OPTIONAL_FIELDS[resource]))})" if OPTIONAL_FIELDS[resource] else ""
            raise ValueError(f"{resource} component fields: exactly {', '.join(sorted(FIELDS[resource]))}{optional}{hint}")
        if entry["kind"] != KINDS[resource] or entry["provider"] != PROVIDERS[resource]:
            raise ValueError(f"{resource} is a {KINDS[resource]} served by {PROVIDERS[resource]}")
        if resource == "gripper":
            arm = out["arm"]
            out[resource] = ComponentProfile(resource, KINDS[resource], arm.provider, arm.pin, arm.frames_map,
                                             arm.endpoint, stop_evidence=arm.stop_evidence, execution=arm.execution)
            continue
        pin = _pin(entry["capabilities"], APIS[entry["provider"]])
        frames = _frames(entry["frames"], resource)
        if resource == "base":
            if sorted(set(frames.values())) != sorted(value["frames"]):
                raise ValueError("base frames must map onto the profile's frames")
            reverse = entry["reverse_speed_m_s"]
            if type(reverse) not in (int, float) or not math.isfinite(reverse) or reverse < 0:
                raise ValueError("base reverse_speed_m_s must be a finite number >= 0")
            limits = dict(value["limits"], reverse_speed_m_s=float(reverse))
            _native.validate_model("ComponentLimits", {"mobile_base": limits})
            out[resource] = ComponentProfile(resource, KINDS[resource], entry["provider"], pin, frames,
                                             copy.deepcopy(value["endpoint"]), limits)
        else:
            endpoint = _endpoint(entry["endpoint"], resource)
            out[resource] = ComponentProfile(resource, KINDS[resource], entry["provider"], pin, frames, endpoint,
                                             stop_evidence=_stop_evidence(entry.get("stop_evidence")),
                                             execution=_execution(entry.get("execution"), endpoint),
                                             vla_policy=_vla_policy(entry.get("vla_policy")))
    taken = {}
    for component in out.values():
        for frame in set(component.frames_map.values()):
            owner = taken.setdefault(frame, component.provider)
            if owner != component.provider:
                raise ValueError(f"component frames collide: {frame} is mapped by more than one provider")
    return tuple(out[r] for r in resources)


def _mismatch(detail: str):
    return fail("DEFINITION_MISMATCH", detail)


def _base_limits(component: ComponentProfile, caps: CheckedCapabilities, versions: dict) -> dict:
    limits = dict(component.limits)
    if not caps.limits["verified"]:
        versions["nav_limits"] = "unverified"       # no limits configuration on the robot: profile values only
        return {"mobile_base": limits}
    for mine, theirs in BASE_LIMITS:
        if limits[mine] > caps.limits[theirs]:
            raise _mismatch(f"profile {mine} {limits[mine]} exceeds the nav_api {theirs} {caps.limits[theirs]}")
    return {"mobile_base": limits}


def _component_limits(component: ComponentProfile, caps: CheckedCapabilities, versions: dict) -> dict:
    if component.resource == "base":
        return _base_limits(component, caps, versions)
    if component.resource == "arm":
        return {"arm": {k: copy.deepcopy(caps.limits[k])
                        for k in ("joints", "max_relative_step_m", "workspace", "motion_timeout_s", "named_poses")}}
    gripper = caps.limits["gripper"]
    return {"gripper": dict(kind=gripper["kind"], position=dict(GRIPPER_POSITION), effort=dict(GRIPPER_EFFORT),
                            command_timeout_s=gripper["command_timeout_s"])}


def _operations(resources: list, label: str) -> list:
    # read_state is the base state (RobotStateV2 carries a base pose): an arm-only robot does not offer it.
    state = [("read_state", resources, "read")] if "base" in resources else []
    rows = [("move_to", ["base"], "move_to"), ("arm_move", ["arm"], "arm.move"),
            ("gripper", ["gripper"], "gripper.move"), *state, ("stop", resources, "stop")]
    return [dict(name=name, description=label, input_schema={}, result_schema={}, observation_policy="static_target",
                 required_permissions=["execution." + permission], resources=list(needs))
            for name, needs, permission in rows if set(needs) <= set(resources)]


def assemble_definition(profile: RobotProfile, checked: dict) -> dict:
    """The robot's ``DeviceDefinitionV2`` from its profile and each resource's checked capabilities."""
    versions = dict(profile.versions, feedback="simulated" if profile.simulation else "hardware-profile")
    served = {}
    components, frames = [], []
    for component in profile.components:
        caps = checked.get(component.resource)
        if not isinstance(caps, CheckedCapabilities):
            raise _mismatch(f"{component.resource} has no checked capabilities")
        if caps.api != component.pin.api or caps.digest != component.pin.digest:
            raise fail("BACKEND_IDENTITY", f"{component.resource} capabilities are not the pinned configuration")
        if component.resource not in caps.resources:
            raise _mismatch(f"{caps.api} does not offer the profile's {component.resource}")
        if set(caps.frames) != set(component.frames_map):
            raise _mismatch(f"{component.resource} frames {list(caps.frames)} are not the profile's mapped frames")
        first = served.setdefault(component.provider, (caps, []))
        if first[0] != caps:
            raise _mismatch(f"{component.resource} and {first[1][0]} share a provider but not its capabilities")
        first[1].append(component.resource)
        mapped = [component.frames_map[f] for f in caps.frames]
        frames += [f for f in mapped if f not in frames]
        version_key, digest_key = VERSION_KEYS[caps.api]
        versions[version_key], versions[digest_key] = caps.raw["version"], caps.digest
        components.append(dict(resource=component.resource, kind=component.kind,
                               api=dict(name=caps.api, version=caps.raw["version"]), config_digest=caps.digest,
                               frames=mapped, limits=_component_limits(component, caps, versions)))
        if component.kind == "mobile_base":
            # Only an rc the base was seen to report counts: not yet observed (null) is false, never assumed.
            components[-1]["reports_rc"] = caps.rc is True
    for caps, resources in served.values():
        if list(caps.resources) != resources:
            raise _mismatch(f"{caps.api} offers {list(caps.resources)}; the profile lists {resources}")
    base = next((c["limits"]["mobile_base"] for c in components if c["kind"] == "mobile_base"), None)
    # A robot without a base cannot drive: its static limits are zero (the robot-exec/2 model requires it).
    static = (dict(linear_speed_m_s=base["linear_speed_m_s"], angular_speed_rad_s=base["angular_speed_rad_s"])
              if base is not None else dict(linear_speed_m_s=0.0, angular_speed_rad_s=0.0))
    resources = [c["resource"] for c in components]
    definition = dict(robot_id=profile.robot_id, definition_version=profile.definition_version,
                      backend_versions=versions, operations=_operations(resources, "Instance-bound local execution"),
                      frames=frames, units=dict(position="m", angle="rad", linear_speed="m/s", angular_speed="rad/s"),
                      static_limits=static, components=components)
    return _native.validate_model("DeviceDefinitionV2", definition)
