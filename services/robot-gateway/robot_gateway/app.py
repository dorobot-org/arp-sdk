"""Explicit execution composition and isolated historical test wiring."""

from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Dict, List, Optional

from robot_gateway._robot import FleetHandle
from robot_gateway.audit import AuditLog
from robot_gateway.authz import Authorizer, Principal, StaticTokenVerifier
from robot_gateway.catalog import Catalog
from robot_gateway.policy import Grant, Policy
from robot_gateway.schemas import SchemaResolver
from robot_gateway.session import SessionManager

logger = logging.getLogger("robot_gateway.app")


@dataclass
class GatewayConfig:
    tokens: Dict[str, str] = field(default_factory=dict)   # token -> subject
    grants: List[Grant] = field(default_factory=list)
    rate_per_s: float = 5.0
    burst: int = 10
    # zenoh wiring (only used by main())
    zenoh_endpoint: Optional[str] = None
    connect_to: Optional[list] = None
    key_prefix: str = "robot"


@dataclass
class Gateway:
    sessions: SessionManager
    catalog: Catalog


def build_legacy_gateway(config: GatewayConfig, *, fleet: FleetHandle) -> Gateway:
    catalog = Catalog(fleet)
    verifier = StaticTokenVerifier(
        {tok: Principal(subject=sub) for tok, sub in config.tokens.items()}
    )
    authorizer = Authorizer(verifier, Policy(config.grants),
                            rate_per_s=config.rate_per_s, burst=config.burst)
    audit = AuditLog()
    sessions = SessionManager(
        fleet=fleet, catalog=catalog, authorizer=authorizer,
        schemas=SchemaResolver(catalog), audit=audit,
    )
    return Gateway(sessions=sessions, catalog=catalog)


def main() -> None:
    raise RuntimeError("Use an explicit execution deployment factory; legacy CLI is unsupported in 0.2")


def build_execution_rpc(coordinator, *, verifier):
    """Explicit execution deployment; no legacy FleetClient/SessionManager path.

    Task storage, source clocks, thresholds and providers are supplied by the
    robot integration configuration. This constructor does not open drivers.
    """
    from robot_gateway.execution.rpc import ExecutionRpc
    return ExecutionRpc(coordinator,verifier)


async def build_nav_execution(profiles, *, store, clock, policy, settings, rpc_factory=None, arm_provider_factory=None):
    """Assemble one authority for explicit robot integration profiles.

    This does not arm, claim, or start motion. The owner must run recover() before
    serving requests and poll() at its configured supervision cadence, stopping
    the service if that loop fails; or run supervise() and reconcile() as two such
    loops, so lease renewal does not wait behind backend lookups. Nav independently
    expires its local lease.

    A base-only profile keeps its robot-exec/1 path. A profile listing ``components`` is one robot-exec/2 robot:
    its base opens through Nav, its arm and gripper through ``arm_provider_factory(component, robot_id=, clock=,
    resources=, simulated=)``, which returns one provider (with checked ``capabilities``) for both: by default
    ``ArmProvider.connect`` over the arm component's loopback arm-exec/2 endpoint. An arm-only robot (no base
    component) opens no Nav endpoint. ``settings['recovery']`` (the base's stop limits) is required only when some
    robot has a base.
    """
    from robot_gateway.providers.nav import NavProvider
    from robot_gateway.execution.sessions import ExecutionSessions, RecoveryLimits
    from robot_gateway.execution.supervisor import Supervisor
    from robot_gateway.execution.coordinator import ExecutionCoordinator
    from robot_gateway.execution.robot_profile import ONE_PROVIDER, RobotProfile, assemble_definition
    from robot_gateway.providers.arm_execution import ArmProvider
    from robot_gateway.ratelimit import MotionRateLimits
    motion_rate_limits = None
    if "motion_rate_limits" in settings:
        try:
            motion_rate_limits = MotionRateLimits(**settings["motion_rate_limits"])
        except TypeError as exc:
            raise ValueError("invalid settings.motion_rate_limits") from exc
    arm_provider_factory=arm_provider_factory or ArmProvider.connect
    providers={};definitions={};ages=[];policies={};evidence_policies={}
    for profile in profiles:
        robot=RobotProfile.parse(profile) if isinstance(profile,dict) and 'components' in profile else None
        if robot is not None and (any(key[0]==robot.robot_id for key in providers) or robot.robot_id in definitions):
            raise ValueError(ONE_PROVIDER)
        checked={}
        if robot is None or robot.has_base:
            provider=await NavProvider.connect(profile,clock=clock,rpc=rpc_factory(profile) if rpc_factory else None)
            key=(provider.robot_id,provider.resource)
            if key in providers or provider.robot_id in definitions:raise ValueError(ONE_PROVIDER)
            providers[key]=provider
            ages.append(provider.profile['max_state_age_ns'])
            if robot is None:
                definitions[provider.robot_id]=provider.definition
                continue
            checked['base']=provider.capabilities
        arm=None
        components=[c for c in robot.components if c.resource!='base']
        for component in components:
            if arm is None:
                arm=await arm_provider_factory(component,robot_id=robot.robot_id,clock=clock,simulated=robot.simulation,
                                               resources=[c.resource for c in components])
                if component.vla_policy is not None:
                    from robot_gateway.providers.vla_execution import VlaPolicyProvider
                    if not isinstance(arm,VlaPolicyProvider):
                        vp=component.vla_policy
                        arm=VlaPolicyProvider(
                            robot_id=robot.robot_id,
                            clock=clock,
                            joint_names=[j['name'] for j in arm.capabilities.limits['joints']],
                            stop_evidence=component.stop_evidence,
                            execution=component.execution,
                            default_endpoint=vp.get('default_endpoint'),
                            allowed_tiers=tuple(vp['tiers']),
                            max_cloud_timeout_ms=vp['max_cloud_timeout_ms'],
                            max_vel_rad_s=vp['max_vel_rad_s'],
                            max_acc_rad_s2=vp['max_acc_rad_s2'],
                            control_hz=vp.get('control_hz',50.0),
                            tail_hold_steps=vp.get('tail_hold_steps',18),
                            simulated=robot.simulation,
                            arm_delegate=arm,
                        )
            providers[(robot.robot_id,component.resource)]=arm
            checked[component.resource]=arm.capabilities
        definitions[robot.robot_id]=assemble_definition(robot,checked)
        policies[robot.robot_id]=robot.policies
        if robot.has_arm:
            evidence_policies[robot.robot_id]=robot.arm.stop_evidence
    if not providers:raise ValueError('at least one robot profile required')
    if any(resource=='base' for _,resource in providers) and 'recovery' not in settings:
        raise ValueError('settings need recovery limits for a base')
    sessions=ExecutionSessions(store,clock=clock,policy=policy,
        resources={key:p.backend_instance for key,p in providers.items()},
        session_timeout_ns=settings['session_timeout_ns'],heartbeat_interval_ns=settings['heartbeat_interval_ns'],
        recovery_limits=RecoveryLimits(**settings['recovery']) if 'recovery' in settings else None,
        evidence_policies=evidence_policies)
    supervisor=Supervisor(sessions,gate_lease_ns=settings['gate_lease_ns'],renewal_period_ns=settings['renewal_period_ns'])
    return ExecutionCoordinator(sessions,supervisor,providers=providers,definitions=definitions,
        max_state_age_ns=min(ages) if ages else None,provider_timeout_s=settings['provider_timeout_s'],policies=policies,
        motion_rate_limits=motion_rate_limits)
