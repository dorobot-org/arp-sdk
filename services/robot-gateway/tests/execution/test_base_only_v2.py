"""Standalone mobile-base robots served over robot-exec/2 (nav-exec/2 provider, components=[base])."""
import asyncio
import copy
import json

from robot_gateway.authz import Principal, StaticTokenVerifier
from robot_gateway.execution.rpc import ExecutionRpc, V2

from .test_aggregation import NAV, SETTINGS, checked, robot_profile
from .test_nav_v2 import Rpc, profile_v2

MS = 1_000_000


def base_only_profile(*, nav=NAV, limits=None, reverse=0.2):
    p = robot_profile(nav=nav, limits=limits, reverse=reverse)
    p["components"] = [p["components"][0]]
    p["max_state_age_ns"] = 500 * MS
    for pol in p["source_validation"]["policy"].values():
        for role in pol["roles"].values():
            role["max_age_ns"] = str(500 * MS)
            role["max_gap_ns"] = str(100 * MS)
    return p


class BaseV2Rpc(Rpc):
    """Fake nav-exec/2 RPC that also answers read_state, dispatch and lookup."""

    def __init__(self, clock, store):
        super().__init__(clock, store)
        self.description["api_capabilities"] = copy.deepcopy(NAV["payload"])
        self.goals = {}

    async def call(self, op, params=None):
        p = params or {}
        if op == "read_state":
            self.calls.append((op, copy.deepcopy(p)))
            now = self.clock.monotonic_ns()
            stamp = dict(value_ns=str(now), clock_domain=self.clock.boot_id, uncertainty_ns="0")
            reset_ref = dict(source_id="navcmd", source_instance="nav", seq="1")
            def dep(role):
                return dict(role=role, source_id=role, source_instance=role + "1", generation="0",
                            first_seq="1", last_seq="1", source_timestamp=stamp, first_timestamp=stamp,
                            last_timestamp=stamp, max_gap_ns="0", complete=True)
            basis = dict(
                schema="nav-source/1",
                source_id="simulated-localization",
                source_instance="f1",
                generation="1",
                seq="1",
                boot_id=self.clock.boot_id,
                simulated=True,
                valid=True,
                reason="",
                config_revision="test",
                reset_ref=reset_ref,
                source_timestamp=stamp,
                dependencies=[dep("odom"), dep("correction")],
            )
            gate = dict(
                robot_id=self.binding["robot_id"],
                resource="base",
                boot_id=self.clock.boot_id,
                backend_instance=self.binding["backend_instance"],
                control_epoch="2",
                armed=True,
                reason="awaiting_lease",
            )
            def src(val):
                return dict(value=val, received_at_ns=str(now))
            return dict(
                gate=gate,
                reset_ref=reset_ref,
                sources=dict(
                    pose=src(dict(source_id="simulated-localization", source_timestamp=stamp, valid=True,
                                  simulated=True, frame="map", x=1.0, y=2.0, yaw=0.0, basis=basis)),
                    localization=src(dict(source_id="simulated-localization", source_timestamp=stamp, valid=True,
                                          simulated=True, status=0, basis=basis)),
                    chassis=src(dict(source_id="simulated-encoder", source_timestamp=stamp, valid=True,
                                     simulated=True, fault_clear=True, local_reset_ready=True,
                                     linear_speed_m_s=0.0, angular_speed_rad_s=0.0)),
                ),
            )
        if op == "dispatch":
            self.calls.append((op, copy.deepcopy(p)))
            gid = p["goal"]["id"]
            self.goals[gid] = dict(
                backend_goal_id=gid,
                backend_instance=self.binding["backend_instance"],
                control_epoch=str(p["goal"]["execution"]["control_epoch"]),
                phase="accepted",
                result=None,
            )
            return dict(source_protocol="nav-source/1", snapshot=copy.deepcopy(self.goals[gid]), arrival=None)
        if op == "lookup":
            self.calls.append((op, copy.deepcopy(p)))
            gid = p["goal_id"]
            return dict(
                source_protocol="nav-source/1",
                snapshot=self.goals.get(
                    gid,
                    dict(backend_goal_id=gid, backend_instance=self.binding["backend_instance"],
                         control_epoch="2", phase=None, result=None),
                ),
                arrival=None,
            )
        return await super().call(op, params)


def test_base_only_v2_profile_and_definition():
    from robot_gateway.execution.robot_profile import RobotProfile, assemble_definition
    robot = RobotProfile.parse(base_only_profile())
    assert robot.has_base and not robot.has_arm
    assert [c.resource for c in robot.components] == ["base"]
    definition = assemble_definition(robot, {"base": checked(NAV)})
    assert [c["resource"] for c in definition["components"]] == ["base"]
    assert [op["name"] for op in definition["operations"]] == ["move_to", "read_state", "stop"]
    assert definition["static_limits"] == dict(linear_speed_m_s=0.25, angular_speed_rad_s=0.1)


def test_base_only_v2_build_rpc_read_state_and_move(store, clock):
    async def run():
        from robot_gateway.app import build_nav_execution
        from robot_gateway.policy import Grant, Policy

        rpc_nav = BaseV2Rpc(clock, store)
        arm_called = []

        async def arm_factory(*args, **kwargs):
            arm_called.append(True)
            raise AssertionError("base-only robot-exec/2 must not construct an arm provider")

        coordinator = await build_nav_execution(
            [base_only_profile()],
            store=store,
            clock=clock,
            policy=Policy([Grant("alice", "*", verb_allow=("execution.*",))]),
            settings=SETTINGS,
            rpc_factory=lambda p: rpc_nav,
            arm_provider_factory=arm_factory,
        )
        assert not arm_called
        assert coordinator.schema("r1") == V2
        assert list(coordinator.providers) == [("r1", "base")]

        rpc = ExecutionRpc(coordinator, StaticTokenVerifier({"tok": Principal("alice")}))

        async def call_v2(op, params=None):
            req = dict(schema=V2, call_id=f"req-{op}", robot_id="r1", operation=dict(op=op, params=params or {}))
            raw = await rpc.handle_bytes("tok", json.dumps(req).encode(), route_robot="r1", schema=V2)
            out = json.loads(raw)["outcome"]
            assert out["status"] == "ok", out
            return out["value"]

        desc = await call_v2("describe")
        assert [c["resource"] for c in desc["components"]] == ["base"]

        # Base-only read_state must return arm=None without raising INTERNAL_ERROR.
        state = await call_v2("read_state")
        assert state["robot_id"] == "r1"
        assert state["arm"] is None
        assert state["valid"] is True

        # Rearm, open_session, claim(["base"]), submit_motion(move_to), stop.
        await coordinator.reconcile()
        clock.advance_ns(30 * MS)
        epoch = await call_v2("rearm", dict(resource="base", expected_epoch="1", reason="base-only-v2 test"))
        assert epoch == "2"

        opened = await call_v2("open_session")
        sid, ns = opened["session_id"], opened["namespace_id"]
        claimed = await call_v2("claim", dict(session_id=sid, resources=["base"]))
        assert any(c["resource"] == "base" and c["control_epoch"] == "2" for c in claimed["claims"])

        sub = await call_v2("submit_motion", dict(
            session_id=sid,
            control_epoch="2",
            request_id=dict(namespace_id=ns, sequence="1"),
            definition_version="2",
            resource="base",
            motion=dict(
                kind="move_to",
                frame="map",
                x=1.0,
                y=0.0,
                yaw=0.0,
                mode="static_target",
                observation=None,
                limits=dict(linear_speed_m_s=0.2, angular_speed_rad_s=0.1),
                budget_ns=str(5_000 * MS),
                valid_until=None,
            ),
        ))
        assert sub["kind"] == "accepted"
        task_id = sub["value"]["task_id"]
        await coordinator.drain()
        view = await call_v2("get_task", dict(task_id=task_id))
        assert view["resource"] == "base" and view["phase"] in ("accepted", "running")

        stopped = await call_v2("stop", dict(stop_request_id=f"{ns}:stop-1", scope=dict(robot=True)))
        assert stopped["per_resource"]["base"]["stop_status"] in ("stopping", "confirmed")
        await coordinator.drain()

    asyncio.run(run())


def test_legacy_v1_base_profile_stays_v1(store, clock):
    """Base profiles without ``components`` remain served with robot-exec/1."""
    async def run():
        from robot_gateway.app import build_nav_execution
        from robot_gateway.policy import Grant, Policy

        rpc_nav = Rpc(clock, store)
        coordinator = await build_nav_execution(
            [profile_v2()],
            store=store,
            clock=clock,
            policy=Policy([Grant("alice", "*", verb_allow=("execution.*",))]),
            settings=SETTINGS,
            rpc_factory=lambda p: rpc_nav,
        )
        assert coordinator.schema("r1") == "robot-exec/1"

    asyncio.run(run())
