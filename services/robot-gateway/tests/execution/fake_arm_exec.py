"""In-process arm-exec/2 authority for gateway tests (dora-moveit ARM_EXEC.md at aaa8af1). Simulated, never evidence.

Every request is encoded and every reply decoded through the pinned schema (``arm_execution_wire``), so the provider
under test speaks the real wire. The authority rules follow ARM_EXEC.md's tables, in their order, for the cases the
gateway tests exercise; samples are synthesized (``evidence_mode``) rather than streamed.
"""
import asyncio
import copy
import itertools

from robot_gateway.providers.arm_execution import decode_reply, encode_request
from robot_gateway.providers.arm_execution_wire import checked, encode_message, parse_message

MS = 1_000_000
JOINTS = ("j1", "j2", "j3", "j4")


class Fault(Exception):
    def __init__(self, code, detail=None, superseded=None):
        super().__init__(code)
        self.error = dict(code=code)
        if detail is not None:
            self.error["detail"] = detail
        if superseded is not None:
            self.error["superseded"] = superseded


def stamp(ns, domain, uncertainty_ns=0):
    return dict(value_ns=str(ns), clock_domain=domain, uncertainty_ns=str(uncertainty_ns))


class FakeArmExec:
    def __init__(self, clock, capabilities, *, robot_id="r1", gripper=True, simulated=True):
        self.clock, self.payload = clock, copy.deepcopy(capabilities)
        self.binding = dict(robot_id=robot_id, boot_id=clock.boot_id, backend_instance=capabilities["instance_id"],
                            resources=["arm", "gripper"] if gripper else ["arm"])
        self.simulated, self.gripper = simulated, gripper
        self.epoch, self.latched, self.needs_revoke = 1, True, True
        self.fence_seq, self.last_revision = 0, 0
        self.health_until, self.health_seq, self.health_last = None, 0, None
        self.motions, self.ops, self.attempts, self.fences = {}, {}, {}, {}
        self.latest_revoke = None
        self.calls = []
        self.ready, self.restart_required, self.estop, self.stamped = True, False, False, True
        self.evidence_mode = "ok"          # ok | pending | unstamped | gap | stop_failed
        self.joint_range = {j: 0.0 for j in JOINTS}
        self.gripper_state = "idle"
        self.lose_reply = set()            # ops whose next reply is lost after the op applied
        self.drop_request = set()          # ops whose requests are lost before they apply (a partitioned link)
        self.health_max_ttl_ns = self.lease_max_ttl_ns = 10_000 * MS
        self.window_history_ns = 30_000 * MS
        self.gap_at_ns = None              # a joint sample lost in transport (drop_joint_sample)
        self.stamp_uncertainty_ns = 0      # uncertainty_ns of each joint window stamp (contract 1.2 source stamps)
        self.gripper_uncertainty_ns = 0    # uncertainty_ns of the gripper sample stamp
        self.sample_lag_ns = 0             # the newest sample is stamped this long before the read (< 0: ahead)
        self.plan_failure = None           # a plan_only arm motion's planning fails with this reason (ABORTED)
        self.refuse_dispatch = None        # dispatch is REFUSED with this reason (an arm-exec/2 REFUSED detail)
        self.state_unavailable = False     # state answers no stamped joint sample
        # dora-moveit 442ff01 (PR #26, ARM_EXEC.md note 8): a retire of an executed motion that has ended sends a fence
        # stop when no motion of the domain is ACTIVE (the settle stop). False: an earlier arm_command (NO_FENCE_STOP).
        self.settle_stop = False
        self.stop_issued_until = None      # a fence stop sent and not yet confirmed (confirmed 1 ms after its ack)
        self.token = "arm-token"
        self._ids = itertools.count(1)

    # ---- transport -------------------------------------------------------------------------------------------

    async def call(self, op, params):
        request_id = f"r{next(self._ids)}"
        raw = encode_request(op, params, token=self.token, request_id=request_id)
        request = parse_message("ArmRequest", raw).value
        self.calls.append((op, copy.deepcopy(request["params"])))
        self.tick()
        if op in self.drop_request:
            raise asyncio.TimeoutError("arm-exec/2 request lost")
        try:
            reply = dict(v="arm-exec/2", id=request_id, ok=True, value=getattr(self, "_" + op)(request["params"]))
        except Fault as fault:
            reply = dict(v="arm-exec/2", id=request_id, ok=False, value=None, error=fault.error)
        if op in self.lose_reply:
            self.lose_reply.discard(op)
            raise asyncio.TimeoutError("arm-exec/2 reply lost")
        return decode_reply(encode_message("ArmReply", reply), request_id)

    # ---- authority ---------------------------------------------------------------------------------------------

    def now(self):
        return self.clock.monotonic_ns()

    def drop_joint_sample(self):
        """A joint sample lost in transport now (dora 1.1's direct zenoh path under congestion). arm_command's joint
        window starts at the fence's stop confirmation, so every window of a fence acknowledged at or before the
        loss holds the gap (SEQ_GAP) while it is inside the kept history (ARM_EXEC.md §Evidence at aaa8af1)."""
        self.gap_at_ns = self.now()

    def _scope(self, p, *, revoke=False):
        if p["binding"] != self.binding or p.get("simulated", self.simulated) is not self.simulated:
            raise Fault("BACKEND_IDENTITY")
        if "control_epoch" in p:
            epoch = int(p["control_epoch"])
            if (epoch > self.epoch) if revoke else (epoch != self.epoch):
                raise Fault("BACKEND_IDENTITY")

    def _stop(self, phase, reason, motions=None):
        for m in (motions if motions is not None else self.motions.values()):
            if m["record"]["phase"] == "ACTIVE":
                m["record"].update(phase=phase, reason=reason)

    def tick(self):
        now = self.now()
        if not self.latched and self.health_until is not None and now >= self.health_until:
            self._stop("CANCELED", "health_expired")
            self.latched = self.needs_revoke = True
        for m in self.motions.values():
            if m["record"]["phase"] != "ACTIVE":
                continue
            if now >= m["deadline"] or now >= m["lease_until"]:
                reason = "deadline" if m["deadline"] <= m["lease_until"] else "lease_expired"
                m["record"].update(phase="ABORTED", reason=reason)
                self._stop("CANCELED", "domain_stop")

    def _describe(self, p):
        return dict(protocol="arm-exec/2", binding=self.binding, simulated=self.simulated, ready=self.ready,
                    restart_required=self.restart_required, control_epoch=str(self.epoch), latched=self.latched,
                    capabilities=["arm.motion/2", "arm.lease/2", "arm.fence/2", "arm.stop_evidence/2"]
                    + (["gripper.motion/2"] if self.gripper else []),
                    api_capabilities=self.payload, max_motions=64)

    def _health(self, p):
        self._scope(p)
        sequence, now = int(p["sequence"]), self.now()
        if sequence < self.health_seq or (sequence == self.health_seq and p != self.health_last):
            raise Fault("REFUSED", "HEALTH")
        if sequence == self.health_seq:
            return {}
        until = int(p["valid_until_ns"])
        if int(p["issued_at_ns"]) > now or now >= until or until - now > self.health_max_ttl_ns:
            raise Fault("REFUSED", "HEALTH")
        self.health_seq, self.health_last, self.health_until = sequence, copy.deepcopy(p), until
        return {}

    def _healthy(self):
        return self.health_until is not None and self.now() < self.health_until

    def _dispatch(self, p):
        self._scope(p)
        known = self.motions.get(p["motion_id"])
        if known is not None:
            if known["params"] != p:
                raise Fault("REFUSED", "DUPLICATE_MOTION_ID")
            return known["record"]
        now, motion = self.now(), p["motion"]
        if self.refuse_dispatch is not None:
            raise Fault("REFUSED", self.refuse_dispatch)
        if self.latched:
            raise Fault("REFUSED", "LATCHED")
        if not self._healthy():
            raise Fault("REFUSED", "HEALTH")
        lease = int(p["lease"]["valid_until_ns"])
        if not now < lease <= now + self.lease_max_ttl_ns:
            raise Fault("REFUSED", "LEASE")
        until = motion.get("valid_until")
        if until is not None and until["clock_domain"] != self.binding["boot_id"]:
            raise Fault("REFUSED", "bad_params")
        deadline = now + int(motion["budget_ns"])
        if until is not None:
            deadline = min(deadline, int(until["value_ns"]))
        if deadline <= now:
            raise Fault("REFUSED", "DEADLINE")
        if (motion["kind"] == "gripper") != (p["resource"] == "gripper"):
            raise Fault("REFUSED", "bad_params")
        if p["resource"] == "gripper" and not self.gripper:
            raise Fault("REFUSED", "no_end_effector")
        if motion.get("frame") not in (None, "base"):
            raise Fault("REFUSED", "bad_params")
        if not motion["plan_only"] and not self.stamped:
            raise Fault("BACKEND_UNCONFIRMED", "UNSTAMPED")
        if self.estop:
            raise Fault("ESTOP_ACTIVE")
        if any(m["record"]["phase"] == "ACTIVE" and m["record"]["resource"] == p["resource"] for m in self.motions.values()):
            raise Fault("BUSY")
        record = dict(motion_id=p["motion_id"], task_id=p["task_id"], resource=p["resource"],
                      control_epoch=str(self.epoch), backend_instance=self.binding["backend_instance"],
                      phase="ACTIVE", reason="executing", plan_only=motion["plan_only"], executed=not motion["plan_only"])
        if not motion["plan_only"] and self.stop_issued_until is not None and now < self.stop_issued_until:
            # Note 8: while a fence stop is issued the gate drops (never queues) the motion's commands.
            record.update(phase="ABORTED", reason="execution_failed" if p["resource"] == "arm" else "refused:stop_pending")
        elif motion["plan_only"] and self.plan_failure is not None and p["resource"] == "arm":
            record.update(phase="ABORTED", reason=self.plan_failure, executed=False)
        elif motion["plan_only"]:
            record.update(phase="SUCCEEDED", reason="plan_only", executed=False)
            if p["resource"] == "arm":
                record["plan"] = self.plan(motion)
        self.motions[p["motion_id"]] = dict(params=copy.deepcopy(p), record=record, lease_seq=1, lease_until=lease,
                                            lease_params=None, deadline=deadline)
        return checked("MotionRecord", record)

    def plan(self, motion):
        final = dict(motion["positions"]) if motion["kind"] == "arm_joints" else {j: 0.1 for j in JOINTS}
        return dict(duration_s=1.0, points=5, max_joint_change_rad=0.1, final_joints=final)

    def _lookup(self, p):
        m = self.motions.get(p["motion_id"])
        if m is None:
            raise Fault("NOT_FOUND")
        return m["record"]

    def _renew(self, p):
        self._scope(p)
        m = self.motions.get(p["motion_id"])
        if m is None or m["record"]["task_id"] != p["task_id"]:
            raise Fault("NOT_FOUND")
        if m["record"]["phase"] != "ACTIVE":
            raise Fault("NOT_ACTIVE")
        sequence, until, now = int(p["sequence"]), int(p["valid_until_ns"]), self.now()
        if sequence == m["lease_seq"] and p == m["lease_params"]:
            return {}
        if sequence != m["lease_seq"] + 1 or not now < until <= now + self.lease_max_ttl_ns:
            raise Fault("REFUSED", "LEASE")
        m.update(lease_seq=sequence, lease_until=until, lease_params=copy.deepcopy(p))
        return {}

    def _cancel(self, p):
        self._scope(p)
        m = self.motions.get(p["motion_id"])
        if m is None:
            raise Fault("NOT_FOUND")
        if m["record"]["phase"] != "ACTIVE":
            raise Fault("NOT_ACTIVE")
        self._stop("CANCELED", "user")
        return m["record"]

    def _replay(self, p):
        old = self.ops.get(p["operation_id"])
        if old is None:
            return None
        if old[0] != p:
            raise Fault("REFUSED", "OPERATION_CONFLICT")
        return old[1]

    def _superseded(self, requested):
        return dict(binding=self.binding, simulated=self.simulated, requested_operation_id=requested,
                    current_operation_id=self.latest_revoke["request"]["operation_id"],
                    current_fence_seq=self.latest_revoke["fence_seq"], ack_pending=False)

    def _ack(self, p, receipt, stop):
        self.fence_seq += 1
        ack = dict(request=copy.deepcopy(p), receipt=receipt, fence_seq=str(self.fence_seq),
                   applied_fence_seq=str(self.fence_seq), ack_at_ns=str(self.now()))
        self.fences[self.fence_seq] = dict(ack=ack, stop=stop, kind=p["kind"])
        self.ops[p["operation_id"]] = (copy.deepcopy(p), ack)
        return ack

    def _retire(self, p):
        self._scope(p)
        replay = self._replay(p)
        if replay is not None:
            return replay
        m = self.motions.get(p["motion_id"])
        if m is None or m["record"]["task_id"] != p["task_id"]:
            raise Fault("NOT_FOUND")
        if self.latched or m["record"]["reason"] == "revoked" or m.get("revoked_by"):
            raise Fault("FENCE_SUPERSEDED", superseded=self._superseded(p["operation_id"]))
        active = m["record"]["phase"] == "ACTIVE"
        if active:
            m["record"].update(phase="CANCELED", reason="retired")
            self._stop("CANCELED", "domain_stop")
        settle = (self.settle_stop and not active and m["record"]["executed"]
                  and not any(o["record"]["phase"] == "ACTIVE" for o in self.motions.values()))
        if active or settle:
            self.stop_issued_until = self.now() + MS
        receipt = dict(robot_id=self.binding["robot_id"], backend_instance=self.binding["backend_instance"],
                       control_epoch=p["control_epoch"], resource=m["record"]["resource"], task_id=p["task_id"],
                       motion_id=p["motion_id"], retired=True)
        return self._ack(p, receipt, active or settle)

    def _revoke(self, p):
        self._scope(p, revoke=True)
        replay = self._replay(p)
        if replay is not None:
            return replay
        if int(p["stop_revision"]) < self.last_revision:
            raise Fault("FENCE_SUPERSEDED", superseded=self._superseded(p["operation_id"]))
        self._stop("CANCELED", "revoked")
        receipt = dict(robot_id=self.binding["robot_id"], backend_instance=self.binding["backend_instance"],
                       control_epoch=p["control_epoch"], resources=self.binding["resources"], revoked=True)
        ack = self._ack(p, receipt, True)
        self.latched, self.needs_revoke = True, self.estop     # a revoke under a held estop is voided (note 2)
        self.last_revision, self.latest_revoke = int(p["stop_revision"]), ack
        return ack

    def _evidence(self, p):
        self._scope(p)
        fence = self.fences.get(int(p["after_fence_seq"]))
        if fence is None:
            raise Fault("NOT_FOUND")
        if self.latest_revoke is not None and int(self.latest_revoke["fence_seq"]) > int(p["after_fence_seq"]):
            raise Fault("FENCE_SUPERSEDED", superseded=self._superseded(fence["ack"]["request"]["operation_id"]))
        if not 1 <= int(p["window_ns"]) <= self.window_history_ns:
            raise Fault("REFUSED", "bad_params")
        if not fence["stop"]:
            raise Fault("BACKEND_UNCONFIRMED", "NO_FENCE_STOP")
        if self.evidence_mode == "stop_failed":
            raise Fault("BACKEND_UNCONFIRMED", "STOP_FAILED")
        if any(m["record"]["phase"] == "ACTIVE" for m in self.motions.values()):
            raise Fault("BACKEND_UNCONFIRMED", "MOTION_ACTIVE")
        if self.evidence_mode == "unstamped":
            raise Fault("BACKEND_UNCONFIRMED", "UNSTAMPED")
        if self.evidence_mode == "gap":
            raise Fault("BACKEND_UNCONFIRMED", "SEQ_GAP")
        ack_at, now, boot = int(fence["ack"]["ack_at_ns"]), self.now(), self.binding["boot_id"]
        if self.gap_at_ns is not None and ack_at <= self.gap_at_ns and now - self.gap_at_ns < self.window_history_ns:
            raise Fault("BACKEND_UNCONFIRMED", "SEQ_GAP")
        changed, newest = ack_at + MS, now - self.sample_lag_ns
        if self.evidence_mode == "pending" or newest - changed < int(p["window_ns"]):
            raise Fault("STOP_PENDING")
        roles = dict(
            system=dict(source_id="arm_status", source_instance="adapter-1", seq="40", sampled_at=stamp(changed, boot),
                        stop_id=f"arm-exec:f{p['after_fence_seq']}:{self.binding['backend_instance'][:8]}",
                        stop_state="confirmed", stop_changed_at=stamp(changed, boot)),
            joint_motion=dict(source_id="arm_joint_state", source_instance="adapter-1", first_seq="100", last_seq="120",
                              samples="21", window_start=stamp(changed, boot, self.stamp_uncertainty_ns),
                              window_end=stamp(newest, boot, self.stamp_uncertainty_ns),
                              max_gap_ns=str(5 * MS), joint_position_range_rad=dict(self.joint_range)))
        if self.gripper:
            roles["gripper"] = dict(source_id="arm_status", source_instance="adapter-1", seq="41",
                                    sampled_at=stamp(newest, boot, self.gripper_uncertainty_ns),
                                    state=self.gripper_state, fault=None)
        return dict(binding=self.binding, simulated=self.simulated, control_epoch=p["control_epoch"],
                    fence=fence["ack"], roles=roles)

    def _rearm(self, p):
        a = p["attempt"]
        self._scope(a)
        if a["attempt_id"] in self.attempts:
            old, outcome = self.attempts[a["attempt_id"]]
            if old != p:
                raise Fault("REFUSED", "OPERATION_CONFLICT")
            if isinstance(outcome, Fault):
                raise outcome
            return outcome
        try:
            if self.estop:
                raise Fault("ESTOP_ACTIVE")
            if not self.latched:
                raise Fault("REFUSED", "NOT_LATCHED")
            if int(a["expected_epoch"]) != self.epoch:
                raise Fault("BACKEND_IDENTITY")
            if self.needs_revoke:
                raise Fault("REFUSED", "REVOKE_REQUIRED")
            if p["fence"] != self.latest_revoke or a["stop_revision"] != self.latest_revoke["request"]["stop_revision"]:
                raise Fault("FENCE_SUPERSEDED", superseded=self._superseded(p["fence"]["request"]["operation_id"]))
            if self.now() >= int(a["D_adapter"]):
                raise Fault("REFUSED", "DEADLINE")
            if not self._healthy():
                raise Fault("REFUSED", "HEALTH")
            if self.evidence_mode in ("pending", "stop_failed"):
                raise Fault("STOP_PENDING" if self.evidence_mode == "pending" else "BACKEND_UNCONFIRMED",
                            None if self.evidence_mode == "pending" else "STOP_FAILED")
        except Fault as fault:
            self.attempts[a["attempt_id"]] = (copy.deepcopy(p), fault)
            raise
        self.epoch, self.latched = int(a["new_epoch"]), False
        result = dict(attempt_id=a["attempt_id"], control_epoch=a["new_epoch"], armed_at_ns=str(self.now()))
        self.attempts[a["attempt_id"]] = (copy.deepcopy(p), result)
        return result

    def _state(self, p):
        boot, now = self.binding["boot_id"], self.now()
        sample = dict(source_id="arm_joint_state", source_instance="adapter-1", seq="200", sampled_at=stamp(now, boot))
        if self.state_unavailable:                 # no stamped joint sample yet (ARM_EXEC.md: sample null)
            sample = None
        gripper = None
        if self.gripper:
            gripper = dict(kind="gripper", position=0.5, target=None, id=None, state=self.gripper_state, fault=None,
                           age_s=0.01, sample=dict(sample, source_id="arm_status"))
        return dict(binding=self.binding, control_epoch=str(self.epoch), latched=self.latched,
                    joints=dict(names=list(JOINTS), positions=[0.1] * 4, sample=sample),
                    tool_pose=dict(position=[0.3, 0.0, 0.4], orientation=[0.0, 0.0, 0.0, 1.0], frame="base",
                                   age_s=0.01, sample=sample),
                    gripper=gripper, gate=dict(latched=self.latched), motions=[m["record"] for m in self.motions.values()
                                                                              if m["record"]["phase"] == "ACTIVE"])

    # ---- test controls -----------------------------------------------------------------------------------------

    def evict_retire(self, task_id):
        """arm_command keeps its operation journal bounded (max_pending 16): after about 8 more motions a task's retire
        record is gone, and its motion is revoked_by the domain's latest revoke, so a duplicate retire of that task
        is FENCE_SUPERSEDED (epyc-arm C3 #41)."""
        self.ops.pop("rt." + task_id)
        motion = next(m for m in self.motions.values() if m["record"]["task_id"] == task_id)
        motion["revoked_by"] = self.latest_revoke["request"]["operation_id"]

    def complete(self, motion_id, *, outcome="reached", offset=0.0):
        """End an ACTIVE motion SUCCEEDED with its measured arrival (stamped now)."""
        m = self.motions[motion_id]
        record, boot = m["record"], self.binding["boot_id"]
        record.update(phase="SUCCEEDED", reason="arrived", executed=True)
        if record["resource"] == "arm":
            record["plan"] = self.plan(m["params"]["motion"])
            positions = {k: v + offset for k, v in record["plan"]["final_joints"].items()}
            record["measured"] = dict(source_id="arm_joint_state", seq="150", sampled_at=stamp(self.now(), boot),
                                      positions=positions, tolerance_rad=0.02)
        else:
            record["measured"] = dict(outcome=outcome, position=m["params"]["motion"]["position"],
                                      source_id="arm_status", seq="151", sampled_at=stamp(self.now(), boot))
        checked("MotionRecord", record)

    def operator_stop(self, phase="ABORTED", reason="operator_stop"):
        """A stop taken at the arm itself (its operator port), not by the gateway: active motions end and the arm
        latches; the next gateway revoke supersedes it as usual."""
        self._stop(phase, reason)
        self.latched = self.needs_revoke = True

    def abort(self, motion_id, reason="execution_failed"):
        self.motions[motion_id]["record"].update(phase="ABORTED", reason=reason)
        self._stop("CANCELED", "domain_stop")
