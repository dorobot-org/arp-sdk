"""ArmProvider: the gateway's arm-exec/2 client for one arm stop domain (the arm and its gripper).

arm-exec/2 is dora-moveit's (``docs/ARM_EXEC.md`` at aaa8af1, dora-moveit master; schema and vectors copied byte-identical, SHA-256
pinned in ``packages/arp-sdk/contracts/SYNC.md``). The binding is fixed at connect: a changed backend instance,
boot or ``restart_required`` invalidates the provider until the gateway restarts (no hot rebind, design §3.1).

What this provider decides, and what it leaves to the coordinator:

* Every request and reply passes the pinned schema. A lost reply is an unknown outcome, resolved by ``lookup``.
* Results are mapped to robot-exec/2 ``TaskResult`` values; stop envelopes to ``StopEvidenceV2``. The arm's stop
  thresholds (stillness, window, maximum gap) are the gateway's checks (``sessions``), never arm-exec/2's.
* Epochs: the coordinator's epoch may run ahead of the backend's when a rearm was reserved but not applied. A stop is
  always honoured, so ``revoke``, ``evidence`` and ``rearm`` speak the backend's current epoch (read with ``describe``)
  while their receipts name the coordinator's (ledger ruling, Task 8).
"""
import asyncio
import copy
import json
import math
import os
import socket
import uuid
from pathlib import Path

from open_robot_sdk import _native
from .arm_execution_wire import checked, encode_message, parse_message, uint64
from .capabilities import check_capabilities
from ..execution.store import fail

PROTOCOL = "arm-exec/2"
CAPABILITIES = ("arm.motion/2", "arm.lease/2", "arm.fence/2", "arm.stop_evidence/2")
GRIPPER_CAPABILITY = "gripper.motion/2"
ERRORS = json.loads(Path(__file__).with_name("arm_errors.json").read_text(encoding="utf-8"))
PHASES = {"ACTIVE": "running", "SUCCEEDED": "succeeded", "CANCELED": "cancelled"}
_NOT_OURS = object()
# arm-exec/2 keeps 30 s of samples; an evidence window_ns above it is REFUSED bad_params (ARM_EXEC.md §Evidence).
WINDOW_HISTORY_NS = 30_000_000_000


def arm_error(error: dict):
    """The gateway SdkError for one schema-checked ArmError (``arm_errors.json``); never echoes request input."""
    code, detail = error["code"], error.get("detail")
    if code == "REFUSED":
        mapped = ERRORS["refused"][detail]
    elif code == "BACKEND_UNCONFIRMED":
        mapped = ERRORS["backend_unconfirmed"][detail]
    else:
        mapped, detail = ERRORS["codes"][code], None    # free-text details stay at the backend
    result = fail(mapped, "arm-exec/2 " + code + (" " + detail if detail else ""))
    result.arm_code, result.arm_detail = code, detail
    if code == "FENCE_SUPERSEDED":
        result.summary = copy.deepcopy(error["superseded"])
    return result


def definite_refusal(error) -> bool:
    """Refused before the driver: the motion id is not recorded (ARM_EXEC.md dispatch steps 3-11)."""
    code = getattr(error, "arm_code", None)
    return code in ERRORS["definite_refusals"] and getattr(error, "arm_detail", None) != "DUPLICATE_MOTION_ID"


def encode_request(op: str, params: dict, *, token: str, request_id: str) -> bytes:
    return encode_message("ArmRequest", dict(v=PROTOCOL, id=request_id, token=token, op=op, params=params))


def decode_reply(raw, request_id: str):
    """The value of our reply, ``_NOT_OURS`` for another request's, or the mapped error. A reply the schema refuses
    is BACKEND_PROTOCOL. The generic error (id ``invalid``) answers the one request of a connected socket."""
    try:
        reply = parse_message("ArmReply", raw).value
    except ValueError:
        raise fail("BACKEND_PROTOCOL", "invalid arm-exec/2 reply") from None
    if reply["id"] != request_id and not (reply["id"] == "invalid" and reply["ok"] is False):
        return _NOT_OURS
    if reply["ok"]:
        return reply["value"]
    raise arm_error(reply["error"])


class ArmExecRpc:
    """Loopback UDP transport: one connected socket per request, so only that endpoint's datagrams are read."""

    def __init__(self, endpoint: dict):
        if endpoint["host"] != "127.0.0.1":
            raise ValueError("arm-exec/2 endpoint must be robot-local loopback")
        self.address = (endpoint["host"], endpoint["port"])
        self.timeout = endpoint["timeout_s"]
        self._token = os.environ.get(endpoint["token_env"])
        if not self._token:
            raise ValueError("arm-exec/2 credential environment variable missing")
        self._slots = asyncio.Semaphore(16)

    async def call(self, op: str, params: dict):
        request_id = "g" + uuid.uuid4().hex
        payload = encode_request(op, params, token=self._token, request_id=request_id)
        async with asyncio.timeout(self.timeout):
            async with self._slots:
                loop = asyncio.get_running_loop()
                with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                    sock.setblocking(False)
                    sock.connect(self.address)
                    await loop.sock_sendall(sock, payload)
                    while True:
                        value = decode_reply(await loop.sock_recv(sock, 65536), request_id)
                        if value is not _NOT_OURS:
                            return value


def _wire_time(stamp: dict) -> dict:
    return {k: str(stamp[k]) if k != "clock_domain" else stamp[k] for k in ("value_ns", "clock_domain", "uncertainty_ns")}


def _time(stamp: dict) -> dict:
    return dict(value_ns=uint64(stamp["value_ns"]), clock_domain=stamp["clock_domain"],
                uncertainty_ns=uint64(stamp["uncertainty_ns"]))


class ArmProvider:
    protocol = PROTOCOL

    @classmethod
    async def connect(cls, component, *, robot_id: str, clock, resources, simulated: bool, rpc=None):
        """Open the arm component: ``describe`` must name this robot, boot and resources, be ready, offer exactly the
        arm-exec/2 capabilities and carry ``arm_api`` capabilities that match the profile's pin."""
        self = cls()
        self.component, self.robot_id, self.clock = component, robot_id, clock
        self.resources, self.simulated = list(resources), simulated
        self.execution, self.stop_evidence = getattr(component, "execution", None), component.stop_evidence
        self.rpc = rpc if rpc is not None else ArmExecRpc(component.endpoint)
        self._invalid, self._binding, self.capabilities = False, None, None
        self._motions, self._leases, self._retired = {}, {}, {}
        self._revoke, self._generation, self._rearmed = None, 0, {}
        self._proven = {}       # resource -> fence_seq of the latest revoke whose stop window it last read clean
        # start + end uncertainty_ns of the last joint window read (G4): the gateway proves span - uncertainties >=
        # window_ns, so the next evidence request asks the arm for that much more raw span.
        self._window_allowance = 0
        self._health_seq, self._health_lock, self._renew_locks = 0, asyncio.Lock(), {}
        frames = component.frames_map
        self._to_arm = {robot: arm for arm, robot in frames.items()}
        description = await self._describe()
        self.backend_instance = self._binding["backend_instance"]
        self._epoch = uint64(description["control_epoch"])
        return self

    # ---- identity -------------------------------------------------------------------------------------------

    @property
    def invalid(self) -> bool:
        return self._invalid

    @property
    def binding(self) -> dict:
        return copy.deepcopy(self._binding)

    def _invalidate(self):
        self._invalid = True

    async def _describe(self) -> dict:
        """Read ``describe`` and hold it to the fixed binding. A difference of identity (binding, instance, pinned
        capabilities, mode, capability set) or ``restart_required`` (kept for the life of the backend process)
        invalidates this provider; not ready, a lost reply or a malformed one only raise (review I1)."""
        if self._invalid:
            raise fail("BACKEND_IDENTITY", "arm-exec/2 provider requires a gateway restart")
        d = checked("Describe", await self.rpc.call("describe", {}))
        try:
            self._hold(d)
        except Exception:
            self._invalidate()
            raise
        if d["ready"] is not True:
            raise fail("BACKEND_NOT_READY", "arm-exec/2 is not ready")
        return d

    def _hold(self, d: dict) -> None:
        b = d["binding"]
        expected = list(CAPABILITIES) + ([GRIPPER_CAPABILITY] if "gripper" in self.resources else [])
        if (d["protocol"] != PROTOCOL or d["simulated"] is not self.simulated or d["restart_required"] is not False
                or sorted(d["capabilities"]) != sorted(expected) or len(d["capabilities"]) != len(expected)):
            raise fail("BACKEND_NOT_READY", "arm-exec/2 description or mode differs from the profile, or it needs a restart")
        if (b["robot_id"], b["boot_id"], b["resources"]) != (self.robot_id, self.clock.boot_id, self.resources):
            raise fail("BACKEND_IDENTITY", "arm-exec/2 binding names another robot, boot or resource set")
        caps = check_capabilities(d["api_capabilities"], self.component.pin)
        if caps.instance_id != b["backend_instance"]:
            raise fail("BACKEND_IDENTITY", "arm-exec/2 backend_instance is not the arm_api instance")
        if self._binding is not None and (b != self._binding or caps.instance_id != self.capabilities.instance_id):
            raise fail("BACKEND_IDENTITY", "arm-exec/2 binding changed: its history is gone")
        if self._binding is None:
            self._binding, self.capabilities = b, caps

    async def _call(self, op: str, params: dict):
        """Invalidation blocks every positive operation; a stop (revoke, retire) is still sent: arm-exec/2 honours
        it after restart_required, and another backend refuses it by scope (BACKEND_IDENTITY)."""
        if self._invalid and op not in ("revoke", "retire"):
            raise fail("BACKEND_IDENTITY", "arm-exec/2 provider binding invalidated")
        try:
            return await self.rpc.call(op, params)
        except Exception as error:
            if getattr(error, "arm_detail", None) in ("NEW_INSTANCE", "BOOT_MISMATCH"):
                self._invalidate()    # restart_required at the backend: no positive op ever again
            raise

    async def _backend_epoch(self) -> int:
        """The backend's current epoch, read with ``describe`` (which also re-checks the binding)."""
        self._epoch = uint64((await self._describe())["control_epoch"])
        return self._epoch

    async def _fence_epoch(self, control_epoch: int) -> int:
        """The epoch a revoke speaks: the coordinator's, never above the backend's. The backend's is read with a
        describe that only has to name this binding: a stop never waits on readiness or on a lost describe, and
        then falls back to the last known backend epoch (which arm-exec/2's epoch never falls below)."""
        try:
            d = checked("Describe", await self.rpc.call("describe", {}))
            if d["binding"] == self._binding:
                self._epoch = uint64(d["control_epoch"])
        except Exception:
            pass
        return min(control_epoch, self._epoch)

    def _scope(self, epoch: int) -> dict:
        return dict(binding=self.binding, control_epoch=str(epoch))

    # ---- motions --------------------------------------------------------------------------------------------

    def wire_motion(self, motion: dict) -> dict:
        """The robot-exec/2 motion as arm-exec/2 takes it: verbatim, with its robot frame mapped to the arm's."""
        value = copy.deepcopy(motion)
        if "frame" in value:
            if value["frame"] not in self._to_arm:
                raise fail("UNSUPPORTED_FRAME", "the arm offers no such frame")
            value["frame"] = self._to_arm[value["frame"]]
        value["budget_ns"] = str(value["budget_ns"])
        if value.get("valid_until") is not None:
            value["valid_until"] = _wire_time(value["valid_until"])
        return checked("Motion", value)

    def _dispatch_params(self, record: dict, valid_until_ns: int) -> dict:
        return dict(self._scope(record["control_epoch"]), task_id=record["task"]["task_id"],
                    motion_id=record["backend_goal_id"], resource=record["resource"],
                    motion=self.wire_motion(record["motion"]), lease=dict(sequence="1", valid_until_ns=str(valid_until_ns)))

    async def dispatch(self, record: dict) -> dict:
        """A BackendReceipt. The lease is the supervisor's latest renewal; without one nothing is sent."""
        record = _native.validate_model("DispatchRecordV2", record)
        goal = record["backend_goal_id"]
        lease = self._leases.get(goal)
        if lease is None:
            raise fail("LEASE_UNAVAILABLE", "no lease renewal precedes this arm-exec/2 dispatch")
        params = self._dispatch_params(record, lease)
        motion = self._motions.setdefault(goal, dict(task_id=record["task"]["task_id"], resource=record["resource"],
                                                     epoch=record["control_epoch"], sequence=None))
        try:
            value = checked("MotionRecord", await self._call("dispatch", params))
        except Exception as error:
            if definite_refusal(error):
                return {"kind": "rejected", "value": dict(code=error.code, category="backend", retry_advice="never",
                        submission="rejected", request_id=record["request_id"], task_id=record["task"]["task_id"],
                        detail=str(error))}
            raise
        self._check_record(value, record)
        motion["sequence"] = 1
        return {"kind": "accepted", "value": goal}

    def _check_record(self, value: dict, record: dict) -> None:
        if (value["motion_id"], value["task_id"], value["resource"], uint64(value["control_epoch"]),
                value["backend_instance"]) != (record["backend_goal_id"], record["task"]["task_id"], record["resource"],
                                               record["control_epoch"], self.backend_instance):
            raise fail("BACKEND_IDENTITY", "arm-exec/2 record belongs to another motion, task or epoch")

    async def lookup(self, goal: str) -> dict:
        """The record behind a goal: phase None when the backend does not know it (never proof of non-execution)."""
        try:
            value = checked("MotionRecord", await self._call("lookup", dict(motion_id=goal)))
        except Exception as error:
            if getattr(error, "arm_code", None) == "NOT_FOUND":
                return dict(backend_goal_id=goal, backend_instance=self.backend_instance, control_epoch=None,
                            phase=None, record=None)
            raise
        if value["motion_id"] != goal or value["backend_instance"] != self.backend_instance:
            raise fail("BACKEND_IDENTITY", "arm-exec/2 lookup answered another motion or instance")
        phase = PHASES.get(value["phase"])
        if value["phase"] == "ABORTED":
            phase = "timed_out" if value["reason"] == "deadline" else "failed"
        return dict(backend_goal_id=goal, backend_instance=self.backend_instance,
                    control_epoch=uint64(value["control_epoch"]), phase=phase, record=value)

    def task_result(self, record: dict, dispatch: dict) -> dict:
        """The robot-exec/2 TaskResult of a SUCCEEDED record, checked against the dispatch (BACKEND_RESULT_UNPROVEN)."""
        def unproven(detail):
            return fail("BACKEND_RESULT_UNPROVEN", detail)
        if record["phase"] != "SUCCEEDED" or record["resource"] != dispatch["resource"]:
            raise unproven("only a succeeded record of the task's resource has a result")
        if record["plan_only"] is not dispatch["motion"]["plan_only"]:
            raise unproven("plan_only differs from the dispatched motion")
        measured = record.get("measured")
        if measured is not None:
            stamp = _time(measured["sampled_at"])
            if (stamp["clock_domain"] != dispatch["boot_id"]
                    or stamp["value_ns"] + stamp["uncertainty_ns"] > min(self.clock.monotonic_ns(), dispatch["hard_deadline_ns"])):
                raise unproven("arrival sample time is not of this boot or lies after the deadline")
        if dispatch["resource"] == "gripper":
            result = dict(kind="gripper", executed=record["executed"], measured=None)
            if measured is not None:
                result["measured"] = dict(measured, seq=uint64(measured["seq"]), sampled_at=_time(measured["sampled_at"]))
            return _native.validate_model("TaskResult", result)
        plan = record["plan"]
        joints = {j["name"] for j in self.capabilities.limits["joints"]}
        if set(plan["final_joints"]) != joints:
            raise unproven("the plan names other joints than the commandable chain")
        if record["executed"] and plan["points"] < 1:
            raise unproven("an executed motion has a planned trajectory")
        result = dict(kind="arm_motion", executed=record["executed"], plan=plan, measured=None)
        if measured is not None:
            tolerance = self.capabilities.raw["tolerances"]["arrival_tolerance"]
            if measured["tolerance_rad"] > tolerance:
                raise unproven("arrival tolerance above the arm's declared arrival_tolerance")
            result["measured"] = dict(measured, seq=uint64(measured["seq"]), sampled_at=_time(measured["sampled_at"]))
        return _native.validate_model("TaskResult", result)

    async def renew(self, renewal: dict) -> None:
        """Before dispatch the latest renewal becomes the dispatch lease; after it, each renews with the next
        sequence. A motion that already ended needs no lease (NOT_ACTIVE is not a failure)."""
        renewal = _native.validate_model("LeaseRenewalV2", renewal)
        goal = renewal["backend_goal_id"]
        motion = self._motions.get(goal)
        if motion is None or motion["sequence"] is None:
            self._leases[goal] = renewal["valid_until_ns"]
            return
        async with self._renew_locks.setdefault(goal, asyncio.Lock()):    # one renewal of a motion at a time (I3)
            sequence = motion["sequence"] + 1
            params = dict(self._scope(renewal["control_epoch"]), task_id=renewal["task_id"], motion_id=goal,
                          sequence=str(sequence), valid_until_ns=str(renewal["valid_until_ns"]))
            try:
                await self._call("renew", params)
            except Exception as error:
                if getattr(error, "arm_code", None) == "NOT_ACTIVE":
                    return
                raise
            motion["sequence"] = sequence

    async def cancel(self, goal: str, control_epoch: int) -> None:
        """arm-exec/2 ``cancel``: stops the whole domain (the sibling's motion ends CANCELED too). The coordinator
        retires instead, which fences the motion before it stops it."""
        motion = self._motions.get(goal)
        if motion is None:
            raise fail("BACKEND_NOT_FOUND", "this provider never dispatched that motion")
        params = dict(self._scope(control_epoch), task_id=motion["task_id"], motion_id=goal)
        checked("MotionRecord", await self._call("cancel", params))

    # ---- fences, evidence, rearm ------------------------------------------------------------------------------

    def _fence_request(self, epoch: int, **fields) -> dict:
        return dict(binding=self.binding, simulated=self.simulated, control_epoch=str(epoch), **fields)

    async def _fence(self, op: str, request: dict) -> dict:
        ack = checked("FenceAck", await self._call(op, request))
        if ack["request"] != request:
            raise fail("FENCE_CONFLICT", "arm-exec/2 fence acknowledges another request")
        if uint64(ack["ack_at_ns"]) > self.clock.monotonic_ns():
            raise fail("CLOCK_INVALID", "arm-exec/2 fence acknowledged in the future")
        return ack

    async def retire(self, record: dict) -> dict:
        """Retire one task's motion (final; stopped if active; the domain stays armed). TaskFenceReceipt."""
        record = _native.validate_model("DispatchRecordV2", record)
        task_id, goal = record["task"]["task_id"], record["backend_goal_id"]
        request = self._fence_request(record["control_epoch"], operation_id="rt." + task_id, kind="retire",
                                      task_id=task_id, motion_id=goal)
        ack = await self._fence("retire", request)
        self._retired[task_id] = ack
        return dict(robot_id=self.robot_id, resource=record["resource"], backend_goal_id=goal,
                    backend_instance=self.backend_instance, control_epoch=record["control_epoch"], retired=True)

    def retire_held(self, record: dict) -> bool:
        """Whether this provider holds the acknowledged retire of ``record``'s motion. A retire is final, so a later
        settle pass reuses it (its evidence reads cite that fence) instead of sending it again: arm_command keeps its
        operation journal bounded, and a duplicate of an evicted retire is FENCE_SUPERSEDED (C3 #41)."""
        ack = self._retired.get(record["task"]["task_id"])
        return (ack is not None and ack["request"]["motion_id"] == record["backend_goal_id"]
                and uint64(ack["request"]["control_epoch"]) == record["control_epoch"])

    def _revoke_anew(self, error, latest) -> None:
        """Move the revoke generation on when the latest revoke can never prove the stop, so the next proof revokes
        anew instead of replaying its acknowledgement:
        - FENCE_SUPERSEDED: the backend holds a later revoke this provider did not send (a gateway restart reused
          rv.<E>.<S>.0 and replayed an older acknowledgement);
        - SEQ_GAP: the joint window starts at the fence's stop confirmation, so a sample lost in transport inside it
          (dora 1.1's direct zenoh path) fails every read of that fence until the backend's 30 s history drops it;
          dora-moveit ARM_EXEC.md §Evidence (aaa8af1) has the gateway revoke again for a new confirmation and a new
          window. No other unconfirmed detail is cured by a new fence, so those replay.
        Once per fence: only for the latest revoke (``latest``, the one the failing read or rearm cited), and only
        while the generation is still the one it was sent with; a stale read of an older fence moves nothing."""
        if (latest is None or self._revoke is None or latest["generation"] != self._generation
                or self._revoke["ack"]["fence_seq"] != latest["ack"]["fence_seq"]):
            return
        if getattr(error, "arm_code", None) == "FENCE_SUPERSEDED" or getattr(error, "arm_detail", None) == "SEQ_GAP":
            self._generation += 1

    async def revoke(self, resource: str, control_epoch: int, *, stop_revision: int) -> dict:
        """Revoke the whole domain at the backend's current epoch (never above the coordinator's). One backend revoke
        serves both members of a domain proof: the same request replays its first acknowledgement."""
        epoch = await self._fence_epoch(control_epoch)
        generation = self._generation
        operation = f"rv.{epoch}.{stop_revision}.{generation}"
        request = self._fence_request(epoch, operation_id=operation, kind="revoke", stop_revision=str(stop_revision))
        ack = await self._fence("revoke", request)
        self._revoke = dict(ack=ack, control_epoch=control_epoch, generation=generation)
        return dict(robot_id=self.robot_id, resource=resource, control_epoch=control_epoch,
                    backend_instance=self.backend_instance, revoked=True)

    async def read_evidence(self, resource: str, *, task_id: str | None = None) -> dict:
        """StopEvidenceV2 of ``resource`` for the task's retire fence, or else for the latest revoke. A clean read of
        the latest revoke marks the resource proven under that fence; a failed one unmarks every resource proven
        under it (the rearm cites only a fence whose windows all read clean, with no failure since)."""
        if self.stop_evidence is None:
            raise fail("EVIDENCE_POLICY_MISSING", "the arm profile has no stop_evidence window")
        latest = self._revoke if task_id is None else None
        try:
            value = await self._read_evidence(resource, task_id)
        except Exception as error:
            if latest is not None:
                fence = latest["ack"]["fence_seq"]
                self._proven = {r: f for r, f in self._proven.items() if f != fence}
                self._revoke_anew(error, latest)
            raise
        if latest is not None:
            self._proven[resource] = latest["ack"]["fence_seq"]
        return value

    async def _read_evidence(self, resource: str, task_id: str | None) -> dict:
        if task_id is not None:
            ack, epoch = self._retired.get(task_id), None
            if ack is None:
                raise fail("RECOVERY_UNPROVEN", "no retire fence of this task")
            epoch = uint64(ack["request"]["control_epoch"])
        else:
            if self._revoke is None:
                raise fail("RECOVERY_UNPROVEN", "no revoke fence yet")
            ack, epoch = self._revoke["ack"], self._revoke["control_epoch"]
        window_ns = self.stop_evidence["window_ns"] + self._window_allowance
        if window_ns > WINDOW_HISTORY_NS:
            self._window_allowance = 0          # learned anew by the next read; never proves while it stays large
            raise fail("RECOVERY_UNPROVEN", "window_ns plus the joint stamps' uncertainty exceeds the arm's history")
        params = dict(binding=self.binding, control_epoch=ack["request"]["control_epoch"],
                      after_fence_seq=ack["fence_seq"], window_ns=str(window_ns))
        envelope = checked("StopEnvelope", await self._call("evidence", params))
        roles = envelope["roles"]
        if (envelope["binding"] != self._binding or envelope["simulated"] is not self.simulated
                or envelope["fence"] != ack or envelope["control_epoch"] != ack["request"]["control_epoch"]):
            raise fail("FENCE_CONFLICT", "arm-exec/2 evidence belongs to another binding or fence")
        now = self.clock.monotonic_ns()
        if resource == "gripper":
            role = roles.get("gripper")
            if role is None:
                raise fail("BACKEND_UNCONFIRMED", "arm-exec/2 evidence has no gripper role")
            stamp = _time(role["sampled_at"])
            if stamp["clock_domain"] != self.clock.boot_id or stamp["value_ns"] > now:
                raise fail("RECOVERY_UNPROVEN", "gripper sample is not of this boot or lies in the future")
            if stamp["value_ns"] + stamp["uncertainty_ns"] > now:
                # The gateway proves a stamp only once its uncertainty has elapsed: pending, read again later.
                raise fail("STOP_PENDING", "gripper sample's stamp uncertainty has not elapsed yet")
            value = dict(kind="gripper", robot_id=self.robot_id, resource="gripper", control_epoch=epoch,
                         source_id=role["source_id"], sampled_at=stamp, state=role["state"], fault=role["fault"])
            return _native.validate_model("StopEvidenceV2", value)
        system, joints = roles["system"], roles["joint_motion"]
        start, end = _time(joints["window_start"]), _time(joints["window_end"])
        if (start["clock_domain"] != self.clock.boot_id or end["clock_domain"] != self.clock.boot_id
                or start["value_ns"] < uint64(ack["ack_at_ns"]) or end["value_ns"] > now):
            raise fail("RECOVERY_UNPROVEN", "joint window is not of this boot, starts before the fence or lies ahead")
        if set(joints["joint_position_range_rad"]) != {j["name"] for j in self.capabilities.limits["joints"]}:
            raise fail("RECOVERY_UNPROVEN", "joint window does not cover exactly the commandable chain")
        self._window_allowance = allowance = start["uncertainty_ns"] + end["uncertainty_ns"]
        if end["value_ns"] - start["value_ns"] - allowance < self.stop_evidence["window_ns"]:
            # Long enough for the arm, short once the stamps' uncertainty is taken off (as the gateway proves it):
            # still pending, like the arm's own STOP_PENDING; the next read asks for the larger raw span.
            raise fail("STOP_PENDING", "joint window is shorter than window_ns after the stamps' uncertainty")
        if end["value_ns"] + end["uncertainty_ns"] > now:
            # As the gripper: the window end proves once its uncertainty has elapsed (the gateway's freshness check).
            raise fail("STOP_PENDING", "joint window end's stamp uncertainty has not elapsed yet")
        value = dict(kind="arm", robot_id=self.robot_id, resource="arm", control_epoch=epoch,
                     source_id=joints["source_id"], adapter_stop=dict(id=system["stop_id"], state="confirmed"),
                     window_start=start, window_end=end, first_seq=uint64(joints["first_seq"]),
                     last_seq=uint64(joints["last_seq"]), samples=uint64(joints["samples"]),
                     max_gap_ns=uint64(joints["max_gap_ns"]), joint_position_range_rad=joints["joint_position_range_rad"])
        return _native.validate_model("StopEvidenceV2", value)

    async def rearm(self, resource: str, expected_epoch: int, new_epoch: int, reason: str) -> dict:
        """One arm-exec/2 rearm per coordinator attempt, with the latest revoke's acknowledgement; the second member
        of the domain reuses its result. Sent only when every resource of the domain read its stop window clean under
        that revoke, with no failed read of it since. A refused attempt is final (a later attempt has a new
        attempt_id); a REVOKE_REQUIRED refusal (a revoke voided by the operator's estop) makes the next proof revoke
        anew."""
        key = (expected_epoch, new_epoch)
        if key not in self._rearmed:
            if self.execution is None:
                raise fail("EXECUTION_POLICY_MISSING", "the arm profile has no execution policy (rearm budgets)")
            latest = self._revoke
            if latest is None or latest["control_epoch"] != expected_epoch:
                raise fail("RECOVERY_UNPROVEN", "rearm needs this epoch's revoke")
            if any(self._proven.get(r) != latest["ack"]["fence_seq"] for r in self.resources):
                # One backend rearm re-enables the whole domain on this fence (scoped review, Important 1).
                raise fail("RECOVERY_UNPROVEN", "rearm needs every stop window of the latest revoke read clean")
            backend = await self._backend_epoch()
            if backend > expected_epoch or new_epoch <= backend:
                raise fail("BACKEND_IDENTITY", "the arm backend's epoch is ahead of the gateway's")
            now = self.clock.monotonic_ns()
            budgets = self.execution["rearm_budgets_ns"]
            ack = latest["ack"]
            attempt = dict(binding=self.binding, simulated=self.simulated, attempt_id="ra." + uuid.uuid4().hex,
                           expected_epoch=str(backend), new_epoch=str(new_epoch),
                           stop_revision=ack["request"]["stop_revision"], reason=reason,
                           D_adapter=str(now + budgets["adapter"]), D_relay=str(now + budgets["relay"]),
                           D_provider=str(now + budgets["provider"]))
            try:
                value = checked("RearmResult", await self._call("rearm", dict(attempt=attempt, fence=ack)))
            except Exception as error:
                if getattr(error, "arm_detail", None) == "REVOKE_REQUIRED":
                    self._generation += 1
                self._revoke_anew(error, latest)
                raise
            now = self.clock.monotonic_ns()
            if (value["attempt_id"] != attempt["attempt_id"] or uint64(value["control_epoch"]) != new_epoch
                    or uint64(value["armed_at_ns"]) > now or now >= uint64(attempt["D_provider"])):
                raise fail("RECOVERY_UNPROVEN", "arm-exec/2 rearm not currently confirmed")
            self._epoch, self._rearmed = new_epoch, {key: value}
        return _native.validate_model("RearmReceipt", dict(robot_id=self.robot_id, resource=resource,
                                                            control_epoch=new_epoch))

    # ---- health and state -------------------------------------------------------------------------------------

    async def health(self, now_ns: int) -> None:
        """One HealthPulse with the profile's TTL, after ``describe`` re-checks the binding. It never clears a latch
        (ARM_EXEC.md). arm-exec/2 takes only a sequence above the last: the boot-monotonic time (or one more than the
        last pulse's) stays above it across gateway restarts within one boot, with no durable counter."""
        if self.execution is None:
            raise fail("EXECUTION_POLICY_MISSING", "the arm profile has no execution policy (health TTL)")
        async with self._health_lock:          # pulses reach the backend in sequence order (review I3)
            await self._describe()
            sequence = max(now_ns, self._health_seq + 1)
            self._health_seq = sequence        # taken even if the reply is lost: the next pulse stays above it
            pulse = dict(binding=self.binding, simulated=self.simulated, sequence=str(sequence),
                         issued_at_ns=str(now_ns), valid_until_ns=str(now_ns + self.execution["health_ttl_ns"]))
            await self._call("health", checked("HealthPulse", pulse))

    async def read_arm_state(self) -> dict:
        """The robot-exec/2 ArmState: joints, tool pose and gripper of the newest stamped samples."""
        v = checked("StateValue", await self._call("state", {}))
        if v["binding"] != self._binding:
            raise fail("BACKEND_IDENTITY", "arm-exec/2 state of another binding")
        sample = v["joints"]["sample"]
        if sample is None or v["tool_pose"]["position"] is None:
            raise fail("STATE_UNAVAILABLE", "no stamped joint sample yet")
        stamp = _time(sample["sampled_at"])
        valid = stamp["clock_domain"] == self.clock.boot_id and stamp["value_ns"] <= self.clock.monotonic_ns()
        pose = v["tool_pose"]
        robot_frame = self.component.frames_map.get(pose["frame"])
        tool = None
        if robot_frame is not None and pose["orientation"] is not None:
            tool = dict(position=pose["position"], orientation=pose["orientation"], frame=robot_frame)
        gripper = None
        if v["gripper"] is not None and math.isfinite(v["gripper"]["position"]):
            gripper = dict(position=v["gripper"]["position"], state=v["gripper"]["state"])
        return dict(joints=dict(names=v["joints"]["names"], positions=v["joints"]["positions"]), tool_pose=tool,
                    gripper=gripper, source_timestamp=stamp, source_id=sample["source_id"], valid=valid)
