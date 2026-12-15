"""Single-writer durable task journal. No provider I/O occurs inside transactions.

IDs/counters are stored as TEXT to preserve the full unsigned 64-bit range.
All public execution records are validated and encoded by the Rust model.
Resource reservation is independent from task phase; this module never infers
physical stop from a completed task or a successful database transaction.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import hashlib
import json
import sqlite3
import threading
import uuid
from pathlib import Path
from typing import Any, Iterator

from .fences import FenceRequest, FenceContext, RearmAttempt
from ..providers.nav_execution_wire import encode_message, parse_message
from ..ratelimit import MotionRateLimits, refill

from open_robot_sdk import _native
from open_robot_sdk.errors import SdkError


def fail(code: str, detail: str, *, submission: str = "not_submitted") -> SdkError:
    error = SdkError(detail)
    error.code, error.category, error.detail = code, "execution", detail
    error.submission = submission
    return error


def encode(kind: str, value: Any) -> str:
    return _native.encode_model(kind, value).decode("utf-8")


def decode(kind: str, value: str) -> Any:
    return _native.decode_model(kind, value)


def dispatch_kind(value: Any) -> str:
    """The model of a task's dispatch record: robot-exec/1's DispatchRecord (MoveTo, the base) or, for an arm or a
    gripper motion (a v2 Motion, which names its kind), the internal DispatchRecordV2."""
    motion = value.get("motion") if isinstance(value, dict) else None
    return "DispatchRecordV2" if isinstance(motion, dict) and "kind" in motion else "DispatchRecord"


def decode_dispatch(value: str) -> dict:
    return decode(dispatch_kind(json.loads(value)), value)


def encode_dispatch(value: dict) -> str:
    return encode(dispatch_kind(value), value)


def uint(value: int) -> int:
    if type(value) is not int or not 0 <= value < 2**64:
        raise fail("INVALID_ARGUMENT", "expected a uint64 integer")
    return value


# The latch reason a recorded stop leaves. A client's stop latches with 'stop'. The internal stop a session's release
# records (sessions._release) keeps the reason the release's revoke has just latched the domain with (session_release,
# session_expired, stop), so robot_v2_binding's latch_reason says why; 'rearm_pending' steers reconciliation and is
# replaced as before. One SQL parameter: whether the stop is internal.
_STOP_REASON = ("CASE WHEN ? AND latched=1 AND COALESCE(reason,'') NOT IN ('','rearm_pending') THEN reason "
                "ELSE 'stop' END")


@dataclass(frozen=True)
class AcceptDecision:
    created: bool
    handle: dict[str, Any]
    dispatch: dict[str, Any] | None
    archived: bool = False


@dataclass(frozen=True)
class StopDecision:
    created: bool
    snapshot: dict[str, Any]


_SCHEMA = """
CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
CREATE TABLE namespaces (
 id TEXT PRIMARY KEY, principal TEXT NOT NULL, robot_id TEXT NOT NULL,
 boot_id TEXT NOT NULL, service_epoch TEXT NOT NULL, expires_ns TEXT NOT NULL,
 revoked INTEGER NOT NULL DEFAULT 0);
CREATE TABLE tasks (
 task_id TEXT PRIMARY KEY, principal TEXT NOT NULL, robot_id TEXT NOT NULL,
 namespace_id TEXT NOT NULL, sequence TEXT NOT NULL, session_id TEXT,
 backend_goal_id TEXT NOT NULL UNIQUE, dispatch TEXT NOT NULL, snapshot TEXT NOT NULL,
 dispatch_state TEXT NOT NULL CHECK(dispatch_state IN ('never','possible','fenced')),
 created_ns TEXT NOT NULL, terminal_ns TEXT, released INTEGER NOT NULL DEFAULT 0);
CREATE TABLE requests (
 principal TEXT NOT NULL, robot_id TEXT NOT NULL, namespace_id TEXT NOT NULL,
 sequence TEXT NOT NULL, digest BLOB NOT NULL, task_id TEXT,
 handle TEXT NOT NULL, created_ns TEXT NOT NULL,
 PRIMARY KEY(principal,robot_id,namespace_id,sequence),
 FOREIGN KEY(task_id) REFERENCES tasks(task_id) ON DELETE SET NULL);
CREATE TABLE resources (
 robot_id TEXT NOT NULL, resource TEXT NOT NULL, control_epoch TEXT NOT NULL,
 task_id TEXT, latched INTEGER NOT NULL DEFAULT 1, reason TEXT NOT NULL DEFAULT 'unverified',
 stop_revision TEXT NOT NULL DEFAULT '0',
 PRIMARY KEY(robot_id,resource));
CREATE TABLE stops (
 principal TEXT NOT NULL, robot_id TEXT NOT NULL, stop_id TEXT NOT NULL,
 namespace_id TEXT NOT NULL, digest BLOB NOT NULL, snapshot TEXT NOT NULL,
 created_ns TEXT NOT NULL, PRIMARY KEY(principal,robot_id,stop_id));
CREATE TABLE events (
 seq INTEGER PRIMARY KEY AUTOINCREMENT, robot_id TEXT NOT NULL,
 service_epoch TEXT NOT NULL, payload TEXT NOT NULL, created_ns TEXT NOT NULL);
CREATE INDEX task_robot ON tasks(robot_id);
CREATE INDEX events_robot ON events(robot_id,seq);
CREATE TABLE sessions (
 session_id TEXT PRIMARY KEY, principal TEXT NOT NULL, snapshot TEXT NOT NULL,
 last_sequence TEXT NOT NULL);
CREATE TABLE reconciliation (task_id TEXT PRIMARY KEY, payload TEXT, detail TEXT NOT NULL, observed_ns TEXT NOT NULL, service_epoch TEXT NOT NULL);
CREATE TABLE cancels (
 principal TEXT NOT NULL, robot_id TEXT NOT NULL, cancel_id TEXT NOT NULL,
 task_id TEXT NOT NULL, service_epoch TEXT NOT NULL, created_ns TEXT NOT NULL,
 PRIMARY KEY(principal,robot_id,cancel_id));
CREATE TABLE task_fences (task_id TEXT PRIMARY KEY, receipt TEXT NOT NULL, confirmed_ns TEXT NOT NULL, boot_id TEXT NOT NULL);
CREATE TABLE resource_fences (robot_id TEXT NOT NULL, resource TEXT NOT NULL, control_epoch TEXT NOT NULL,
 receipt TEXT NOT NULL, confirmed_ns TEXT NOT NULL, PRIMARY KEY(robot_id,resource,control_epoch));
PRAGMA user_version=3;
"""


_SCHEMA_V4 = """
CREATE TABLE private_fences (
 operation_id TEXT PRIMARY KEY, semantic_key TEXT NOT NULL UNIQUE,
 request TEXT NOT NULL, context TEXT);
CREATE TABLE private_rearms (
 attempt_id TEXT PRIMARY KEY, semantic_key TEXT NOT NULL UNIQUE,
 robot_id TEXT NOT NULL, resource TEXT NOT NULL, payload TEXT NOT NULL,
 status TEXT NOT NULL CHECK(status IN ('pending','completed','aborted')));
CREATE TABLE software_fences (scope TEXT PRIMARY KEY, receipt TEXT NOT NULL, receipt_ns TEXT NOT NULL);
CREATE TABLE private_health (binding TEXT PRIMARY KEY, sequence TEXT NOT NULL);
CREATE TABLE private_superseded (
 old_operation TEXT NOT NULL, current_operation TEXT NOT NULL, fence_seq TEXT NOT NULL,
 summary TEXT NOT NULL, replacement_operation TEXT NOT NULL,
 PRIMARY KEY(old_operation,current_operation,fence_seq));
PRAGMA user_version=4;
"""


# robot-exec/2 (design 2026-12-06 §3.2): one controller slot per robot, and a schema per stored session.
_SCHEMA_V5 = """
CREATE TABLE controllers (robot_id TEXT PRIMARY KEY, owner_session TEXT NOT NULL);
ALTER TABLE sessions ADD COLUMN schema TEXT NOT NULL DEFAULT 'robot-exec/1';
CREATE TABLE stop_parts (
 principal TEXT NOT NULL, robot_id TEXT NOT NULL, stop_id TEXT NOT NULL, resource TEXT NOT NULL,
 scope TEXT NOT NULL, control_epoch TEXT NOT NULL, stop_status TEXT NOT NULL, evidence TEXT,
 PRIMARY KEY(principal,robot_id,stop_id,resource));
PRAGMA user_version=5;
"""
# robot-exec/2 tasks (user decision 2026-12-06): an arm or gripper task's TaskResult and StopEvidenceV2. A base task
# keeps both in its robot-exec/1 snapshot (NavigationResult, v1 StopEvidence).
_SCHEMA_V6 = """
ALTER TABLE tasks ADD COLUMN result_v2 TEXT;
ALTER TABLE tasks ADD COLUMN evidence_v2 TEXT;
PRAGMA user_version=6;
"""
_SESSION_KIND = {"robot-exec/1": "SessionSnapshot", "robot-exec/2": "SessionSnapshotV2"}


_STOP_RANK={"unknown":0,"stopping":1,"confirmed":2}


def weakest(statuses)->str:
    """The weakest stop status: unknown < stopping < confirmed (design 2026-12-06 §3.3)."""
    statuses=list(statuses)
    if not statuses or any(status not in _STOP_RANK for status in statuses):
        raise ValueError("stop statuses are unknown, stopping or confirmed")
    return min(statuses,key=_STOP_RANK.__getitem__)


def _evidence_v2(resource: str, evidence: dict) -> dict:
    """A resource's stop evidence as StopEvidenceV2: the base's v1 evidence is its `base` variant."""
    if resource == "base":
        value = _native.validate_model("StopEvidenceV2", dict(kind="base", **_native.validate_model("StopEvidence", evidence)))
    else:
        value = _native.validate_model("StopEvidenceV2", evidence)
    if value["kind"] != resource:
        raise fail("RECOVERY_UNPROVEN", "stop evidence of another resource kind")
    return value


def _task_v2(snapshot: dict, resource: str, result_v2: dict | None, evidence_v2: dict | None) -> dict:
    """The robot-exec/2 view of a stored task: its resource, a result of that resource's kind, and evidence of
    that resource. A base task's come from its robot-exec/1 snapshot; an arm or gripper task's from its own."""
    value = dict(snapshot, resource=resource)
    if resource == "base":
        result = snapshot.get("result")
        value["result"] = None if result is None else dict(kind="navigation", **result)
        evidence = snapshot["evidence"]
        if evidence is not None and evidence["kind"] == "stopped":
            evidence = dict(kind="stopped", evidence=_evidence_v2("base", evidence["evidence"]))
        value["evidence"] = evidence
    else:
        value["result"] = result_v2
        if evidence_v2 is not None:
            value["evidence"] = dict(kind="stopped", evidence=evidence_v2)
    return _native.validate_model("TaskSnapshotV2", value)


class TaskStore:
    def __init__(self, path: str | Path, *, clock: Any, namespace_ttl_ns: int,
                 history_ttl_ns: int, max_tasks: int):
        self.clock = clock
        self.namespace_ttl_ns = uint(namespace_ttl_ns)
        self.history_ttl_ns = uint(history_ttl_ns)
        if not namespace_ttl_ns or not history_ttl_ns or type(max_tasks) is not int or max_tasks < 1:
            raise fail("INVALID_ARGUMENT", "positive retention and capacity required")
        self.max_tasks = max_tasks
        self.service_epoch = "svc-" + uuid.uuid4().hex
        self._lock = threading.RLock()
        self._failed = False
        self._boot_id = clock.boot_id
        self._last_ns = uint(clock.monotonic_ns())
        self._closed = False
        path = Path(path).resolve()
        self._writer = open(str(path) + ".writer.lock", "a+b")
        try:
            fcntl.flock(self._writer.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            self._writer.close()
            raise fail("STORE_LOCKED", "another execution writer owns this database") from error
        try:
            self._db = sqlite3.connect(path, isolation_level=None, check_same_thread=False, timeout=1)
            self._db.row_factory = sqlite3.Row
            self._db.execute("PRAGMA journal_mode=WAL")
            self._db.execute("PRAGMA synchronous=FULL")
            self._db.execute("PRAGMA foreign_keys=ON")
            version = self._db.execute("PRAGMA user_version").fetchone()[0]
            if version == 0:
                self._db.executescript("BEGIN IMMEDIATE;" + _SCHEMA + "COMMIT;")
            elif version in (1, 2):
                migration = "BEGIN IMMEDIATE;"
                if version == 1:
                    migration += "CREATE TABLE sessions (session_id TEXT PRIMARY KEY, principal TEXT NOT NULL, snapshot TEXT NOT NULL, last_sequence TEXT NOT NULL);"
                migration += 'CREATE TABLE reconciliation (task_id TEXT PRIMARY KEY, payload TEXT, detail TEXT NOT NULL, observed_ns TEXT NOT NULL, service_epoch TEXT NOT NULL);\nCREATE TABLE cancels (\n principal TEXT NOT NULL, robot_id TEXT NOT NULL, cancel_id TEXT NOT NULL,\n task_id TEXT NOT NULL, service_epoch TEXT NOT NULL, created_ns TEXT NOT NULL,\n PRIMARY KEY(principal,robot_id,cancel_id));\nCREATE TABLE task_fences (task_id TEXT PRIMARY KEY, receipt TEXT NOT NULL, confirmed_ns TEXT NOT NULL, boot_id TEXT NOT NULL);\nCREATE TABLE resource_fences (robot_id TEXT NOT NULL, resource TEXT NOT NULL, control_epoch TEXT NOT NULL,\n receipt TEXT NOT NULL, confirmed_ns TEXT NOT NULL, PRIMARY KEY(robot_id,resource,control_epoch));\n'
                migration += "ALTER TABLE resources ADD COLUMN stop_revision TEXT NOT NULL DEFAULT '0'; PRAGMA user_version=3; COMMIT;"
                self._db.executescript(migration)
            elif version not in (3, 4, 5, 6):
                self._db.close()
                raise fail("STORE_VERSION", "unsupported task database version")
            if self._db.execute("PRAGMA user_version").fetchone()[0] == 3:
                self._db.executescript("BEGIN IMMEDIATE;" + _SCHEMA_V4 + "COMMIT;")
            if self._db.execute("PRAGMA user_version").fetchone()[0] == 4:
                self._db.executescript("BEGIN IMMEDIATE;" + _SCHEMA_V5 + "COMMIT;")
            if self._db.execute("PRAGMA user_version").fetchone()[0] == 5:
                self._db.executescript("BEGIN IMMEDIATE;" + _SCHEMA_V6 + "COMMIT;")
            with self._tx(check_clock=False) as db:
                previous = {r["key"]: r["value"] for r in db.execute("SELECT * FROM meta WHERE key IN ('boot_id','last_ns')")}
                if previous.get("boot_id") == self._boot_id:
                    self._last_ns = max(self._last_ns, int(previous.get("last_ns", "0")))
                else:
                    # Monotonic timestamps from another boot cannot refill this boot's buckets.
                    db.execute("DELETE FROM meta WHERE key GLOB 'motion_quota:*'")
                db.execute("UPDATE private_rearms SET status='aborted' WHERE status='pending'")
                # Restart cannot renew prior sessions/namespaces or infer readiness.
                db.execute("UPDATE namespaces SET revoked=1")
                db.execute("UPDATE resources SET latched=1, reason='restart'")
                for old in db.execute("SELECT * FROM sessions").fetchall():
                    kind = _SESSION_KIND[old["schema"]]
                    snapshot = decode(kind, old["snapshot"])
                    snapshot["released"] = True
                    if kind == "SessionSnapshot":
                        snapshot["session"]["claimed"] = False
                    else:
                        snapshot["session"]["claims"] = []
                    db.execute("UPDATE sessions SET snapshot=? WHERE session_id=?", (encode(kind, snapshot), old["session_id"]))
                db.execute("DELETE FROM controllers")
                db.execute("INSERT OR REPLACE INTO meta VALUES ('boot_id',?)", (self._boot_id,))
                db.execute("INSERT OR REPLACE INTO meta VALUES ('last_ns',?)", (str(self._last_ns),))
                db.execute("INSERT OR REPLACE INTO meta VALUES ('service_epoch',?)", (self.service_epoch,))
        except BaseException:
            if hasattr(self, "_db"):
                self._db.close()
            self._writer.close()
            raise

    def __enter__(self) -> TaskStore:
        return self

    def __exit__(self, *args: Any) -> None:
        self.close()

    def close(self) -> None:
        with self._lock:
            if not self._closed:
                self._closed = True
                try:
                    self._db.close()
                finally:
                    # Closing, not LOCK_UN: a fork child's inherited descriptor
                    # must not explicitly release the parent's advisory lock.
                    self._writer.close()

    @property
    def healthy(self) -> bool:
        return not self._failed

    def _clock_guard(self) -> int:
        try:
            now = uint(self.clock.monotonic_ns())
        except Exception as error:
            self._failed = True
            if isinstance(error, SdkError):
                raise
            raise fail("CLOCK_INVALID", "clock unavailable") from error
        if self._failed:
            raise fail("STORE_UNAVAILABLE", "store requires recovery")
        if self.clock.boot_id != self._boot_id or now < self._last_ns:
            # Commit revocation before raising; throwing inside the caller's
            # transaction would otherwise roll back the very fence we need.
            self._db.execute("BEGIN IMMEDIATE")
            try:
                self._db.execute("UPDATE namespaces SET revoked=1")
                self._db.execute("UPDATE resources SET latched=1, reason='clock_invalid'")
                self._db.execute("COMMIT")
            except BaseException:
                self._db.execute("ROLLBACK")
                raise
            finally:
                self._failed = True
            raise fail("CLOCK_INVALID", "clock rollback or boot change; authorization revoked")
        self._last_ns = now
        return now

    @contextmanager
    def _tx(self, *, check_clock: bool = True, quota_attached: bool = False) -> Iterator[sqlite3.Connection]:
        with self._lock:
            try:
                now = self._clock_guard() if check_clock else self._last_ns
                self._db.execute("BEGIN IMMEDIATE")
                self._db.execute("INSERT OR REPLACE INTO meta VALUES ('last_ns',?)", (str(now),))
                yield self._db
                self._db.execute("COMMIT")
            except sqlite3.Error as error:
                if quota_attached and getattr(error, "sqlite_errorcode", None) in (
                    sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED
                ):
                    if self._db.in_transaction:
                        self._db.execute("ROLLBACK")
                    raise fail("STORE_UNAVAILABLE", "admission store busy") from error
                if self._db.in_transaction:
                    self._db.execute("ROLLBACK")
                self._failed = True
                raise fail("STORE_UNAVAILABLE", str(error), submission="unknown") from error
            except BaseException:
                if self._db.in_transaction:
                    self._db.execute("ROLLBACK")
                raise

    def issue_namespace(self, principal: str, robot_id: str) -> str:
        if not principal:
            raise fail("UNAUTHORIZED", "authenticated principal required")
        # Validate robot ID with a shared model, without inventing Python syntax.
        _native.validate_model("StopHandle", dict(robot_id=robot_id, resource="base", stop_request_id="validation", control_epoch=0))
        with self._tx() as db:
            if db.execute("SELECT COUNT(*) FROM namespaces").fetchone()[0] >= self.max_tasks * 4:
                raise fail("STORE_CAPACITY", "namespace capacity reached")
            ns = "ns-" + uuid.uuid4().hex
            expires = uint(self._last_ns + self.namespace_ttl_ns)
            db.execute("INSERT INTO namespaces VALUES (?,?,?,?,?,?,0)",
                       (ns, principal, robot_id, self._boot_id, self.service_epoch, str(expires)))
            return ns

    def _namespace(self, db: sqlite3.Connection, principal: str, robot_id: str, ns: str) -> None:
        row = db.execute("SELECT * FROM namespaces WHERE id=? AND principal=? AND robot_id=?", (ns,principal,robot_id)).fetchone()
        if row is None or row["revoked"] or row["boot_id"] != self._boot_id or int(row["expires_ns"]) <= self._last_ns:
            raise fail("NAMESPACE_EXPIRED", "namespace unavailable for first execution")

    def _key(self, principal: str, robot_id: str, request_id: dict) -> tuple:
        request_id = _native.validate_model("RequestId", request_id)
        return principal, robot_id, request_id["namespace_id"], str(request_id["sequence"])

    @contextmanager
    def _admission_tx(self, limits: MotionRateLimits | None) -> Iterator[sqlite3.Connection]:
        if limits is None or limits.shared_directory is None:
            with self._tx() as db:
                yield db
            return
        # Attach only during acceptance. Contention must not block heartbeats, stop or release.
        with self._lock:
            db = self._db
            attached = False
            try:
                try:
                    db.execute("PRAGMA busy_timeout=0")
                    db.execute("ATTACH DATABASE ? AS quota", (str(limits.ledger_path()),))
                    attached = True
                    db.execute("CREATE TABLE IF NOT EXISTS quota.buckets_v1 "
                               "(key TEXT PRIMARY KEY, balance REAL, stamp INTEGER, boot TEXT)")
                except (sqlite3.Error, OSError, ValueError) as exc:
                    raise fail("STORE_UNAVAILABLE", "motion quota storage unavailable") from exc
                with self._tx(quota_attached=True) as db:
                    yield db
            finally:
                db.execute("PRAGMA busy_timeout=1000")
                if attached:
                    db.execute("DETACH DATABASE quota")

    def _charge_motion(self, db: sqlite3.Connection, principal: str, robot_id: str, limits: MotionRateLimits) -> None:
        """Debit both buckets in the acceptance transaction, including across same-boot restarts."""
        for scope, owner, rate, burst in (
            ("principal", principal, limits.max_rps_per_principal, limits.principal_burst),
            ("robot", robot_id, limits.max_rps_per_robot, limits.robot_burst),
        ):
            if limits.shared_directory is not None:
                key = hashlib.sha256(json.dumps([scope, owner], separators=(",", ":")).encode()).hexdigest()
                row = db.execute("SELECT balance, stamp, boot FROM quota.buckets_v1 WHERE key=?", (key,)).fetchone()
                tokens = burst
                if row and row["boot"] == self._boot_id:
                    elapsed = max(0, self._last_ns - row["stamp"]) / 1e9
                    tokens = refill(row["balance"], elapsed, rate, burst)
                if tokens < 1:
                    raise fail("RATE_LIMITED", f"motion rate exceeded for {scope}")
                db.execute("INSERT OR REPLACE INTO quota.buckets_v1 VALUES (?,?,?,?)",
                           (key, tokens - 1, self._last_ns, self._boot_id))
                continue
            key = f"motion_quota:{scope}:{owner}"
            row = db.execute("SELECT value FROM meta WHERE key=?", (key,)).fetchone()
            tokens = burst
            if row is not None:
                remaining, last_ns = json.loads(row["value"])
                tokens = refill(remaining, (self._last_ns - last_ns) / 1_000_000_000, rate, burst)
            if tokens < 1:
                raise fail("RATE_LIMITED", f"motion rate exceeded for {scope}")
            db.execute("INSERT OR REPLACE INTO meta VALUES (?,?)", (key, json.dumps([tokens - 1, self._last_ns])))

    def accept(self, principal: str, robot_id: str, request_id: dict, semantic_bytes: bytes,
               dispatch_record: dict, *, session_id: str | None = None,
               motion_rate_limits: MotionRateLimits | None = None) -> AcceptDecision:
        key = self._key(principal,robot_id,request_id)
        v2 = dispatch_kind(dispatch_record) == "DispatchRecordV2"
        intent = _native.validate_model("DispatchIntentV2" if v2 else "DispatchIntent", dispatch_record)
        if not v2 and intent["resource"] != "base":
            raise fail("INVALID_ARGUMENT", "move_to acts on the base; arm and gripper tasks carry their own motion")
        if type(semantic_bytes) is not bytes or not semantic_bytes:
            raise fail("INVALID_ARGUMENT", "nonempty canonical submission bytes required")
        digest = hashlib.sha256(semantic_bytes).digest()
        with self._admission_tx(motion_rate_limits) as db:
            old = db.execute("SELECT * FROM requests WHERE principal=? AND robot_id=? AND namespace_id=? AND sequence=?", key).fetchone()
            if old is not None:
                if old["digest"] != digest:
                    raise fail("REQUEST_CONFLICT", "RequestId already records different semantics")
                dispatch = db.execute("SELECT dispatch FROM tasks WHERE task_id=?",(old["task_id"],)).fetchone()
                return AcceptDecision(False, json.loads(old["handle"]), decode_dispatch(dispatch[0]) if dispatch else None, dispatch is None)
            self._namespace(db,principal,robot_id,key[2])
            if intent["boot_id"] != self._boot_id:
                raise fail("CLOCK_INVALID", "dispatch belongs to a different boot")
            if motion_rate_limits is not None:
                self._charge_motion(db, principal, robot_id, motion_rate_limits)
            if db.execute("SELECT COUNT(*) FROM requests").fetchone()[0] >= self.max_tasks:
                raise fail("STORE_CAPACITY", "request history capacity reached")
            resource = db.execute("SELECT * FROM resources WHERE robot_id=? AND resource=?",(robot_id,intent["resource"])).fetchone()
            if resource and resource["task_id"]:
                raise fail("RESOURCE_BUSY", "resource is reserved until reconciled")
            task_id, goal_id = "task-"+uuid.uuid4().hex, "goal-"+uuid.uuid4().hex
            handle = dict(robot_id=robot_id,task_id=task_id,service_epoch=self.service_epoch)
            dispatch = _native.validate_model("DispatchRecordV2" if v2 else "DispatchRecord",
                                              dict(intent,task=handle,request_id=request_id,backend_goal_id=goal_id))
            snapshot = dict(handle=handle,phase="accepted",stop_status="unknown",control_epoch=intent["control_epoch"],
                            backend_goal_id=goal_id,cursor=dict(service_epoch=self.service_epoch,event_seq=0),evidence=None,error=None)
            snapshot = self._task_event(db,snapshot)
            db.execute("INSERT INTO tasks(task_id,principal,robot_id,namespace_id,sequence,session_id,backend_goal_id,dispatch,snapshot,"
                       "dispatch_state,created_ns,terminal_ns,released) VALUES (?,?,?,?,?,?,?,?,?,'never',?,NULL,0)",
                       (task_id,principal,robot_id,key[2],key[3],session_id,goal_id,encode_dispatch(dispatch),encode("TaskSnapshot",snapshot),str(self._last_ns)))
            db.execute("INSERT INTO requests VALUES (?,?,?,?,?,?,?,?)",(*key,digest,task_id,json.dumps(handle),str(self._last_ns)))
            if resource:
                db.execute("UPDATE resources SET task_id=? WHERE robot_id=? AND resource=?",(task_id,robot_id,intent["resource"]))
            else:
                db.execute("INSERT INTO resources VALUES (?,?,?,?,1,'unverified','0')",(robot_id,intent["resource"],str(intent["control_epoch"]),task_id))
            return AcceptDecision(True,handle,dispatch)

    def lookup_submission(self, principal: str, robot_id: str, request_id: dict) -> dict:
        key = self._key(principal,robot_id,request_id)
        with self._lock:
            row = self._db.execute("SELECT handle FROM requests WHERE principal=? AND robot_id=? AND namespace_id=? AND sequence=?",key).fetchone()
            return {"kind":"accepted","value":json.loads(row[0])} if row else {"kind":"unknown","value":request_id}

    def get_task(self, principal: str, robot_id: str, task_id: str) -> dict:
        with self._lock:
            row = self._db.execute("SELECT snapshot FROM tasks WHERE principal=? AND robot_id=? AND task_id=?",(principal,robot_id,task_id)).fetchone()
            if row is None:
                raise fail("TASK_UNAVAILABLE", "task not visible or full result archived")
            return decode("TaskSnapshot",row[0])

    def get_task_v2(self, principal: str, robot_id: str, task_id: str) -> dict:
        """The robot-exec/2 view (`TaskSnapshotV2`) of a task this principal can see."""
        with self._lock:
            row = self._db.execute("SELECT snapshot,dispatch,result_v2,evidence_v2 FROM tasks WHERE principal=? AND robot_id=? AND task_id=?",
                                   (principal,robot_id,task_id)).fetchone()
            if row is None:
                raise fail("TASK_UNAVAILABLE", "task not visible or full result archived")
            return self._view_v2(row)

    @staticmethod
    def _view_v2(row: sqlite3.Row) -> dict:
        return _task_v2(decode("TaskSnapshot",row["snapshot"]),decode_dispatch(row["dispatch"])["resource"],
                        decode("TaskResult",row["result_v2"]) if row["result_v2"] else None,
                        decode("StopEvidenceV2",row["evidence_v2"]) if row["evidence_v2"] else None)

    def get_dispatch(self, task_id: str) -> dict:
        """Internal provider/coordinator lookup, never exposed directly over RPC."""
        with self._lock:
            row = self._db.execute("SELECT dispatch FROM tasks WHERE task_id=?",(task_id,)).fetchone()
            if row is None:
                raise fail("TASK_UNAVAILABLE", "dispatch not found")
            return decode_dispatch(row[0])

    def dispatch_state(self, task_id: str) -> str:
        with self._lock:
            row = self._db.execute("SELECT dispatch_state FROM tasks WHERE task_id=?",(task_id,)).fetchone()
            if row is None:
                raise fail("TASK_UNAVAILABLE", "task not found")
            return row[0]

    def mark_dispatch_possible(self, task_id: str) -> bool:
        with self._tx() as db:
            # Only the first never->possible transition authorizes a send.
            return db.execute("UPDATE tasks SET dispatch_state='possible' WHERE task_id=? AND dispatch_state='never'",(task_id,)).rowcount == 1

    def fence_dispatch(self, task_id: str) -> bool:
        with self._tx() as db:
            return db.execute("UPDATE tasks SET dispatch_state='fenced' WHERE task_id=? AND dispatch_state='never'",(task_id,)).rowcount == 1

    def _task_event(self, db: sqlite3.Connection, snapshot: dict) -> dict:
        row = db.execute("INSERT INTO events(robot_id,service_epoch,payload,created_ns) VALUES (?,?,'',?)",
                         (snapshot["handle"]["robot_id"],self.service_epoch,str(self._last_ns)))
        snapshot["cursor"] = dict(service_epoch=self.service_epoch,event_seq=row.lastrowid)
        payload = encode("WireEvent",{"kind":"task","value":snapshot})
        db.execute("UPDATE events SET payload=? WHERE seq=?",(payload,row.lastrowid))
        return snapshot

    def update_task(self, task_id: str, **changes: Any) -> dict:
        """Change a task's state. An arm or gripper task's result (`result_v2`, a TaskResult) and stop evidence
        (`evidence_v2`, a StopEvidenceV2) are its own; the base's are its robot-exec/1 `result` and `evidence`. The
        robot-exec/2 view must stay valid, or nothing changes."""
        if set(changes) - {"phase","stop_status","evidence","error","result","result_v2","evidence_v2"}:
            raise fail("INVALID_ARGUMENT", "immutable task identity cannot change")
        own = {k: changes.pop(k) for k in ("result_v2","evidence_v2") if k in changes}
        with self._tx() as db:
            row = db.execute("SELECT snapshot,dispatch,result_v2,evidence_v2 FROM tasks WHERE task_id=?",(task_id,)).fetchone()
            if not row:
                raise fail("TASK_UNAVAILABLE", "task not found")
            snapshot = decode("TaskSnapshot",row["snapshot"])
            resource = decode_dispatch(row["dispatch"])["resource"]
            if own and resource == "base":
                raise fail("INVALID_ARGUMENT", "the base's result and evidence are its robot-exec/1 ones")
            if changes.get("result") is not None and resource != "base":
                raise fail("INVALID_ARGUMENT", "an arm or gripper task's result is its own TaskResult (result_v2)")
            result_v2 = own["result_v2"] if "result_v2" in own else (decode("TaskResult",row["result_v2"]) if row["result_v2"] else None)
            evidence_v2 = own["evidence_v2"] if "evidence_v2" in own else (decode("StopEvidenceV2",row["evidence_v2"]) if row["evidence_v2"] else None)
            snapshot.update(changes)
            snapshot = self._task_event(db,snapshot)
            _task_v2(snapshot,resource,result_v2,evidence_v2)
            terminal = snapshot["phase"] in {"succeeded","failed","cancelled","timed_out"}
            db.execute("UPDATE tasks SET snapshot=?,result_v2=?,evidence_v2=?,terminal_ns=COALESCE(terminal_ns,?) WHERE task_id=?",
                       (encode("TaskSnapshot",snapshot),encode("TaskResult",result_v2) if result_v2 is not None else None,
                        encode("StopEvidenceV2",evidence_v2) if evidence_v2 is not None else None,
                        str(self._last_ns) if terminal else None,task_id))
            return snapshot

    def record_stop(self, principal: str, robot_id: str, stop_request_id: str, resource: str, control_epoch: int, *, _internal: bool = False) -> StopDecision:
        handle = _native.validate_model("StopHandle",dict(robot_id=robot_id,resource=resource,stop_request_id=stop_request_id,control_epoch=control_epoch))
        ns, separator, suffix = stop_request_id.rpartition(":")
        if not separator or not suffix:
            raise fail("INVALID_ARGUMENT", "StopRequestId must be namespace_id:opaque_id")
        digest = hashlib.sha256(resource.encode()).digest()
        with self._tx() as db:
            old = db.execute("SELECT * FROM stops WHERE principal=? AND robot_id=? AND stop_id=?",(principal,robot_id,stop_request_id)).fetchone()
            if old:
                if old["digest"] != digest:
                    raise fail("REQUEST_CONFLICT", "StopRequestId has a different resource")
                return StopDecision(False,decode("StopSnapshot",old["snapshot"]))
            if not _internal:
                self._namespace(db,principal,robot_id,ns)
            if db.execute("SELECT COUNT(*) FROM stops").fetchone()[0] >= self.max_tasks * 4:
                raise fail("STORE_CAPACITY", "stop journal capacity reached; local revoke still required")
            snapshot = dict(handle=handle,stop_status="stopping",evidence=None)
            db.execute("INSERT INTO stops VALUES (?,?,?,?,?,?,?)",(principal,robot_id,stop_request_id,ns,digest,encode("StopSnapshot",snapshot),str(self._last_ns)))
            row=db.execute("SELECT stop_revision FROM resources WHERE robot_id=? AND resource=?",(robot_id,resource)).fetchone()
            if row:
                revision=uint(int(row["stop_revision"])+1)
                db.execute("UPDATE resources SET latched=1,reason="+_STOP_REASON+",stop_revision=? WHERE robot_id=? AND resource=?",(int(_internal),str(revision),robot_id,resource))
            return StopDecision(True,snapshot)

    def record_scoped_stop(self, principal: str, robot_id: str, stop_request_id: str, *, digest_key: str, resource: str,
                           resources: dict, scope: dict, _internal: bool = False) -> StopDecision:
        """One stop covering several resources (design 2026-12-06 §3.3). One transaction records it, a part per
        resource, and latches every resource with its stop_revision advanced. ``resource`` names the handle's
        resource; ``digest_key`` is what a retry of the same id must repeat."""
        handle = _native.validate_model("StopHandle",dict(robot_id=robot_id,resource=resource,stop_request_id=stop_request_id,control_epoch=resources[resource]))
        scope = _native.validate_model("StopScope", scope)
        ns, separator, suffix = stop_request_id.rpartition(":")
        if not separator or not suffix:
            raise fail("INVALID_ARGUMENT", "StopRequestId must be namespace_id:opaque_id")
        digest = hashlib.sha256(digest_key.encode()).digest()
        with self._tx() as db:
            old = db.execute("SELECT * FROM stops WHERE principal=? AND robot_id=? AND stop_id=?",(principal,robot_id,stop_request_id)).fetchone()
            if old:
                if old["digest"] != digest:
                    raise fail("REQUEST_CONFLICT", "StopRequestId has a different scope")
                return StopDecision(False,decode("StopSnapshot",old["snapshot"]))
            if not _internal:
                self._namespace(db,principal,robot_id,ns)
            if db.execute("SELECT COUNT(*) FROM stops").fetchone()[0] >= self.max_tasks * 4:
                raise fail("STORE_CAPACITY", "stop journal capacity reached; local revoke still required")
            snapshot = dict(handle=handle,stop_status="stopping",evidence=None)
            db.execute("INSERT INTO stops VALUES (?,?,?,?,?,?,?)",(principal,robot_id,stop_request_id,ns,digest,encode("StopSnapshot",snapshot),str(self._last_ns)))
            for name, control_epoch in resources.items():
                row=db.execute("SELECT stop_revision FROM resources WHERE robot_id=? AND resource=?",(robot_id,name)).fetchone()
                if row is None:
                    raise fail("RESOURCE_UNAVAILABLE", "resource not found")
                db.execute("INSERT INTO stop_parts VALUES (?,?,?,?,?,?,?,NULL)",(principal,robot_id,stop_request_id,name,json.dumps(scope,sort_keys=True),str(uint(control_epoch)),"stopping"))
                revision=uint(int(row["stop_revision"])+1)
                db.execute("UPDATE resources SET latched=1,reason="+_STOP_REASON+",stop_revision=? WHERE robot_id=? AND resource=?",(int(_internal),str(revision),robot_id,name))
            return StopDecision(True,snapshot)

    def stop_parts(self, principal: str, robot_id: str, stop_request_id: str) -> list[dict]:
        """The per-resource parts of a stop, in resource order (empty for a one-resource robot-exec/1 stop)."""
        order = {"base": 0, "arm": 1, "gripper": 2}
        with self._lock:
            rows = self._db.execute("SELECT * FROM stop_parts WHERE principal=? AND robot_id=? AND stop_id=?",(principal,robot_id,stop_request_id)).fetchall()
        parts = [dict(resource=row["resource"],scope=json.loads(row["scope"]),control_epoch=int(row["control_epoch"]),stop_status=row["stop_status"],
                      evidence=decode("StopEvidenceV2",row["evidence"]) if row["evidence"] else None) for row in rows]
        return sorted(parts, key=lambda part: order.get(part["resource"], len(order)))

    def mark_stop_unknown(self, robot_id: str, resource: str, control_epoch: int) -> None:
        """A revoke went unconfirmed: the resource's stopping parts at that epoch become unknown (the latch stays)."""
        with self._tx() as db:
            db.execute("UPDATE stop_parts SET stop_status='unknown' WHERE robot_id=? AND resource=? AND control_epoch=? AND stop_status='stopping'",
                       (robot_id,resource,str(uint(control_epoch))))
            self._sync_stop_views(db,robot_id,resource,control_epoch)

    @staticmethod
    def _sync_stop_views(db, robot_id: str, resource: str, control_epoch: int) -> None:
        """Keep the row of every stop with a part for that resource and epoch equal to its robot-exec/1 view: the
        weakest part's status, with the handle's own base evidence once everything is confirmed (spec §2.1). Its
        confirmed row is what compaction collects."""
        stops=db.execute("SELECT DISTINCT principal,stop_id FROM stop_parts WHERE robot_id=? AND resource=? AND control_epoch=?",
                         (robot_id,resource,str(uint(control_epoch)))).fetchall()
        for stop in stops:
            row=db.execute("SELECT rowid,snapshot FROM stops WHERE principal=? AND robot_id=? AND stop_id=?",(stop["principal"],robot_id,stop["stop_id"])).fetchone()
            if row is None:continue
            parts=db.execute("SELECT resource,stop_status,evidence FROM stop_parts WHERE principal=? AND robot_id=? AND stop_id=?",
                             (stop["principal"],robot_id,stop["stop_id"])).fetchall()
            snapshot=decode("StopSnapshot",row["snapshot"])
            status=weakest(part["stop_status"] for part in parts)
            own=next((part for part in parts if part["resource"]==snapshot["handle"]["resource"]),None)
            evidence=None
            if status=="confirmed" and own is not None and own["evidence"]:
                v2=decode("StopEvidenceV2",own["evidence"])
                if v2["kind"]=="base":evidence={k:v for k,v in v2.items() if k!="kind"}
            snapshot.update(stop_status=status,evidence=evidence)
            db.execute("UPDATE stops SET snapshot=? WHERE rowid=?",(encode("StopSnapshot",snapshot),row["rowid"]))

    def get_stop(self, principal: str, robot_id: str, stop_request_id: str) -> dict:
        with self._lock:
            row = self._db.execute("SELECT snapshot FROM stops WHERE principal=? AND robot_id=? AND stop_id=?",(principal,robot_id,stop_request_id)).fetchone()
            if row is None:
                raise fail("STOP_UNAVAILABLE", "stop record not visible")
            return decode("StopSnapshot",row[0])

    def append_event(self, robot_id: str, event: dict) -> dict:
        payload = encode("WireEvent",event)
        with self._tx() as db:
            row = db.execute("INSERT INTO events(robot_id,service_epoch,payload,created_ns) VALUES (?,?,?,?)",(robot_id,self.service_epoch,payload,str(self._last_ns)))
            return dict(service_epoch=self.service_epoch,event_seq=row.lastrowid)

    def compact(self, now: int) -> None:
        uint(now)
        with self._tx() as db:
            if now > self._last_ns:
                raise fail("CLOCK_INVALID", "compaction cannot use a future clock reading")
            # Real monotonic time advances between the caller and this
            # transaction. Use the guarded transaction time, not equality with
            # the earlier sample (which worked only with a frozen test clock).
            now = self._last_ns
            rows = db.execute("SELECT task_id,terminal_ns FROM tasks WHERE terminal_ns IS NOT NULL AND released=1").fetchall()
            for row in rows:
                if now - int(row["terminal_ns"]) >= self.history_ttl_ns:
                    # ON DELETE SET NULL retains the request/semantic tombstone.
                    db.execute("DELETE FROM tasks WHERE task_id=?",(row["task_id"],))
            for ns in db.execute("SELECT * FROM namespaces").fetchall():
                expired = ns["revoked"] or int(ns["expires_ns"]) <= now
                if not expired:
                    continue
                db.execute("UPDATE namespaces SET revoked=1 WHERE id=?",(ns["id"],))
                for r in db.execute("SELECT rowid,* FROM requests WHERE namespace_id=? AND task_id IS NULL",(ns["id"],)).fetchall():
                    if now - int(r["created_ns"]) >= self.history_ttl_ns:
                        db.execute("DELETE FROM requests WHERE rowid=?",(r["rowid"],))
                # Unconfirmed stop records are never collected.
                for stop in db.execute("SELECT rowid,* FROM stops WHERE namespace_id=?",(ns["id"],)).fetchall():
                    if decode("StopSnapshot",stop["snapshot"])["stop_status"] == "confirmed" and now-int(stop["created_ns"]) >= self.history_ttl_ns:
                        db.execute("DELETE FROM stops WHERE rowid=?",(stop["rowid"],))
                retained = db.execute("SELECT 1 FROM requests WHERE namespace_id=? UNION ALL SELECT 1 FROM stops WHERE namespace_id=? LIMIT 1",(ns["id"],ns["id"])).fetchone()
                if retained is None:
                    db.execute("DELETE FROM namespaces WHERE id=?",(ns["id"],))
            # A stop's parts go with its row (collected only once every part is confirmed).
            db.execute("DELETE FROM stop_parts WHERE NOT EXISTS (SELECT 1 FROM stops WHERE stops.principal=stop_parts.principal"
                       " AND stops.robot_id=stop_parts.robot_id AND stops.stop_id=stop_parts.stop_id)")
            # Dependent audit records share their task's full-history window.
            # Request tombstones above still fence replay in live namespaces.
            for table in ("cancels", "task_fences", "reconciliation"):
                db.execute("DELETE FROM " + table + " WHERE task_id NOT IN (SELECT task_id FROM tasks)")
            for fence in db.execute("SELECT rowid,* FROM resource_fences").fetchall():
                current=db.execute("SELECT control_epoch FROM resources WHERE robot_id=? AND resource=?",(fence["robot_id"],fence["resource"])).fetchone()
                if current and current[0]!=fence["control_epoch"] and now-int(fence["confirmed_ns"])>=self.history_ttl_ns:
                    db.execute("DELETE FROM resource_fences WHERE rowid=?",(fence["rowid"],))
            for session in db.execute("SELECT session_id,snapshot,schema FROM sessions").fetchall():
                snapshot=decode(_SESSION_KIND[session["schema"]],session["snapshot"])
                pending=db.execute("SELECT 1 FROM tasks WHERE session_id=? AND released=0 LIMIT 1",(session["session_id"],)).fetchone()
                if snapshot["released"] and not pending and now-snapshot["session"]["expires_at_ns"]>=self.history_ttl_ns:
                    db.execute("DELETE FROM sessions WHERE session_id=?",(session["session_id"],))
            # Event gaps are explicit at the streaming layer; task snapshots remain.
            for row in db.execute("SELECT seq,created_ns FROM events").fetchall():
                if now-int(row["created_ns"]) >= self.history_ttl_ns:
                    db.execute("DELETE FROM events WHERE seq=?",(row["seq"],))

    def ensure_resource(self, robot_id: str, resource: str) -> dict:
        with self._tx() as db:
            db.execute("INSERT OR IGNORE INTO resources VALUES (?,?, '1',NULL,1,'startup','0')",(robot_id,resource))
            return dict(db.execute("SELECT * FROM resources WHERE robot_id=? AND resource=?",(robot_id,resource)).fetchone())

    def latch_resource(self, robot_id: str, resource: str, reason: str) -> None:
        self.latch_resources(robot_id,(resource,),reason)

    def latch_resources(self, robot_id: str, resources, reason: str) -> None:
        """Latch a stop domain in one transaction; each newly latched resource advances its stop_revision."""
        with self._tx() as db:
            for resource in resources:
                row=db.execute("SELECT latched,stop_revision FROM resources WHERE robot_id=? AND resource=?",(robot_id,resource)).fetchone()
                if row:
                    revision=uint(int(row["stop_revision"])+(0 if row["latched"] else 1))
                    db.execute("UPDATE resources SET latched=1,reason=?,stop_revision=? WHERE robot_id=? AND resource=?",(reason,str(revision),robot_id,resource))

    def rearm_resource(self, robot_id: str, resource: str, expected_epoch: int, *, expected_revision: int | None = None, pending: bool = False) -> int:
        return self.rearm_resources(robot_id,(resource,),expected_epoch,
                                    expected_revisions=None if expected_revision is None else {resource:expected_revision},pending=pending)

    def rearm_resources(self, robot_id: str, resources, expected_epoch: int, *, expected_revisions: dict | None = None, pending: bool = False) -> int:
        """Advance a stop domain to the next epoch in one transaction (its resources share one epoch)."""
        with self._tx() as db:
            for resource in resources:
                next_epoch=self._rearm_row(db,robot_id,resource,expected_epoch,
                                           None if expected_revisions is None else expected_revisions[resource],pending)
            return next_epoch

    def _rearm_row(self, db, robot_id: str, resource: str, expected_epoch: int, expected_revision: int | None, pending: bool) -> int:
        row=db.execute("SELECT * FROM resources WHERE robot_id=? AND resource=?",(robot_id,resource)).fetchone()
        if row is None or int(row["control_epoch"])!=expected_epoch:
            raise fail("STALE_EPOCH","resource epoch changed")
        if expected_revision is not None and int(row["stop_revision"])!=expected_revision:
            raise fail("STALE_RESET","a newer stop superseded this reset")
        if row["task_id"]:
            task=db.execute("SELECT snapshot FROM tasks WHERE task_id=?",(row["task_id"],)).fetchone()
            snapshot=decode("TaskSnapshot",task["snapshot"])
            if snapshot["phase"] not in {"succeeded","failed","cancelled","timed_out"} or snapshot["stop_status"] not in {"confirmed","not_executed"}:
                raise fail("RESOURCE_BUSY","coordinator must reconcile task before rearm")
            db.execute("UPDATE tasks SET released=1 WHERE task_id=?",(row["task_id"],))
        next_epoch=uint(expected_epoch+1)
        db.execute("UPDATE resources SET control_epoch=?,task_id=NULL,latched=?,reason=? WHERE robot_id=? AND resource=?",(str(next_epoch),int(pending),"rearm_pending" if pending else "",robot_id,resource))
        return next_epoch

    def finish_rearm(self, robot_id: str, resource: str, epoch: int, revision: int) -> None:
        self.finish_rearm_resources(robot_id,(resource,),epoch,{resource:revision})

    def finish_rearm_resources(self, robot_id: str, resources, epoch: int, revisions: dict) -> None:
        """Re-enable a stop domain in one transaction, only if no newer stop or reset intervened."""
        with self._tx() as db:
            for resource in resources:
                updated=db.execute("UPDATE resources SET latched=0,reason='' WHERE robot_id=? AND resource=? AND control_epoch=? AND stop_revision=? AND latched=1 AND reason='rearm_pending'",
                                   (robot_id,resource,str(epoch),str(revisions[resource])))
                if updated.rowcount!=1:
                    raise fail("STALE_RESET","reset was superseded or interrupted")

    def save_session(self, principal: str, snapshot: dict, sequence: int, *, schema: str = "robot-exec/1",
                     controller: str | None = None) -> None:
        """Save a session. ``controller`` changes the robot's controller slot in the same transaction: "claim" takes
        it for this session (CONTROLLER_BUSY if another session holds it), "release" frees it if this session holds
        it."""
        payload=encode(_SESSION_KIND[schema],snapshot)
        uint(sequence)
        session_id=snapshot["session"]["session_id"]
        with self._tx() as db:
            old=db.execute("SELECT principal FROM sessions WHERE session_id=?",(session_id,)).fetchone()
            if old and old["principal"]!=principal:
                raise fail("PERMISSION_DENIED","session owner cannot change")
            if controller is not None:
                robot_id=snapshot["session"]["robot_id"]
                holder=db.execute("SELECT owner_session FROM controllers WHERE robot_id=?",(robot_id,)).fetchone()
                if controller=="claim":
                    if holder and holder[0]!=session_id:
                        raise fail("CONTROLLER_BUSY","another session holds the robot's controller slot")
                    db.execute("INSERT OR IGNORE INTO controllers VALUES (?,?)",(robot_id,session_id))
                elif controller=="release":
                    db.execute("DELETE FROM controllers WHERE robot_id=? AND owner_session=?",(robot_id,session_id))
                else:
                    raise ValueError("controller is claim or release")
            db.execute("INSERT OR REPLACE INTO sessions VALUES (?,?,?,?,?)",(session_id,principal,payload,str(sequence),schema))

    def saved_sessions(self) -> list[dict]:
        with self._lock:
            return [dict(principal=row["principal"],snapshot=decode(_SESSION_KIND[row["schema"]],row["snapshot"]),
                         sequence=int(row["last_sequence"]),schema=row["schema"])
                    for row in self._db.execute("SELECT * FROM sessions")]

    def controller(self, robot_id: str) -> str | None:
        """The session holding the robot's controller slot, if any."""
        with self._lock:
            row=self._db.execute("SELECT owner_session FROM controllers WHERE robot_id=?",(robot_id,)).fetchone()
            return row[0] if row else None

    def check_clock(self) -> int:
        with self._tx():
            return self._last_ns

    def resource_status(self, robot_id: str, resource: str) -> dict:
        with self._lock:
            row=self._db.execute("SELECT * FROM resources WHERE robot_id=? AND resource=?",(robot_id,resource)).fetchone()
            if row is None:raise fail("RESOURCE_UNAVAILABLE","resource not found")
            return dict(row)

    def find_request(self, principal: str, robot_id: str, request_id: dict, semantic_bytes: bytes) -> AcceptDecision | None:
        key=self._key(principal,robot_id,request_id)
        with self._lock:
            row=self._db.execute("SELECT * FROM requests WHERE principal=? AND robot_id=? AND namespace_id=? AND sequence=?",key).fetchone()
            if row is None:return None
            if row["digest"]!=hashlib.sha256(semantic_bytes).digest():raise fail("REQUEST_CONFLICT","RequestId records different semantics")
            task=self._db.execute("SELECT dispatch FROM tasks WHERE task_id=?",(row["task_id"],)).fetchone()
            return AcceptDecision(False,json.loads(row["handle"]),decode_dispatch(task[0]) if task else None,task is None)

    def task_records(self, *, include_released: bool = False) -> list[dict]:
        with self._lock:
            query="SELECT * FROM tasks"+("" if include_released else " WHERE released=0")
            return [dict(principal=r["principal"],session_id=r["session_id"],dispatch=decode_dispatch(r["dispatch"]),
                         snapshot=decode("TaskSnapshot",r["snapshot"]),dispatch_state=r["dispatch_state"],released=bool(r["released"]))
                    for r in self._db.execute(query)]

    def internal_task(self, task_id: str) -> dict:
        with self._lock:
            r=self._db.execute("SELECT * FROM tasks WHERE task_id=?",(task_id,)).fetchone()
            if r is None:raise fail("TASK_UNAVAILABLE","task missing")
            return dict(principal=r["principal"],session_id=r["session_id"],dispatch=decode_dispatch(r["dispatch"]),
                        snapshot=decode("TaskSnapshot",r["snapshot"]),dispatch_state=r["dispatch_state"],released=bool(r["released"]))

    def record_cancel(self, principal: str, handle: dict, cancel_id: str) -> dict:
        handle=_native.validate_model("TaskHandle",handle)
        cancel_id=_native.validate_model("CancelRequestId",cancel_id)
        with self._tx() as db:
            old=db.execute("SELECT * FROM cancels WHERE principal=? AND robot_id=? AND cancel_id=?",(principal,handle["robot_id"],cancel_id)).fetchone()
            if old and (old["task_id"]!=handle["task_id"] or old["service_epoch"]!=handle["service_epoch"]):
                raise fail("REQUEST_CONFLICT","CancelRequestId records a different task")
            task=db.execute("SELECT snapshot FROM tasks WHERE principal=? AND robot_id=? AND task_id=?",(principal,handle["robot_id"],handle["task_id"])).fetchone()
            if task is None:raise fail("TASK_UNAVAILABLE","task not visible")
            snapshot=decode("TaskSnapshot",task["snapshot"])
            if snapshot["handle"]!=handle:raise fail("STALE_EPOCH","task service identity mismatch")
            if not old:
                if db.execute("SELECT COUNT(*) FROM cancels").fetchone()[0]>=self.max_tasks*4:
                    raise fail("STORE_CAPACITY","cancel journal full; resource stop remains available")
                db.execute("INSERT INTO cancels VALUES (?,?,?,?,?,?)",(principal,handle["robot_id"],cancel_id,handle["task_id"],handle["service_epoch"],str(self._last_ns)))
            if snapshot["phase"] not in {"succeeded","failed","cancelled","timed_out","cancelling"}:
                snapshot["phase"]="cancelling"
                snapshot["stop_status"]="stopping"
                snapshot=self._task_event(db,snapshot)
                db.execute("UPDATE tasks SET snapshot=? WHERE task_id=?",(encode("TaskSnapshot",snapshot),handle["task_id"]))
            return snapshot

    def save_task_fence(self, task_id: str, receipt: dict) -> int:
        receipt=_native.validate_model("TaskFenceReceipt",receipt)
        record=self.get_dispatch(task_id)
        expected=dict(robot_id=record["task"]["robot_id"],resource=record["resource"],backend_goal_id=record["backend_goal_id"],
                      backend_instance=record["backend_instance"],control_epoch=record["control_epoch"],retired=True)
        if receipt!=expected:raise fail("RETIREMENT_UNPROVEN","target retirement identity mismatch")
        with self._tx() as db:
            old=db.execute("SELECT confirmed_ns,boot_id FROM task_fences WHERE task_id=?",(task_id,)).fetchone()
            first_ns=int(old["confirmed_ns"]) if old and old["boot_id"]==self._boot_id else self._last_ns
            db.execute("INSERT OR REPLACE INTO task_fences VALUES (?,?,?,?)",(task_id,encode("TaskFenceReceipt",receipt),str(first_ns),self._boot_id))
            return first_ns

    def task_fence_ns(self, task_id: str) -> int | None:
        """The first confirmation time of the task's retire fence saved in this boot (what save_task_fence returned),
        or None: never retired, or retired in another boot."""
        with self._lock:
            r=self._db.execute("SELECT confirmed_ns,boot_id FROM task_fences WHERE task_id=?",(task_id,)).fetchone()
        return int(r["confirmed_ns"]) if r is not None and r["boot_id"]==self._boot_id else None

    def save_resource_fence(self, receipt: dict) -> None:
        receipt=_native.validate_model("FenceReceipt",receipt)
        if not receipt["revoked"]:raise fail("RETIREMENT_UNPROVEN","resource not fenced")
        with self._tx() as db:
            db.execute("INSERT OR REPLACE INTO resource_fences VALUES (?,?,?,?,?)",(receipt["robot_id"],receipt["resource"],str(receipt["control_epoch"]),encode("FenceReceipt",receipt),str(self._last_ns)))

    def release_reservation(self, task_id: str) -> None:
        with self._tx() as db:
            row=db.execute("SELECT * FROM tasks WHERE task_id=?",(task_id,)).fetchone()
            if row is None:raise fail("TASK_UNAVAILABLE","task missing")
            snapshot=decode("TaskSnapshot",row["snapshot"])
            dispatch=decode_dispatch(row["dispatch"])
            terminal=snapshot["phase"] in {"succeeded","failed","cancelled","timed_out"}
            retired=db.execute("SELECT 1 FROM task_fences WHERE task_id=?",(task_id,)).fetchone()
            # Never executed: fenced before any send, or a plan-only success that its retire made final.
            never=snapshot["stop_status"]=="not_executed" and (row["dispatch_state"]=="fenced" or retired is not None)
            confirmed=snapshot["stop_status"]=="confirmed" and retired is not None
            if not terminal or not (never or confirmed):raise fail("RESOURCE_BUSY","task is not safely retired")
            db.execute("UPDATE tasks SET released=1 WHERE task_id=?",(task_id,))
            db.execute("UPDATE resources SET task_id=NULL WHERE robot_id=? AND resource=? AND task_id=? AND control_epoch=?",
                       (dispatch["task"]["robot_id"],dispatch["resource"],task_id,str(dispatch["control_epoch"])))

    def confirm_stops(self, robot_id: str, resource: str, epoch: int, evidence: dict) -> None:
        """Confirm the resource's stops at that epoch with its own evidence: v1 StopEvidence for the base, the
        StopEvidenceV2 arm or gripper variant for those."""
        v2=_evidence_v2(resource,evidence)
        if (v2["robot_id"],v2["resource"],v2["control_epoch"])!=(robot_id,resource,epoch):
            raise fail("RECOVERY_UNPROVEN","stop evidence scope mismatch")
        v1=_native.validate_model("StopEvidence",evidence) if resource=="base" else None
        with self._tx() as db:
            for row in db.execute("SELECT rowid,principal,stop_id,snapshot FROM stops WHERE robot_id=?",(robot_id,)).fetchall():
                if db.execute("SELECT 1 FROM stop_parts WHERE principal=? AND robot_id=? AND stop_id=? LIMIT 1",(row["principal"],robot_id,row["stop_id"])).fetchone():
                    continue    # a stop with parts reports through its parts
                snapshot=decode("StopSnapshot",row["snapshot"])
                if snapshot["handle"]["resource"]==resource and snapshot["handle"]["control_epoch"]==epoch and snapshot["stop_status"]!="confirmed":
                    snapshot.update(stop_status="confirmed",evidence=v1)
                    db.execute("UPDATE stops SET snapshot=? WHERE rowid=?",(encode("StopSnapshot",snapshot),row["rowid"]))
            db.execute("UPDATE stop_parts SET stop_status='confirmed',evidence=? WHERE robot_id=? AND resource=? AND control_epoch=? AND stop_status!='confirmed'",
                       (encode("StopEvidenceV2",v2),robot_id,resource,str(uint(epoch))))
            self._sync_stop_views(db,robot_id,resource,epoch)

    def record_reconciliation(self, task_id: str, snapshot: dict | None, detail: str) -> None:
        payload=encode("BackendSnapshot",snapshot) if snapshot is not None else None
        with self._tx() as db:
            db.execute("INSERT OR REPLACE INTO reconciliation VALUES (?,?,?,?,?)",(task_id,payload,detail,str(self._last_ns),self.service_epoch))

    def get_reconciliation(self, task_id: str) -> dict | None:
        with self._lock:
            row=self._db.execute("SELECT * FROM reconciliation WHERE task_id=?",(task_id,)).fetchone()
            if row is None:return None
            return dict(snapshot=decode("BackendSnapshot",row["payload"]) if row["payload"] else None,detail=row["detail"],service_epoch=row["service_epoch"])

    @staticmethod
    def _private_json(value: Any) -> str:
        return json.dumps(value, sort_keys=True, separators=(',', ':'), allow_nan=False)

    def _private_binding(self, binding: dict) -> dict:
        binding = parse_message('Binding', encode_message('Binding', binding)).value
        if binding['boot_id'] != self._boot_id:
            raise fail('STALE_BINDING', 'private evidence requires the current local boot')
        return binding

    def _private_capacity(self, db, table: str) -> None:
        # Safety tombstones are never evicted to admit new positive work.
        if db.execute('SELECT COUNT(*) FROM ' + table).fetchone()[0] >= self.max_tasks * 8:
            raise fail('STORE_CAPACITY', 'private execution history requires offline maintenance')

    def _reserve_fence(self, db, kind, scope, target, stop_revision):
        binding = self._private_binding(scope['binding'])
        value = dict(kind=kind, binding=binding, simulated=scope['simulated'],
                     control_epoch=scope['control_epoch'], operation_id='validation')
        if kind == 'retire':
            if set(target or {}) != {'task_id', 'backend_goal_id'}:
                raise fail('INVALID_ARGUMENT', 'retire requires exact task and backend goal')
            value.update(target)
        elif kind == 'revoke':
            if target is not None:
                raise fail('INVALID_ARGUMENT', 'resource revoke has no task target')
            value['stop_revision'] = str(uint(stop_revision))
        request = FenceRequest(value)
        semantic = request.value
        del semantic['operation_id']
        key = self._private_json(semantic)
        old = db.execute('SELECT request FROM private_fences WHERE semantic_key=?', (key,)).fetchone()
        if old:
            return FenceRequest(json.loads(old[0]))
        self._private_capacity(db, 'private_fences')
        row = db.execute('SELECT * FROM resources WHERE robot_id=? AND resource=?',
                         (binding['robot_id'], binding['resource'])).fetchone()
        if row is None or row['control_epoch'] != value['control_epoch']:
            raise fail('STALE_EPOCH', 'cannot reserve a fence for another resource epoch')
        if kind == 'revoke' and row['stop_revision'] != value['stop_revision']:
            raise fail('STALE_RESET', 'cannot reserve a fence for another stop revision')
        value['operation_id'] = 'fence-' + uuid.uuid4().hex
        request = FenceRequest(value)
        db.execute('INSERT INTO private_fences VALUES (?,?,?,NULL)',
                   (value['operation_id'], key, request._wire.decode()))
        return request

    def reserve_fence(self, kind: str, scope: dict, target: dict | None, stop_revision: int) -> FenceRequest:
        if set(scope) != {'binding', 'simulated', 'control_epoch'}:
            raise fail('INVALID_ARGUMENT', 'exact fence scope required')
        with self._tx() as db:
            return self._reserve_fence(db, kind, scope, target, stop_revision)

    def confirm_fence(self, request: FenceRequest, ack: dict) -> FenceContext:
        request = FenceRequest(request)
        value = request.value
        self._private_binding(value['binding'])
        ack = parse_message('FenceAck', encode_message('FenceAck', ack)).value
        if ack['request'] != value:
            raise fail('FENCE_CONFLICT', 'ack belongs to another operation')
        with self._tx() as db:
            row = db.execute('SELECT * FROM private_fences WHERE operation_id=?', (value['operation_id'],)).fetchone()
            if row is None or FenceRequest(json.loads(row['request'])) != request:
                raise fail('FENCE_CONFLICT', 'operation was not durably reserved')
            if row['context']:
                context = FenceContext(json.loads(row['context']))
                if context.value['ack'] != ack:
                    raise fail('FENCE_CONFLICT', 'same operation returned a different ack')
                return context
            if int(ack['ack_at_ns']) > self._last_ns:
                raise fail('CLOCK_INVALID', 'gate ack is in the future')
            context = FenceContext(dict(ack=ack, receipt_ns=str(self._last_ns), receipt_boot_id=self._boot_id))
            db.execute('UPDATE private_fences SET context=? WHERE operation_id=?',
                       (context._wire.decode(), value['operation_id']))
            return context

    def get_fence(self, operation_id: str) -> FenceContext | None:
        with self._lock:
            row = self._db.execute('SELECT request,context FROM private_fences WHERE operation_id=?', (operation_id,)).fetchone()
            if row is None:
                return None
            self._private_binding(json.loads(row['request'])['binding'])
            return FenceContext(json.loads(row['context'])) if row['context'] else None

    def reserve_rearm(self, binding: dict, *, simulated: bool, expected_epoch: int,
                      stop_revision: int, reason: str, deadlines: dict) -> RearmAttempt:
        binding = self._private_binding(binding)
        value = dict(binding=binding, simulated=simulated, expected_epoch=str(uint(expected_epoch)),
                     new_epoch=str(uint(expected_epoch + 1)), stop_revision=str(uint(stop_revision)),
                     reason=reason, attempt_id='validation', **deadlines)
        value = RearmAttempt(value).value
        semantic = {k: v for k, v in value.items() if k not in {'attempt_id', 'D_driver', 'D_gate', 'D_relay', 'D_provider'}}
        key = self._private_json(semantic)
        with self._tx() as db:
            old = db.execute('SELECT payload FROM private_rearms WHERE semantic_key=?', (key,)).fetchone()
            if old:
                # A caller retry cannot extend the original deadline, even after restart.
                return RearmAttempt(json.loads(old[0]))
            if int(value['D_driver']) <= self._last_ns:
                raise fail('DEADLINE_EXPIRED', 'driver deadline already expired')
            self._private_capacity(db, 'private_rearms')
            row = db.execute('SELECT * FROM resources WHERE robot_id=? AND resource=?',
                             (binding['robot_id'], binding['resource'])).fetchone()
            if row is None or int(row['control_epoch']) != expected_epoch:
                raise fail('STALE_EPOCH', 'resource epoch changed')
            if int(row['stop_revision']) != stop_revision:
                raise fail('STALE_RESET', 'a newer stop superseded reset')
            if row['task_id']:
                task = db.execute('SELECT snapshot FROM tasks WHERE task_id=?', (row['task_id'],)).fetchone()
                snapshot = decode('TaskSnapshot', task[0])
                if snapshot['phase'] not in {'succeeded','failed','cancelled','timed_out'} or snapshot['stop_status'] not in {'confirmed','not_executed'}:
                    raise fail('RESOURCE_BUSY', 'coordinator must reconcile task before rearm')
                db.execute('UPDATE tasks SET released=1 WHERE task_id=?', (row['task_id'],))
            value['attempt_id'] = 'rearm-' + uuid.uuid4().hex
            result = RearmAttempt(value)
            db.execute("UPDATE resources SET control_epoch=?,task_id=NULL,latched=1,reason='rearm_pending' WHERE robot_id=? AND resource=?",
                       (value['new_epoch'], binding['robot_id'], binding['resource']))
            db.execute("INSERT INTO private_rearms VALUES (?,?,?,?,?,'pending')",
                       (value['attempt_id'], key, binding['robot_id'], binding['resource'], result._wire.decode()))
            return result

    def get_rearm(self, attempt_id: str) -> RearmAttempt | None:
        with self._lock:
            row = self._db.execute('SELECT payload FROM private_rearms WHERE attempt_id=?', (attempt_id,)).fetchone()
            return RearmAttempt(json.loads(row[0])) if row else None

    def rearm_status(self, attempt_id: str) -> str | None:
        with self._lock:
            row = self._db.execute('SELECT status FROM private_rearms WHERE attempt_id=?', (attempt_id,)).fetchone()
            return row[0] if row else None

    def complete_rearm(self, attempt: RearmAttempt) -> None:
        attempt = RearmAttempt(attempt)
        a = attempt.value
        self._private_binding(a['binding'])
        with self._tx() as db:
            row = db.execute('SELECT * FROM private_rearms WHERE attempt_id=?', (a['attempt_id'],)).fetchone()
            if row is None or RearmAttempt(json.loads(row['payload'])) != attempt or row['status'] != 'pending':
                raise fail('STALE_RESET', 'attempt is not pending')
            if self._last_ns >= int(a['D_provider']):
                raise fail('DEADLINE_EXPIRED', 'rearm outcome arrived too late')
            result = db.execute("UPDATE resources SET latched=0,reason='' WHERE robot_id=? AND resource=? AND control_epoch=? AND stop_revision=? AND latched=1 AND reason='rearm_pending'",
                (a['binding']['robot_id'], a['binding']['resource'], a['new_epoch'], a['stop_revision']))
            if result.rowcount != 1:
                raise fail('STALE_RESET', 'attempt was superseded')
            db.execute("UPDATE private_rearms SET status='completed' WHERE attempt_id=?", (a['attempt_id'],))

    def allocate_health_sequence(self, binding: dict) -> int:
        key = self._private_json(self._private_binding(binding))
        with self._tx() as db:
            row = db.execute('SELECT sequence FROM private_health WHERE binding=?', (key,)).fetchone()
            if row is None:
                self._private_capacity(db, 'private_health')
            sequence = uint(int(row[0]) + 1 if row else 1)
            db.execute('INSERT OR REPLACE INTO private_health VALUES (?,?)', (key, str(sequence)))
            return sequence

    def replacement_fence(self, request: FenceRequest) -> FenceRequest:
        """Follow this request's durable recovery chain, never a resource-wide latest fence."""
        request = FenceRequest(request)
        self._private_binding(request.value['binding'])
        with self._tx() as db:
            seen = set()
            for _ in range(self.max_tasks * 8 + 1):
                value = request.value
                op = value['operation_id']
                if op in seen:raise fail('FENCE_CONFLICT', 'cyclic recovery chain')
                seen.add(op)
                row = db.execute('SELECT request FROM private_fences WHERE operation_id=?', (op,)).fetchone()
                if row is None or json.loads(row[0]) != value:
                    raise fail('FENCE_CONFLICT', 'recovery request is not durable')
                link = db.execute('SELECT replacement_operation FROM private_superseded WHERE old_operation=? ORDER BY rowid LIMIT 1', (op,)).fetchone()
                if link is None:return request
                next_row = db.execute('SELECT request FROM private_fences WHERE operation_id=?', (link[0],)).fetchone()
                if next_row is None:raise fail('FENCE_CONFLICT', 'missing replacement')
                replacement = FenceRequest(json.loads(next_row[0]))
                if (replacement.value['binding'] != value['binding'] or replacement.value['simulated'] != value['simulated']):
                    raise fail('FENCE_CONFLICT', 'replacement scope changed')
                request = replacement
            raise fail('FENCE_CONFLICT', 'recovery chain capacity')

    def supersede_fence(self, old_context: FenceContext, current_summary: dict) -> FenceRequest:
        unconfirmed = isinstance(old_context, FenceRequest)
        if unconfirmed:
            request=old_context.value
            old={'request':request,'fence_seq':'0'}
        else:
            old_context = FenceContext(old_context)
            old = old_context.value['ack']
            request = old['request']
        summary = parse_message('FenceSuperseded', encode_message('FenceSuperseded', current_summary)).value
        self._private_binding(request['binding'])
        if (summary['binding'] != request['binding'] or summary['simulated'] != request['simulated']
                or summary['requested_operation_id'] != request['operation_id']
                or summary['current_operation_id'] == request['operation_id']
                or int(summary['current_fence_seq']) <= int(old['fence_seq'])):
            raise fail('FENCE_CONFLICT', 'invalid superseding fence summary')
        key = (request['operation_id'], summary['current_operation_id'], summary['current_fence_seq'])
        with self._tx() as db:
            stored = db.execute('SELECT request,context FROM private_fences WHERE operation_id=?', (request['operation_id'],)).fetchone()
            valid = stored is not None and json.loads(stored['request']) == request
            if valid and not unconfirmed:
                valid = bool(stored['context']) and FenceContext(json.loads(stored['context'])) == old_context
            if valid and unconfirmed and stored['context']:
                valid = int(summary['current_fence_seq']) > int(json.loads(stored['context'])['ack']['fence_seq'])
            if not valid:
                raise fail('FENCE_CONFLICT', 'superseded context is not the durable receipt')
            duplicate = db.execute('SELECT * FROM private_superseded WHERE old_operation=? AND current_operation=? AND fence_seq=?', key).fetchone()
            if duplicate:
                # ack_pending may converge; it never changes the identity or revision.
                row = db.execute('SELECT request FROM private_fences WHERE operation_id=?', (duplicate['replacement_operation'],)).fetchone()
                return FenceRequest(json.loads(row[0]))
            self._private_capacity(db, 'private_superseded')
            b = request['binding']
            row = db.execute('SELECT * FROM resources WHERE robot_id=? AND resource=?', (b['robot_id'], b['resource'])).fetchone()
            revision = uint(int(row['stop_revision']) + 1)
            db.execute("UPDATE resources SET stop_revision=?,latched=1,reason='fence_superseded' WHERE robot_id=? AND resource=?",
                       (str(revision), b['robot_id'], b['resource']))
            db.execute("UPDATE private_rearms SET status='aborted' WHERE robot_id=? AND resource=? AND status='pending'", (b['robot_id'], b['resource']))
            replacement = self._reserve_fence(db, 'revoke', dict(binding=b, simulated=request['simulated'], control_epoch=row['control_epoch']), None, revision)
            db.execute('INSERT INTO private_superseded VALUES (?,?,?,?,?)', (*key, self._private_json(summary), replacement.value['operation_id']))
            return replacement

    def confirm_software_fence(self, receipt: dict, revision: int) -> int:
        """Legacy /1 barrier only; never a /2 driver acknowledgement or window."""
        payload=encode('FenceReceipt',receipt)
        key=self._private_json(dict(robot_id=receipt['robot_id'],resource=receipt['resource'],backend_instance=receipt['backend_instance'],control_epoch=receipt['control_epoch'],revision=uint(revision),boot_id=self._boot_id))
        with self._tx() as db:
            row=db.execute('SELECT * FROM software_fences WHERE scope=?',(key,)).fetchone()
            if row:
                if row['receipt']!=payload:raise fail('FENCE_CONFLICT','software receipt changed')
                return int(row['receipt_ns'])
            self._private_capacity(db,'software_fences')
            db.execute('INSERT INTO software_fences VALUES (?,?,?)',(key,payload,str(self._last_ns)))
            return self._last_ns
