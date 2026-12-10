"""Simulated backend and feedback, never physical safety evidence."""
import asyncio
import copy


class FakeProvider:
    protocol = "software-exec/1"  # No driver identity or /2 acknowledgement is invented.
    def __init__(self, clock, *, robot_id="r1", backend_instance="fake-nav"):
        self.clock, self.robot_id, self.backend_instance = clock, robot_id, backend_instance
        self.goals = {}
        self.retired = set()
        self.revoked_epochs = set()
        self.renewals = []
        self.calls = []
        self.executions = 0
        self.moving = False
        self.evidence_epoch = 1
        self.can_fence = True
        self.feedback_available = True
        self.state_age_ns = 0
        self.reply_unknown = False
        self.on_dispatch = None
        self.before_receive = asyncio.Event()
        self.before_receive.set()
        self.received = asyncio.Event()
        self.before_reply = asyncio.Event()
        self.before_reply.set()

    async def dispatch(self, record):
        if self.on_dispatch:
            self.on_dispatch(record)
        self.calls.append(("dispatch", record["backend_goal_id"]))
        await self.before_receive.wait()
        goal = record["backend_goal_id"]
        if goal in self.retired or record["control_epoch"] in self.revoked_epochs:
            return {"kind":"rejected","value":dict(code="FENCED",category="backend",retry_advice="never",submission="rejected",request_id=record["request_id"],task_id=record["task"]["task_id"],detail="retired authorization")}
        if goal not in self.goals:
            self.goals[goal] = dict(record=copy.deepcopy(record),phase="running")
            self.executions += 1
            self.moving = True
        self.received.set()
        await self.before_reply.wait()
        return {"kind":"unknown" if self.reply_unknown else "accepted","value":goal}

    async def lookup(self, goal):
        self.calls.append(("lookup", goal))
        stored=self.goals.get(goal)
        return dict(backend_goal_id=goal,backend_instance=self.backend_instance,
                    control_epoch=stored["record"]["control_epoch"] if stored else 0,
                    phase=stored["phase"] if stored else None,result=copy.deepcopy(stored.get("result")) if stored else None)

    async def cancel(self, goal, epoch):
        self.calls.append(("cancel", goal))
        if goal in self.goals and self.goals[goal]["record"]["control_epoch"]==epoch:
            self.goals[goal]["phase"]="cancelled"
        # Deliberately does not change physical feedback.

    async def retire(self, record):
        goal=record["backend_goal_id"]
        self.calls.append(("retire",goal))
        if self.can_fence:self.retired.add(goal)
        self.evidence_epoch=max(self.evidence_epoch,record["control_epoch"])
        return dict(robot_id=self.robot_id,resource=record["resource"],backend_goal_id=goal,
                    backend_instance=self.backend_instance,control_epoch=record["control_epoch"],retired=self.can_fence)

    async def revoke(self, resource, epoch):
        self.calls.append(("revoke",epoch))
        if self.can_fence:self.revoked_epochs.add(epoch)
        self.evidence_epoch=max(self.evidence_epoch,epoch)
        return dict(robot_id=self.robot_id,resource=resource,control_epoch=epoch,
                    backend_instance=self.backend_instance,revoked=self.can_fence)

    async def rearm(self, resource, old, new, reason):
        self.calls.append(("rearm",old,new))
        if new in self.revoked_epochs:raise OSError("new epoch already fenced")
        self.evidence_epoch=new
        return dict(robot_id=self.robot_id,resource=resource,control_epoch=new)

    async def renew(self, renewal):
        self.calls.append(("renew",renewal["backend_goal_id"]))
        if renewal["control_epoch"] not in self.revoked_epochs and renewal["backend_goal_id"] not in self.retired:
            self.renewals.append(copy.deepcopy(renewal))

    async def read_state(self):
        now=self.clock.monotonic_ns()-self.state_age_ns
        stamp=dict(value_ns=now,clock_domain=self.clock.boot_id,uncertainty_ns=0)
        return dict(robot_id=self.robot_id,frame="map",x=0.0,y=0.0,yaw=0.0,source_id="odom",valid=True,
                    source_timestamp=stamp,availability=dict(online=True,fault=None,occupied=self.moving,observed_at=stamp))

    async def read_evidence(self, resource):
        if not self.feedback_available:raise OSError("feedback unavailable")
        now=self.clock.monotonic_ns()
        return dict(robot_id=self.robot_id,resource=resource,control_epoch=self.evidence_epoch,source_id="odom",
                    sampled_at=dict(value_ns=now-20_000_000,clock_domain=self.clock.boot_id,uncertainty_ns=0),
                    confirmed_at=dict(value_ns=now,clock_domain=self.clock.boot_id,uncertainty_ns=0),
                    linear_speed_m_s=1.0 if self.moving else 0.0,angular_speed_rad_s=0.0)

    def stationary(self):
        self.moving=False

    def complete(self, goal):
        item=self.goals[goal];item["phase"]="succeeded"
        motion=item["record"]["motion"]
        stamp=dict(value_ns=self.clock.monotonic_ns(),clock_domain=self.clock.boot_id,uncertainty_ns=0)
        item["result"]=dict(goal={k:motion[k] for k in ("frame","x","y","yaw")},
            final_pose=dict(frame=motion["frame"],x=motion["x"],y=motion["y"],yaw=motion["yaw"] or 0.,source_id="fake-controller",source_timestamp=stamp),
            tolerance=dict(position_m=.1,yaw_rad=.1),completed_at=stamp,basis="simulated-controller-arrival")
