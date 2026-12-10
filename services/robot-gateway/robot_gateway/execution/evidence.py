"""Checks on trusted source times. Unsupported external clock domains fail closed."""
from .store import fail, uint


def local_deadline(stamp:dict, *, boot_id:str, max_age_ns:int|None=None) -> int:
    if stamp["clock_domain"]!=boot_id:
        raise fail("CLOCK_UNMAPPED","source clock requires an explicit validated mapping")
    value,uncertainty=uint(stamp["value_ns"]),uint(stamp["uncertainty_ns"])
    if uncertainty>value:
        raise fail("CLOCK_UNMAPPED","timestamp uncertainty exceeds its lower bound")
    # Earliest possible expiry, never arrival time plus age.
    return uint(value-uncertainty+(max_age_ns or 0))


def verify_local_state(state:dict, *, robot_id:str, frame:str, now_ns:int, boot_id:str, max_age_ns:int) -> int:
    if state["robot_id"]!=robot_id or state["frame"]!=frame or not state["valid"] or not state["availability"]["online"] or state["availability"]["fault"]:
        raise fail("STATE_UNAVAILABLE","valid local localization/availability required")
    source=state["source_timestamp"]
    deadline=local_deadline(source,boot_id=boot_id,max_age_ns=max_age_ns)
    if source["value_ns"]+source["uncertainty_ns"]>now_ns or now_ns>=deadline:
        raise fail("STATE_STALE","localization is stale or in the future")
    availability=state["availability"]["observed_at"]
    avail_until=local_deadline(availability,boot_id=boot_id,max_age_ns=max_age_ns)
    if availability["value_ns"]+availability["uncertainty_ns"]>now_ns or now_ns>=avail_until:
        raise fail("STATE_STALE","availability observation is stale or in the future")
    return min(deadline,avail_until)


def verify_feedback_after_fence(evidence: dict, fence_confirmed_ns: int, *, whole_window: bool = False) -> None:
    if whole_window:
        first=evidence["sampled_at"]
        if first["value_ns"]-first["uncertainty_ns"]<=fence_confirmed_ns:
            raise fail("RECOVERY_UNPROVEN","stationary window starts before execution fence")
    last=evidence["confirmed_at"]
    if last["value_ns"]-last["uncertainty_ns"]<fence_confirmed_ns:
        raise fail("RECOVERY_UNPROVEN","stationary feedback predates execution fence")


def verify_component_after_fence(evidence: dict, fence_confirmed_ns: int) -> None:
    """The arm's or the gripper's StopEvidenceV2 must end at or after the fence, as the legacy base rule
    (verify_feedback_after_fence). Arm stillness, window and sample gaps are the arm-exec/2 provider's checks."""
    last = evidence["window_end"] if evidence["kind"] == "arm" else evidence["sampled_at"]
    if last["value_ns"] - last["uncertainty_ns"] < fence_confirmed_ns:
        raise fail("RECOVERY_UNPROVEN", "stop evidence predates the fence")
