"""Public SDK error identities, shared with the native client."""
from typing import Any

class SdkError(Exception):
    code: str = "INVALID_ARGUMENT"
    category: str = "validation"
    retry_advice: str = "never"
    submission: str = "not_submitted"
    request_id: dict[str, Any] | None = None
    task_id: str | None = None
    detail: str = ""

class WaitTimeout(SdkError):
    """Local waiting expired; no remote cancellation was sent."""

class ForkedClientError(SdkError):
    """An object belongs to the parent process. Create a client after spawn/exec."""
    code = "FORKED_CLIENT"
    category = "lifecycle"

class InternalError(SdkError):
    """The client cannot safely continue; reconcile any unknown submission."""

# Historical fleet errors, retained for explicitly legacy consumers.
from typing import Optional

class FleetError(Exception):
    """Base class for all fleet-SDK errors."""


class RobotNotFoundError(FleetError):
    """The requested robot_id is not in the fleet's capabilities catalog.

    Raised by FleetClient.__getitem__ / .robot() when the robot hasn't
    published a capabilities advert yet (or has been gone long enough
    that the catalog purged it; current implementation never purges).

    Callers can:
      - Call wait_for_robots(...) before indexing to give the bot time
        to come online
      - Catch this exception and retry
    """


class VerbNotAdvertisedError(FleetError):
    """Caller invoked a verb that the robot's capabilities advert does
    not list under .commands.

    Helps catch typos (e.g. 'vendor.demo.navi.motion.SET_velocity' vs
    'vendor.demo.navi.motion.set_velocity') BEFORE the envelope hits
    the wire, instead of after a round-trip with code=VERB_UNSUPPORTED.

    Pass ``validate=False`` to .invoke() to bypass this check (useful
    for testing nodes that haven't fully populated their advert yet).
    """


class RobotResponseError(FleetError):
    """The robot responded with ``ok=False``.

    Carries the wire error code + msg + any optional details from
    ``response.data``.

    Spec §9 enumerates standard codes: TARGET_MISMATCH, VERB_UNSUPPORTED,
    INVALID_PARAMS, CONTROLLER_BUSY, SPEC_MAJOR_MISMATCH, VENDOR_ERROR,
    INTERNAL. Vendor-specific codes (e.g. OUT_OF_BOUNDS) come through
    in ``.details``.
    """

    def __init__(
        self,
        code: str,
        msg: str,
        *,
        robot_id: str,
        verb: str,
        details: Optional[dict] = None,
    ) -> None:
        super().__init__(f"[{robot_id}] {verb}: {code} -- {msg}")
        self.code = code
        self.msg = msg
        self.robot_id = robot_id
        self.verb = verb
        self.details = dict(details) if details else {}


class FleetTimeoutError(FleetError):
    """A blocking operation (wait_for_robots, invoke, subscribe) timed
    out before completing.

    Distinct from :class:`RobotResponseError`; this indicates the
    request never got a response at all. Per spec §6.1 a foreign-target
    silent drop is indistinguishable from a true timeout at this layer.
    """
