"""Structured audit records. Default sink logs at INFO; tests inject a
list append. Records are plain dicts so any JSON sink works."""

from __future__ import annotations

import logging
from typing import Callable

logger = logging.getLogger("robot_gateway.audit")


class AuditLog:
    def __init__(self, sink: Callable[[dict], None] = None) -> None:
        self._sink = sink or (lambda row: logger.info("audit %s", row))

    def authz(self, *, principal, robot_id, verb, allowed, reason) -> None:
        self._sink({
            "kind": "authz", "principal": principal, "robot_id": robot_id,
            "verb": verb, "allowed": allowed, "reason": reason,
        })

    def transition(self, *, robot_id, frm, to, reason) -> None:
        self._sink({
            "kind": "transition", "robot_id": robot_id,
            "from": frm, "to": to, "reason": reason,
        })
