"""Conformance suite runner — verifies a vendor node against SPEC-VENDOR-NODE-V2 §23.2.

Runs registered suites against a caller-supplied Transport (see
arp_sdk.conformance.transport). V2 is normative for the checks
themselves; open-robot-stack v1.3 §0 records the layering.

A report with `total == 0` means nothing was exercised, which is not the same
as passing. `run_all()` returns exactly that when no transport is configured,
so callers using this as a gate must assert on `total` as well as `failed`.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Iterable, Protocol

if TYPE_CHECKING:
    from arp_sdk.conformance.transport import Transport


@dataclass
class SuiteAssertion:
    name: str
    passed: bool
    detail: str = ""
    skipped: bool = False
    """True when the tier could not observe the property at all.

    A skipped check is not a passing check. Recording it as one lets an
    unobservable MUST report green, which is the hazard E1 in the V2 change
    register exists to name -- and which this framework demonstrated on itself
    before the flag was added. `passed` stays True so a gate keyed on failures
    does not break, but every report counts skips separately and callers that
    care assert on `skipped`.
    """


@dataclass
class ConformanceReport:
    total: int = 0
    passed: int = 0
    failed: int = 0
    skipped: int = 0
    failures: list[str] = field(default_factory=list)
    skips: list[str] = field(default_factory=list)

    @property
    def verified(self) -> int:
        """Assertions that actually observed the property. Skips are not these."""
        return self.passed - self.skipped


class Suite(Protocol):
    """Protocol every conformance suite implements."""

    name: str = ""

    def run(self, transport: "Transport", target: str) -> Iterable[SuiteAssertion]:
        ...


class ConformanceRunner:
    """Runs registered suites against a vendor node identified by `target`."""

    def __init__(self, target: str, transport: "Transport | None" = None) -> None:
        self._target = target
        self._transport = transport
        self._suites: list[Suite] = []

    def register_suite(self, suite: Suite) -> None:
        self._suites.append(suite)

    def run_all(self) -> ConformanceReport:
        report = ConformanceReport()
        if self._transport is None:
            return report
        for suite in self._suites:
            for assertion in suite.run(self._transport, self._target):
                report.total += 1
                if assertion.passed:
                    report.passed += 1
                    if assertion.skipped:
                        report.skipped += 1
                        report.skips.append(f"{suite.name}.{assertion.name}: {assertion.detail}")
                else:
                    report.failed += 1
                    report.failures.append(f"{suite.name}.{assertion.name}: {assertion.detail}")
        return report
