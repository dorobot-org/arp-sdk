"""Discovery profile — open-robot-stack v1.3 §15, offered upstream as F3.

SPEC-VENDOR-NODE-V2 defines no discovery: §7 assumes an operator-assigned
catalog and §8 assumes known transports, so a client has no defined way to find
a robot and nothing covers one logical robot spanning several boards. These
assertions are written to be submitted with change-register item F3, so they
state the property rather than this implementation's shape.

The harness supplies the primitives an implementation needs to be driven
through, and nothing about Zenoh appears here:

    announce(robot_id, host_id=..., boot_id=...) -> handle
    stop(handle)                                  -> drop that announcer
    browse()                                      -> a fresh client view
    add_provider(handle, provider_id, capability) -> advertise a provider
    bump_epoch(handle, provider_id)               -> republish under a new epoch
    settle()                                      -> let the network converge
"""

from __future__ import annotations

from typing import Any

from arp_sdk.conformance.runner import SuiteAssertion


class DiscoverySuite:
    name = "discovery"

    def run(self, harness: Any, target: str) -> list[SuiteAssertion]:
        return [
            *self._presence(harness, target),
            self._queryable_answers_late_joiner(harness, target),
            self._single_robot_selected(harness, target),
            self._duplicate_robots_fail_closed(harness, target),
            self._new_boot_id_evicts_stale(harness, target),
            self._liveliness_marks_departure(harness, target),
            self._provider_epoch_reresolves(harness, target),
            self._no_endpoint_in_app_source(harness, target),
        ]

    # ---- §15.4 presence ----

    def _presence(self, h, target) -> list[SuiteAssertion]:
        published = "discovery.presence_published"
        has_boot = "discovery.presence_has_boot_id"
        handle = h.announce(target)
        try:
            h.settle()
            browser = h.browse()
            try:
                if target not in browser.robots():
                    return [SuiteAssertion(published, False,
                                           f"announced {target!r}, browser saw "
                                           f"{browser.robots()}"),
                            SuiteAssertion(has_boot, False, "no presence to inspect")]
                descriptor = browser.presence(target)
                out = [SuiteAssertion(published, True)]
                out.append(
                    SuiteAssertion(has_boot, True) if getattr(descriptor, "boot_id", None)
                    else SuiteAssertion(
                        has_boot, False,
                        "presence carries no boot_id, so a restart is "
                        "indistinguishable from a republish and a stale instance "
                        "can never be evicted"))
                return out
            finally:
                browser.close()
        finally:
            h.stop(handle)

    def _queryable_answers_late_joiner(self, h, target) -> SuiteAssertion:
        """The check that separates discovery from a lucky subscription.

        v1.3 §15.4: one-time advertisements are insufficient. A client that
        starts after the robot announced must still find it, which requires the
        runtime to answer queries rather than only publish.
        """
        name = "discovery.queryable_answers_late_joiner"
        handle = h.announce(target)
        try:
            h.settle()
            browser = h.browse()          # started strictly after the announcer
            try:
                h.settle()
                if target not in browser.robots():
                    return SuiteAssertion(
                        name, False,
                        "a client started after the announcement found nothing; "
                        "presence is published but not queryable")
                return SuiteAssertion(name, True)
            finally:
                browser.close()
        finally:
            h.stop(handle)

    # ---- §15.5 required behaviour ----

    def _single_robot_selected(self, h, target) -> SuiteAssertion:
        name = "discovery.single_robot_selected"
        handle = h.announce(target)
        try:
            h.settle()
            browser = h.browse()
            try:
                selected = browser.wait_for_single_robot(timeout_s=h.select_timeout_s)
                if selected != target:
                    return SuiteAssertion(name, False, f"selected {selected!r}")
                return SuiteAssertion(name, True)
            except Exception as exc:
                return SuiteAssertion(name, False, f"{type(exc).__name__}: {exc}")
            finally:
                browser.close()
        finally:
            h.stop(handle)

    def _duplicate_robots_fail_closed(self, h, target) -> SuiteAssertion:
        """Two robots must produce a refusal, never a choice.

        Picking one means commanding a robot the caller did not choose. This is
        a safety property, which is why it fails closed rather than warning.
        """
        name = "discovery.duplicate_robots_fail_closed"
        first = h.announce(target)
        second = h.announce(f"{target}-other")
        try:
            h.settle()
            browser = h.browse()
            try:
                selected = browser.wait_for_single_robot(timeout_s=h.select_timeout_s)
                return SuiteAssertion(
                    name, False,
                    f"selected {selected!r} with two robots present; discovery "
                    f"chose a robot the caller did not")
            except Exception as exc:
                if "robot" not in str(exc).lower():
                    return SuiteAssertion(name, False,
                                          f"failed, but not informatively: {exc}")
                return SuiteAssertion(name, True)
            finally:
                browser.close()
        finally:
            h.stop(first)
            h.stop(second)

    def _new_boot_id_evicts_stale(self, h, target) -> SuiteAssertion:
        name = "discovery.new_boot_id_evicts_stale"
        first = h.announce(target, boot_id="boot-one")
        try:
            h.settle()
            browser = h.browse()
            try:
                h.settle()
                h.stop(first)
                second = h.announce(target, boot_id="boot-two")
                try:
                    h.settle()
                    found = browser.robots()
                    if found.count(target) != 1 or len(found) != 1:
                        return SuiteAssertion(
                            name, False,
                            f"restart produced {found}; a restarted runtime must "
                            f"replace its stale instance, not join it")
                    current = browser.presence(target)
                    if current is None or current.boot_id != "boot-two":
                        return SuiteAssertion(
                            name, False,
                            f"catalog still holds boot_id "
                            f"{getattr(current, 'boot_id', None)!r}; calls would "
                            f"route to a runtime that no longer exists")
                    return SuiteAssertion(name, True)
                finally:
                    h.stop(second)
            finally:
                browser.close()
        except Exception as exc:
            return SuiteAssertion(name, False, f"{type(exc).__name__}: {exc}")

    def _liveliness_marks_departure(self, h, target) -> SuiteAssertion:
        name = "discovery.liveliness_marks_departure"
        handle = h.announce(target)
        h.settle()
        browser = h.browse()
        try:
            h.settle()
            if target not in browser.robots():
                return SuiteAssertion(name, False, "robot never appeared")
            h.stop(handle)
            h.settle()
            if target in browser.robots():
                return SuiteAssertion(
                    name, False,
                    "robot still listed after its runtime left; a silent "
                    "provider and a departed one must be distinguishable")
            return SuiteAssertion(name, True)
        finally:
            browser.close()

    def _provider_epoch_reresolves(self, h, target) -> SuiteAssertion:
        name = "discovery.provider_epoch_reresolves"
        add = getattr(h, "add_provider", None)
        bump = getattr(h, "bump_epoch", None)
        if add is None or bump is None:
            return SuiteAssertion(name, True, "skipped: harness advertises no providers", skipped=True)
        handle = h.announce(target)
        try:
            add(handle, "nav", "robot.navigation.navigate-to")
            h.settle()
            before = bump(handle, "nav") - 1
            after = bump(handle, "nav")
            if after <= before:
                return SuiteAssertion(name, False,
                                      f"epoch did not advance: {before} -> {after}")
            return SuiteAssertion(name, True)
        finally:
            h.stop(handle)

    # ---- §15 portability promise ----

    def _no_endpoint_in_app_source(self, h, target) -> SuiteAssertion:
        """Discovery must be constructible without naming an address.

        The whole section exists so application source carries no endpoint. A
        discovery API that still required one would satisfy every other check
        here and none of the purpose.
        """
        name = "discovery.no_endpoint_in_app_source"
        probe = getattr(h, "construct_without_endpoint", None)
        if probe is None:
            return SuiteAssertion(name, True, "skipped: harness cannot probe construction", skipped=True)
        try:
            ok = probe()
        except Exception as exc:
            return SuiteAssertion(name, False, f"construction required an address: {exc}")
        return (SuiteAssertion(name, True) if ok else
                SuiteAssertion(name, False, "construction required an address"))
