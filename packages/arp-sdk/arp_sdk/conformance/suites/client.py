"""Client profile — checks that constrain the CLIENT, not the vendor node.

SPEC-VENDOR-NODE-V2 §23 defines five profiles, and every check in all of them
targets a node, gateway, agent runtime, or dispatcher. Nothing constrains a
client. A client that refuses `robot.estop` because its capability catalog is
empty therefore passes every check the standard defines, while failing to stop
a robot at exactly the moment stopping matters.

This suite is that missing profile, proposed upstream as change-register item
F1. Until V2 adopts it, these are requirements of this distribution.

Unlike the other suites, the subject here is the client, so the node transport
passed to `run()` is unused: the suite builds its own client-side fixture.
"""

from __future__ import annotations

from typing import Any

from arp_sdk.conformance.runner import SuiteAssertion
from arp_sdk.fleet._client import FleetClient
from arp_sdk.errors import FleetError, RobotResponseError
from arp_sdk.fleet._inmemory_transport import InMemoryTransport
from arp_sdk.fleet._proxy import RobotProxy

# Verbs whose dispatch must never depend on a capability advert.
_SAFETY_DIRECTIONAL = ("robot.estop", "robot.release_control")


def _proxy_with_empty_catalog(target: str):
    """A live client whose catalog holds nothing for `target`.

    Models the real hazard: a late join, a provider restart, or an evicted
    stale advert. The node answers; the client simply does not know about it
    yet.
    """
    transport = InMemoryTransport()

    def _ok(env):
        return {
            "envelope_version": "1.0",
            "spec_version": "1.0.0",
            "request_id": env.get("request_id"),
            "ok": True,
            "code": "0",
            "msg": "",
            "data": {"applied": True},
        }

    for verb in _SAFETY_DIRECTIONAL + ("vendor.test.echo",):
        transport.on(verb, _ok)
    client = FleetClient(transport=transport)
    client.__enter__()
    # Deliberately publish no capabilities advert.
    return client, RobotProxy(client, target)


class ClientSuite:
    name = "client"

    def run(self, transport: Any, target: str) -> list[SuiteAssertion]:
        return [
            *self._check_safety_verbs_bypass_validation(target),
            self._check_bypass_is_narrow(target),
        ]

    # ----- assertions -----

    def _check_safety_verbs_bypass_validation(self, target) -> list[SuiteAssertion]:
        out = []
        for verb in _SAFETY_DIRECTIONAL:
            method = verb.split(".", 1)[1]
            client, proxy = _proxy_with_empty_catalog(target)
            try:
                getattr(proxy, method)()
                out.append(SuiteAssertion(f"client.{method}_dispatches_without_advert", True))
            except Exception as exc:
                out.append(SuiteAssertion(
                    f"client.{method}_dispatches_without_advert",
                    False,
                    f"{type(exc).__name__}: {exc}",
                ))
            finally:
                client.__exit__(None, None, None)
        return out

    def _check_bypass_is_narrow(self, target) -> SuiteAssertion:
        """The bypass must cover safety verbs only, not disable validation.

        Without this, 'estop dispatches' would also be satisfied by a client
        that validates nothing at all -- which would hide unsupported verbs
        instead of reporting them.
        """
        client, proxy = _proxy_with_empty_catalog(target)
        try:
            proxy.invoke("vendor.test.echo", field="x")
        except RobotResponseError as exc:
            # The node answered, so the client let it through: not validated.
            return SuiteAssertion(
                "client.ordinary_verbs_still_validated", False,
                f"ordinary verb reached the node: {exc}",
            )
        except FleetError:
            # Either RobotNotFoundError (catalog empty) or
            # VerbNotAdvertisedError (catalog present, verb absent). Both mean
            # the client gated the call locally, which is the property under
            # test; which one fires depends only on catalog state.
            return SuiteAssertion("client.ordinary_verbs_still_validated", True)
        else:
            return SuiteAssertion(
                "client.ordinary_verbs_still_validated", False,
                "an unadvertised ordinary verb dispatched; validation is disabled, not bypassed",
            )
        finally:
            client.__exit__(None, None, None)
