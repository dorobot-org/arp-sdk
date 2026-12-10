"""Tests for the transparent ``open_robot_sdk`` -> ``arp_sdk`` compatibility shim."""

from __future__ import annotations

import importlib
import sys


def test_top_level_exports_share_identity():
    import arp_sdk
    import open_robot_sdk

    assert open_robot_sdk.Client is arp_sdk.Client
    assert open_robot_sdk.AsyncClient is arp_sdk.AsyncClient
    assert open_robot_sdk.FleetClient is arp_sdk.FleetClient
    assert open_robot_sdk.Session is arp_sdk.Session
    assert open_robot_sdk.TaskHandle is arp_sdk.TaskHandle
    assert open_robot_sdk.StopHandle is arp_sdk.StopHandle
    assert set(open_robot_sdk.__all__) == set(arp_sdk.__all__)


def test_nested_submodule_imports_share_identity():
    import arp_sdk.conformance.suites.client as arp_client_suite
    import arp_sdk.errors as arp_errors
    import open_robot_sdk.conformance.suites.client as legacy_client_suite
    import open_robot_sdk.errors as legacy_errors

    assert legacy_errors is arp_errors
    assert legacy_errors.SdkError is arp_errors.SdkError
    assert legacy_errors.VerbNotAdvertisedError is arp_errors.VerbNotAdvertisedError
    assert legacy_client_suite is arp_client_suite
    assert legacy_client_suite.ClientSuite is arp_client_suite.ClientSuite
    assert sys.modules["open_robot_sdk.errors"] is sys.modules["arp_sdk.errors"]


def test_native_module_alias_if_built():
    import arp_sdk
    import open_robot_sdk

    if importlib.util.find_spec("arp_sdk._native") is None:
        return
    native_new = importlib.import_module("arp_sdk._native")
    native_old = importlib.import_module("open_robot_sdk._native")
    assert native_old is native_new
    assert open_robot_sdk._native is arp_sdk._native
