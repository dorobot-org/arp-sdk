"""Backwards-compatibility shim: ``open_robot_sdk`` aliases ``arp_sdk``.

New code should import from ``arp_sdk``. This shim keeps existing callers
importing ``open_robot_sdk`` (including nested submodules and ``_native``)
working with identical module and class identity (``open_robot_sdk.errors.SdkError
is arp_sdk.errors.SdkError``).
"""

from __future__ import annotations

import importlib
import importlib.abc
import importlib.machinery
import importlib.util
import sys
from types import ModuleType

import arp_sdk as _arp_sdk

_PREFIX = "open_robot_sdk."


class _ArpSdkAliasLoader(importlib.abc.Loader):
    def __init__(self, target_name: str) -> None:
        self._target_name = target_name

    def create_module(self, spec: importlib.machinery.ModuleSpec) -> ModuleType:
        target = importlib.import_module(self._target_name)
        sys.modules[spec.name] = target
        return target

    def exec_module(self, module: ModuleType) -> None:
        # Target module was already executed by importlib.import_module().
        pass


class _ArpSdkAliasFinder(importlib.abc.MetaPathFinder):
    def find_spec(self, fullname: str, path=None, target=None):
        if not fullname.startswith(_PREFIX):
            return None
        target_name = "arp_sdk." + fullname[len(_PREFIX):]
        target_spec = importlib.util.find_spec(target_name)
        if target_spec is None:
            return None
        is_pkg = target_spec.submodule_search_locations is not None
        spec = importlib.machinery.ModuleSpec(
            fullname,
            _ArpSdkAliasLoader(target_name),
            is_package=is_pkg,
        )
        if is_pkg:
            spec.submodule_search_locations = []
        return spec


if not any(isinstance(f, _ArpSdkAliasFinder) for f in sys.meta_path):
    sys.meta_path.insert(0, _ArpSdkAliasFinder())

# Prevent standard PathFinder from loading duplicate copies alongside this shim.
__path__: list[str] = []
__all__ = list(_arp_sdk.__all__)


def __getattr__(name: str):
    if hasattr(_arp_sdk, name):
        return getattr(_arp_sdk, name)
    # Support attribute access to submodules (e.g., open_robot_sdk.errors).
    try:
        mod = importlib.import_module(f"arp_sdk.{name}")
    except ModuleNotFoundError as exc:
        if exc.name == f"arp_sdk.{name}":
            raise AttributeError(f"module 'open_robot_sdk' has no attribute {name!r}") from None
        raise
    sys.modules[f"open_robot_sdk.{name}"] = mod
    globals()[name] = mod
    return mod


def __dir__() -> list[str]:
    return sorted(set(dir(_arp_sdk)) | set(globals()))


for _name in _arp_sdk.__all__:
    globals()[_name] = getattr(_arp_sdk, _name)
