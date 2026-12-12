#!/usr/bin/env python3
# SPDX-License-Identifier: Apache-2.0
"""Verify that docs/sdk-api-reference.md covers 100% of Python and Rust public SDK APIs.

Checks:
  1. Every public symbol in Python (`arp_sdk` and `open_robot_sdk` shim) appears
     in `docs/sdk-api-reference.md`.
  2. Every public item (`pub struct`, `pub enum`, `pub trait`, `pub type`,
     `pub const`, `pub fn`, `pub async fn`) in Rust `robot-model` and
     `robot-client` appears in `docs/sdk-api-reference.md`.
  3. Every relative Markdown link in `docs/sdk-api-reference.md` resolves to an
     existing file in the repository.

Exits 0 on 100% coverage and zero broken links; exits 1 listing every gap.
"""

from __future__ import annotations

import ast
import pathlib
import re
import sys


REPO_ROOT = pathlib.Path(__file__).resolve().parents[2]
DOC_PATH = REPO_ROOT / "docs" / "sdk-api-reference.md"
PY_PKG = REPO_ROOT / "packages" / "arp-sdk" / "arp_sdk"
RUST_CRATES = REPO_ROOT / "packages" / "arp-sdk" / "rust" / "crates"


def extract_all_names(path: pathlib.Path) -> set[str]:
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    names: set[str] = set()
    for node in tree.body:
        if isinstance(node, (ast.Assign, ast.AugAssign)):
            targets = node.targets if isinstance(node, ast.Assign) else [node.target]
            if any(isinstance(t, ast.Name) and t.id == "__all__" for t in targets):
                if isinstance(node.value, (ast.List, ast.Tuple)):
                    for elt in node.value.elts:
                        if isinstance(elt, ast.Constant) and isinstance(elt.value, str):
                            names.add(elt.value)
    return names


def extract_python_public_symbols() -> dict[str, set[str]]:
    symbols: dict[str, set[str]] = {}

    # 1. Explicit __all__ exports
    for rel in (
        "__init__.py",
        "transports.py",
        "testing.py",
        "fleet/__init__.py",
        "discovery/__init__.py",
    ):
        p = PY_PKG / rel
        symbols[f"python:{rel}"] = extract_all_names(p)

    # 2. Client & AsyncClient methods from client.pyi
    client_tree = ast.parse((PY_PKG / "client.pyi").read_text(encoding="utf-8"))
    client_syms: set[str] = set()
    for node in client_tree.body:
        if isinstance(node, ast.ClassDef) and not node.name.startswith("_"):
            client_syms.add(node.name)
            for item in node.body:
                if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)) and not item.name.startswith("_"):
                    client_syms.add(item.name)
    symbols["python:client.pyi"] = client_syms

    # 3. Public classes & functions in handles, errors, transport, _native.pyi, discovery submodules
    for rel in (
        "handles.py",
        "errors.py",
        "transport.py",
        "_native.pyi",
        "discovery/descriptors.py",
        "discovery/keys.py",
        "discovery/announcer.py",
        "discovery/browser.py",
    ):
        tree = ast.parse((PY_PKG / rel).read_text(encoding="utf-8"))
        found: set[str] = set()
        for node in tree.body:
            if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
                if not node.name.startswith("_"):
                    found.add(node.name)
        symbols[f"python:{rel}"] = found

    # 4. Compatibility shim package name
    symbols["python:compat_shim"] = {"open_robot_sdk"}
    return symbols


def extract_rust_public_symbols() -> dict[str, set[str]]:
    symbols: dict[str, set[str]] = {}
    top_re = re.compile(r"^pub\s+(?:async\s+)?(?:struct|enum|trait|type|const|fn)\s+([A-Za-z_][A-Za-z0-9_]*)\b")
    method_re = re.compile(r"^\s{4}pub\s+(?:async\s+)?fn\s+([A-Za-z_][A-Za-z0-9_]*)\b")

    for crate in ("robot-model", "robot-client"):
        src_dir = RUST_CRATES / crate / "src"
        for rs_file in sorted(src_dir.rglob("*.rs")):
            rel = rs_file.relative_to(RUST_CRATES)
            found: set[str] = set()
            for line in rs_file.read_text(encoding="utf-8").splitlines():
                m1 = top_re.match(line)
                if m1:
                    found.add(m1.group(1))
                    continue
                m2 = method_re.match(line)
                if m2:
                    found.add(m2.group(1))
            if found:
                symbols[f"rust:{rel}"] = found
    return symbols


def check_relative_links(doc_path: pathlib.Path, content: str) -> list[str]:
    broken: list[str] = []
    # Strip fenced code blocks so code examples are not mistaken for markdown links
    no_code = re.sub(r"```.*?```", "", content, flags=re.DOTALL)
    for m in re.finditer(r"\[[^\]]+\]\(([^)]+)\)", no_code):
        href = m.group(1).strip()
        if not href or href.startswith(("#", "http://", "https://", "mailto:")):
            continue
        target_rel = href.split("#", 1)[0]
        if not target_rel:
            continue
        resolved = (doc_path.parent / target_rel).resolve()
        if not resolved.exists():
            broken.append(f"{href} -> {resolved}")
    return broken


def main() -> int:
    if not DOC_PATH.is_file():
        print(f"ERROR: missing API reference document: {DOC_PATH}", file=sys.stderr)
        return 1

    doc_text = DOC_PATH.read_text(encoding="utf-8")
    all_groups = {}
    all_groups.update(extract_python_public_symbols())
    all_groups.update(extract_rust_public_symbols())

    missing: list[str] = []
    total_checked = 0
    for group, names in sorted(all_groups.items()):
        for name in sorted(names):
            total_checked += 1
            if not re.search(rf"\b{re.escape(name)}\b", doc_text):
                missing.append(f"{group} :: {name}")

    broken_links = check_relative_links(DOC_PATH, doc_text)

    if missing or broken_links:
        if missing:
            print(f"MISSING public symbols in {DOC_PATH.relative_to(REPO_ROOT)} ({len(missing)}):", file=sys.stderr)
            for item in missing:
                print(f"  - {item}", file=sys.stderr)
        if broken_links:
            print(f"BROKEN relative links in {DOC_PATH.relative_to(REPO_ROOT)} ({len(broken_links)}):", file=sys.stderr)
            for link in broken_links:
                print(f"  - {link}", file=sys.stderr)
        return 1

    py_count = sum(len(v) for k, v in all_groups.items() if k.startswith("python:"))
    rs_count = sum(len(v) for k, v in all_groups.items() if k.startswith("rust:"))
    print(
        f"OK: {DOC_PATH.relative_to(REPO_ROOT)} covers 100% of public API symbols "
        f"(Python: {py_count} checks, Rust: {rs_count} checks, total: {total_checked}) "
        f"with 0 broken relative links."
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
