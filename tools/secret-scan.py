#!/usr/bin/env python3
"""Secret-scan gate for the migration (see the meta-repo migration design §7).

Scans every blob reachable from all refs, not just the working tree, because a
path filter that leaked once leaked into history.

Documentation is exempt from the *pattern-name* classes only: a design document
that names `access_key` as something to search for is not a credential. It is
never exempt from real material -- a private key or a live endpoint in prose is
a leak like any other.
"""
import ipaddress
import re
import subprocess
import sys
from collections import defaultdict

# Classes that describe real material. No path is ever exempt from these.
HARD = {
    "private-key": re.compile(rb"BEGIN (?:RSA |EC |OPENSSH |DSA )?PRIVATE KEY"),
}
# Classes that can legitimately be *named* in prose. Docs are exempt.
SOFT = {
    "cloud-creds":  re.compile(rb"(access_key|secret_key|aws_secret)\s*[=:]\s*['\"]", re.I),
    "broker-creds": re.compile(rb"(tb_token|mqtt_password)\s*[=:]\s*['\"]", re.I),
    "ks3-cloud":    re.compile(rb"AKID|get_ks3_sts", re.I),
}
PATH_FAIL = re.compile(r"(^|/)\.env($|\.)|\.(pem|key|crt|p12|pfx)$")
# A dotted quad, unless it is part of a longer dotted number (a digit and a dot
# right before it, or a dot and a digit right after it, as in clause 5.4.1.1.1.4)
# or a clause number right after a section sign (UTF-8 "§", as in §5.6.3.2).
# A sentence-ending dot or a space after "§" exempts nothing.
IPV4 = re.compile(rb"\b(?<!\d\.)(?<!\xc2\xa7)\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b(?!\.\d)")
DOC = re.compile(r"(^|/)docs/|\.md$")
# This file defines the patterns, so it necessarily contains them.
SELF = "tools/secret-scan.py"


def is_public_ip(text):
    try:
        ip = ipaddress.ip_address(text.decode())
    except ValueError:
        return False
    return ip.is_global


def scan(repo):
    objects = subprocess.run(["git", "-C", repo, "rev-list", "--objects", "--all"],
                             capture_output=True, text=True, check=True).stdout
    entries = [l.split(" ", 1) for l in objects.splitlines() if " " in l]
    meta = subprocess.run(["git", "-C", repo, "cat-file", "--batch-check",
                           "--batch-all-objects", "--unordered"],
                          capture_output=True, text=True, check=True).stdout
    blobs = {l.split()[0] for l in meta.splitlines() if l.split()[1] == "blob"}

    findings, ips = defaultdict(set), defaultdict(set)
    for sha, path in entries:
        if PATH_FAIL.search(path):
            findings["forbidden-path"].add(path)
        if sha not in blobs:
            continue
        data = subprocess.run(["git", "-C", repo, "cat-file", "blob", sha],
                              capture_output=True).stdout
        for name, rx in HARD.items():
            if rx.search(data):
                findings[name].add(path)
        if not DOC.search(path) and path != SELF:
            for name, rx in SOFT.items():
                if rx.search(data):
                    findings[name].add(path)
        for m in IPV4.finditer(data):
            if is_public_ip(m.group(0)):
                ips[m.group(0).decode()].add(path)
    return findings, ips, len(entries)


def main(repos):
    failed = False
    for repo in repos:
        findings, ips, nobj = scan(repo)
        print(f"\n{repo}\n  objects scanned: {nobj}")
        for name, paths in sorted(findings.items()):
            failed = True
            print(f"  FAIL {name}: {len(paths)} path(s)")
            for p in sorted(paths)[:8]:
                print(f"       {p}")
        # A public IP is a leak wherever it appears, documentation included.
        for ip, paths in sorted(ips.items()):
            failed = True
            print(f"  FAIL public-ip {ip}: {len(paths)} path(s)")
            for p in sorted(paths)[:8]:
                print(f"       {p}")
        if not findings and not ips:
            print("  clean")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:] or ["."]))
