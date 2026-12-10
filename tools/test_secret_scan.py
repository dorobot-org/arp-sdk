"""Tests for the public-IP rule of tools/secret-scan.py.

Run: python -m unittest discover -s tools -p test_secret_scan.py

Each case builds a throwaway git repository, because the scanner reads every
blob reachable from any ref, not the working tree.
"""
import importlib.util
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

SCANNER = Path(__file__).resolve().with_name("secret-scan.py")
_spec = importlib.util.spec_from_file_location("secret_scan", SCANNER)
secret_scan = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(secret_scan)

# Two real public addresses (well-known public DNS resolvers), assembled at runtime:
# written out literally, they would make this file itself fail the scan of history.
PUBLIC_A = ".".join(["8"] * 4)
PUBLIC_B = ".".join(["1"] * 4)


def git(repo, *args):
    subprocess.run(["git", "-C", repo, "-c", "user.name=test", "-c", "user.email=test@example.invalid",
                    "-c", "commit.gpgsign=false", *args], check=True, capture_output=True)


class Repo:
    def __init__(self, case):
        directory = tempfile.TemporaryDirectory(prefix="secret-scan-test-")
        case.addCleanup(directory.cleanup)
        self.path = directory.name
        git(self.path, "init", "-q")

    def commit(self, files):
        for name, text in files.items():
            path = Path(self.path, name)
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_text(text, encoding="utf-8")
        git(self.path, "add", "-A")
        git(self.path, "commit", "-q", "-m", "change")
        return self

    def public_ips(self):
        _findings, ips, _count = secret_scan.scan(self.path)
        return set(ips)


class PublicIpRule(unittest.TestCase):
    def ips_in(self, text, path="docs/spec.md"):
        return Repo(self).commit({path: text}).public_ips()

    def test_clause_numbers_after_a_section_sign_pass(self):
        # The lines that tripped CI, from the 2026-12-01/02 design specs.
        text = ("§5.4.1.1.1.4 位于本体操作系统建设章节；§5.5.1.1.8.1 位于本体中间件开发工具章节。\n"
                "| §5.4.1.1.1.4(1)：异构中间件 API 适配 | 48/46 |\n"
                "| §5.6.3.2(2)：本体适配量化要求 | 95/93 |\n")
        self.assertEqual(self.ips_in(text), set())

    def test_a_dotted_quad_inside_a_longer_dotted_number_passes(self):
        self.assertEqual(self.ips_in("clause 5.4.1.1.1.4, version 8.8.8.8.1 and 1.8.8.8.8\n"), set())

    def test_a_real_public_address_is_still_refused(self):
        for text, ip in [(f"dns {PUBLIC_A}\n", PUBLIC_A),
                         (f"({PUBLIC_A})", PUBLIC_A),
                         (f"the resolver is {PUBLIC_A}.\n", PUBLIC_A),
                         (f"{PUBLIC_A}:53", PUBLIC_A),
                         (f"http://{PUBLIC_B}/x", PUBLIC_B),
                         (f"§ {PUBLIC_A}", PUBLIC_A),
                         (f"host={PUBLIC_B};", PUBLIC_B)]:
            with self.subTest(text=text):
                self.assertEqual(self.ips_in(text), {ip})

    def test_a_real_public_address_in_code_is_refused(self):
        self.assertEqual(self.ips_in(f"SERVER = '{PUBLIC_A}'\n", path="services/x/config.py"), {PUBLIC_A})

    def test_private_and_loopback_addresses_stay_allowed(self):
        self.assertEqual(self.ips_in("host 192.168.0.10, local 127.0.0.1, lan 10.0.0.5\n"), set())

    def test_a_public_address_removed_from_the_tree_is_still_found_in_history(self):
        repo = Repo(self).commit({"notes.md": f"server {PUBLIC_A}\n"})
        repo.commit({"notes.md": "§5.4.1.1.1.4\n"})
        self.assertEqual(repo.public_ips(), {PUBLIC_A})

    def test_the_command_exits_nonzero_only_for_a_real_address(self):
        repo = Repo(self).commit({"docs/a.md": "§5.4.1.1.1.4 and 5.5.1.1.8.1\n"})
        clean = subprocess.run([sys.executable, str(SCANNER), repo.path], capture_output=True, text=True)
        self.assertEqual((clean.returncode, "clean" in clean.stdout), (0, True), clean.stdout)
        repo.commit({"docs/b.md": f"server {PUBLIC_A}\n"})
        leak = subprocess.run([sys.executable, str(SCANNER), repo.path], capture_output=True, text=True)
        self.assertEqual(leak.returncode, 1, leak.stdout)
        self.assertIn(f"FAIL public-ip {PUBLIC_A}", leak.stdout)
        self.assertEqual(leak.stdout.count("FAIL public-ip"), 1, leak.stdout)


if __name__ == "__main__":
    unittest.main()
