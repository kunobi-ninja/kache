#!/usr/bin/env python3
"""Check commit selection, compiled-unit parsing and the extra-compile verdict."""

import json
import subprocess
import tempfile
import unittest
from pathlib import Path

from bench import target_growth
from bench.target_growth import Step


def artifact(package, name, fresh, kind="lib"):
    return json.dumps(
        {
            "reason": "compiler-artifact",
            "package_id": package,
            "target": {"kind": [kind], "name": name},
            "fresh": fresh,
        }
    )


class CompiledUnits(unittest.TestCase):
    def test_only_units_cargo_did_not_find_fresh_count(self):
        stream = "\n".join(
            [
                artifact("itoa 1.0.11", "itoa", fresh=True),
                artifact("demo 0.1.0", "demo", fresh=False),
                artifact("demo 0.1.0", "demo", fresh=False, kind="bin"),
                '{"reason":"build-finished","success":true}',
                "not json",
            ]
        )
        self.assertEqual(
            target_growth.compiled_units(stream),
            ["demo 0.1.0 bin:demo", "demo 0.1.0 lib:demo"],
        )


class PortablePackage(unittest.TestCase):
    def test_a_path_package_loses_its_checkout_path(self):
        self.assertEqual(
            target_growth.portable_package("path+file:///w/plain#fd-find@10.5.0"),
            target_growth.portable_package("path+file:///w/kache#fd-find@10.5.0"),
        )
        registry = "registry+https://github.com/rust-lang/crates.io-index#itoa@1.0.11"
        self.assertEqual(target_growth.portable_package(registry), registry)


class Summary(unittest.TestCase):
    def step(self, commit, arm, compiled, size):
        return Step(commit, arm, 0, 1.0, size, 0, 0, compiled)

    def test_a_unit_only_the_kache_side_compiled_is_reported(self):
        steps = [
            self.step("a", "plain", ["x"], 100),
            self.step("a", "kache", ["x"], 90),
            self.step("b", "plain", ["y"], 300),
            self.step("b", "kache", ["y", "z"], 120),
        ]
        summary = target_growth.summarize(steps)
        self.assertEqual(summary["extra_compiles"], {"b": ["z"]})
        self.assertEqual(summary["plain"], {"final_kib": 300, "peak_kib": 300})
        self.assertEqual(summary["kache"], {"final_kib": 120, "peak_kib": 120})


class SelectCommits(unittest.TestCase):
    def test_lockfile_commits_come_oldest_first(self):
        with tempfile.TemporaryDirectory() as tmp:
            repo = Path(tmp)

            def git(*args):
                return subprocess.run(
                    ["git", "-c", "user.name=t", "-c", "user.email=t@example.com", *args],
                    cwd=repo,
                    check=True,
                    capture_output=True,
                    text=True,
                ).stdout.strip()

            git("init", "--quiet")
            shas = []
            for index, files in enumerate([["Cargo.lock"], ["src.rs"], ["Cargo.lock"]]):
                for name in files:
                    (repo / name).write_text(str(index))
                git("add", ".")
                git("commit", "--quiet", "--no-gpg-sign", "-m", str(index))
                shas.append(git("rev-parse", "HEAD"))
            self.assertEqual(
                target_growth.select_commits(repo, 5, "lockfile"), [shas[0], shas[2]]
            )
            self.assertEqual(target_growth.select_commits(repo, 2, "all"), shas[1:])


class Isolation(unittest.TestCase):
    def test_kache_state_stays_under_the_work_directory(self):
        with tempfile.TemporaryDirectory() as tmp:
            work = Path(tmp)
            env = target_growth.kache_env({"PATH": "/bin"}, work, Path("/k"))
            for key in ("KACHE_CONFIG", "KACHE_CACHE_DIR", "KACHE_RUNTIME_DIR", "KACHE_SOCKET_PATH"):
                self.assertTrue(env[key].startswith(str(work)), key)
            self.assertEqual(env["RUSTC_WRAPPER"], "/k")
            self.assertEqual(target_growth.plain_env({})["CARGO_BUILD_RUSTC_WRAPPER"], "")


if __name__ == "__main__":
    unittest.main()
