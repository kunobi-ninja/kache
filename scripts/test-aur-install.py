#!/usr/bin/env python3
"""Check package installation, shim names, and Debian shim cleanup."""

import os
from pathlib import Path
import re
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
SHIM_MARKER = ".kache-shims"
ENGINE = """#!/bin/sh
if [ "$1" = completions ]; then
  printf 'completion:%s\\n' "$2"
else
  printf 'package fixture\\n'
fi
"""
FRONTEND = """#!/bin/sh
exec "$(dirname "$0")/kache-engine" "$@"
"""


def shim_names():
    source = (ROOT / "crates/kache-shims/src/farm.rs").read_text()
    body = re.search(r"pub const SHIM_NAMES: &\[&str\] = &\[(.*?)\];", source, re.S)
    if body is None:
        raise AssertionError("Cannot find SHIM_NAMES in the shim farm source")
    return re.findall(r'"([^"]+)"', body.group(1))


class AurInstallationTests(unittest.TestCase):
    def install(self, package, companion, launchers=False):
        with tempfile.TemporaryDirectory(prefix="kache aur ") as directory:
            root = Path(directory)
            source = root / "source"
            destination = root / "installed"
            work = source / "kache" if package == "kache-git" else source
            binaries = work / "target/release" if package == "kache-git" else work
            binaries.mkdir(parents=True)
            (work / "LICENSE").write_text("fixture license\n")
            frontend = binaries / "kache"
            frontend.write_text(FRONTEND if companion else ENGINE)
            frontend.chmod(0o755)
            if companion:
                engine = binaries / "kache-engine"
                engine.write_text(ENGINE)
                engine.chmod(0o755)
            if launchers or package == "kache-git":
                for name in ["kache-clang-cl", "kache-cl"]:
                    launcher = binaries / name
                    launcher.write_text(ENGINE)
                    launcher.chmod(0o755)
            environment = dict(os.environ, srcdir=str(source), pkgdir=str(destination))
            subprocess.run(
                ["bash", "-euc", 'source "$1"; package', "package-test",
                 str(ROOT / "packaging/aur" / package / "PKGBUILD")],
                env=environment,
                check=True,
                capture_output=True,
                text=True,
            )
            installed = destination / "usr/bin"
            expected = {"kache", "kache-engine"} if companion else {"kache"}
            if launchers or package == "kache-git":
                expected.update(["kache-clang-cl", "kache-cl"])
            self.assertEqual({file.name for file in installed.iterdir()}, expected)
            result = subprocess.run(
                [str(installed / "kache"), "--version"],
                check=True,
                capture_output=True,
                text=True,
            )
            self.assertEqual(result.stdout, "package fixture\n")
            for name in expected - {"kache", "kache-engine"}:
                result = subprocess.run([str(installed / name), "--version"], check=True, capture_output=True, text=True)
                self.assertEqual(result.stdout, "package fixture\n")
            for shell, relative in [
                ("bash", "bash-completion/completions/kache"),
                ("zsh", "zsh/site-functions/_kache"),
                ("fish", "fish/vendor_completions.d/kache.fish"),
                ("elvish", "elvish/lib/kache.elv"),
            ]:
                self.assertEqual(
                    (destination / "usr/share" / relative).read_text(),
                    f"completion:{shell}\n",
                )
            farm = destination / "usr/lib/kache"
            self.assertTrue((farm / SHIM_MARKER).is_file())
            self.assertEqual(
                {
                    entry.name: entry.readlink()
                    for entry in farm.iterdir()
                    if entry.name != SHIM_MARKER
                },
                {name: Path("/usr/bin/kache") for name in shim_names()},
            )

    def test_legacy_archives_install_and_run(self):
        for package in ["kache-bin", "kache-git"]:
            with self.subTest(package=package):
                self.install(package, companion=False)

    def test_companion_archives_install_and_run(self):
        for package in ["kache-bin", "kache-git"]:
            with self.subTest(package=package):
                self.install(package, companion=True)

    def test_native_launcher_archives_install_every_entry_point(self):
        for package in ["kache-bin", "kache-git"]:
            with self.subTest(package=package):
                self.install(package, companion=True, launchers=True)


class ShimFarmPackagingTests(unittest.TestCase):
    def test_nix_farm_links_every_canonical_name(self):
        source = (ROOT / "packaging/nix/package.nix").read_text()
        loop = re.search(r"for name in ([^;]+); do\s+ln -s \$out/bin/kache", source)
        self.assertIsNotNone(loop, "Nix must link the packaged shim farm")
        self.assertCountEqual(loop.group(1).split(), shim_names())

    def test_debian_prerm_removes_the_farm_postinst_creates(self):
        # postinst runs `kache init --shims --canonical-only`.
        with tempfile.TemporaryDirectory(prefix="kache-prerm-") as directory:
            farm = Path(directory) / "shims"
            farm.mkdir()
            for name in shim_names():
                (farm / name).symlink_to("/usr/bin/kache")
            (farm / SHIM_MARKER).touch()
            script = (ROOT / "packaging/debian/prerm").read_text()
            subprocess.run(
                ["sh", "-c", script.replace("/usr/lib/kache", str(farm)), "prerm", "remove"],
                check=True,
                capture_output=True,
                text=True,
            )
            self.assertFalse(farm.exists())


if __name__ == "__main__":
    unittest.main()
