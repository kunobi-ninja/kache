#!/usr/bin/env python3
"""Every packaged shim farm installs and removes the names kache links."""

from pathlib import Path
import re
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[1]
MARKER = ".kache-shims"


def shim_names():
    """kache_shims::farm::SHIM_NAMES, read from its source."""
    source = (ROOT / "crates/kache-shims/src/farm.rs").read_text()
    body = re.search(r"pub const SHIM_NAMES: &\[&str\] = &\[(.*?)\];", source, re.S)
    return re.findall(r'"([^"]+)"', body.group(1))


def farm_loop(path, target):
    """Names in the packaging loop that links each farm entry to `target`."""
    text = (ROOT / path).read_text()
    loops = re.findall(r"for name in ([^;]+); do\s+ln -s " + re.escape(target), text)
    if len(loops) != 1:
        raise AssertionError(f"{path}: expected one farm loop, found {len(loops)}")
    return loops[0].split()


class ShimFarmPackagingTests(unittest.TestCase):
    def test_package_farms_link_every_canonical_name(self):
        for path, target in [
            ("packaging/aur/kache-bin/PKGBUILD", "/usr/bin/kache"),
            ("packaging/aur/kache-git/PKGBUILD", "/usr/bin/kache"),
            ("packaging/nix/package.nix", "$out/bin/kache"),
        ]:
            with self.subTest(path=path):
                self.assertEqual(farm_loop(path, target), shim_names())

    def test_debian_prerm_removes_the_farm_postinst_creates(self):
        # postinst runs `kache init --shims /usr/lib/kache --canonical-only`,
        # which links every SHIM_NAMES entry and writes the marker.
        with tempfile.TemporaryDirectory(prefix="kache-prerm-") as directory:
            farm = Path(directory) / "usr/lib/kache"
            farm.mkdir(parents=True)
            for name in shim_names():
                (farm / name).symlink_to("/usr/bin/kache")
            (farm / MARKER).touch()
            script = (ROOT / "packaging/debian/prerm").read_text()
            subprocess.run(
                ["sh", "-c", script.replace("/usr/lib/kache", str(farm)), "prerm", "remove"],
                check=True,
                capture_output=True,
                text=True,
            )
            left = sorted(entry.name for entry in farm.iterdir()) if farm.exists() else []
            self.assertEqual(left, [])


if __name__ == "__main__":
    unittest.main()
