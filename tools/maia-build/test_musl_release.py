"""Checks for the opt-in ARM64 static release build."""

import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import musl_release as build


class MuslRelease(unittest.TestCase):
    def test_unverified_source_is_rejected_before_unpack(self):
        with self.assertRaisesRegex(ValueError, "SHA-256"):
            build.verify_source(b"unexpected archive")
        with patch.object(build, "SHA256", hashlib.sha256(b"archive").hexdigest()):
            build.verify_source(b"archive")

    def test_requires_selected_resolver_and_no_other_libc(self):
        selected = Path("/tmp/test release/native/libc.a")
        clock = f"    1 2 3 4   {selected}(clock_gettime.lo):(.text.__clock_gettime)"
        resolver = f"    1 2 3 4   {selected}(vdso.lo):(.text.__vdsosym)"
        build.verify_map(clock + "\n" + resolver, selected)
        for bad in (
            "",
            clock,
            clock + "\n" + resolver.replace(".text.", ".data."),
            clock.replace(".text.", ".rodata.") + "\n" + resolver,
            resolver,
            clock + "\n" + resolver.replace("/tmp", "/other/tmp"),
            clock + "\n" + resolver + "\n    1 2 3 4   /other/libc.a(read.lo):(.text.read)",
        ):
            with self.subTest(bad=bad), self.assertRaises(ValueError):
                build.verify_map(bad, selected)

    def test_patches_are_verified_in_order_before_use(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            inputs = [b"first", b"second"]
            checks = {str(i): hashlib.sha256(v).hexdigest() for i, v in enumerate(inputs)}
            with patch.object(build, "PATCHES", checks):
                with self.assertRaises(FileNotFoundError):
                    build.read_patches(root)
                (root / "1").write_bytes(inputs[1])
                (root / "0").write_bytes(inputs[0])
                self.assertEqual(build.read_patches(root), inputs)
                (root / "1").write_bytes(b"changed")
                with self.assertRaisesRegex(ValueError, "SHA-256"):
                    build.read_patches(root)

    def test_rejects_unstructured_map(self):
        self.assertEqual(build.TARGET, "aarch64-unknown-linux-musl")
        self.assertRaises(ValueError, build.verify_map, "libc.a(vdso.lo)", Path("libc.a"))


if __name__ == "__main__":
    unittest.main()
