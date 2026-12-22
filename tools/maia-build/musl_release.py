#!/usr/bin/env python3
"""Build an assembled static Linux ARM64 binary with a verified musl archive."""

import argparse
import hashlib
import io
import os
from pathlib import Path
import shutil
import subprocess
import tarfile
import tempfile

TARGET = "aarch64-unknown-linux-musl"
# GitHub codeload archive of ifduyue/musl, tag v1.2.6 (not the release tarball).
SHA256 = "e9db8b70b0cba3db43b27e84ccd8a0c0958b40029a1c36c9f13817b93787b4d6"

# Rust's musl 1.2.6 build applies all three patches in this order.
PATCHES = {
    "musl-cve-2026-6042.diff": "444fa70e52ca158fb7d4bad560637790bbf8f72e80b82fff840dd66fa83091e3",
    "musl-cve-2026-40200.diff": "1ee29f64f9ca8e8ad7c349779d661ff6b52126a27575d3586981357a52c406fb",
    "musl-cve-2026-107891.diff": "0cf0090ab433e8f9ed08ae03a0c93aff557c1d3e347260f62a61a10281f5333b",
}


def read_patches(directory):
    patches = []
    for name, expected in PATCHES.items():
        data = (directory / name).read_bytes()
        if hashlib.sha256(data).hexdigest() != expected:
            raise ValueError(f"{name} SHA-256 mismatch")
        patches.append(data)
    return patches


def verify_source(data):
    if hashlib.sha256(data).hexdigest() != SHA256:
        raise ValueError("musl archive SHA-256 mismatch")


def verify_map(contents, archive):
    # LLD prefixes input sections with VMA, LMA, size and alignment.
    members = set()
    for line in contents.splitlines():
        fields = line.split(maxsplit=4)
        if len(fields) != 5 or "libc.a(" not in fields[4]:
            continue
        section = fields[4]
        if not section.startswith(f"{archive}("):
            raise ValueError(f"unexpected libc input {section}")
        member, _, suffix = section[len(str(archive)) + 1:].partition(")")
        if suffix == ":(.text)" or suffix.startswith(":(.text."):
            members.add(member)
    if not {"clock_gettime.lo", "vdso.lo"} <= members:
        raise ValueError("LLD did not link the selected clock and vDSO resolver")


def environment(llvm):
    env = dict(os.environ, LC_ALL="C")
    if llvm:
        env["PATH"] = str(llvm.resolve()) + os.pathsep + env["PATH"]

    def tool(name):
        path = shutil.which(name, path=env["PATH"])
        if not path:
            raise FileNotFoundError(name)
        return path

    sysroot = subprocess.check_output(["rustc", "--print", "sysroot"], text=True).strip()
    version = subprocess.check_output(["rustc", "-vV"], text=True)
    host = next(line.split()[1] for line in version.splitlines() if line.startswith("host:"))
    linker = Path(sysroot) / "lib/rustlib" / host / "bin/rust-lld"
    env.update(
        CC_aarch64_unknown_linux_musl=tool("clang"),
        AR_aarch64_unknown_linux_musl=tool("llvm-ar"),
        CFLAGS_aarch64_unknown_linux_musl=f"--target={TARGET} -ffreestanding",
        CARGO_TARGET_AARCH64_UNKNOWN_LINUX_MUSL_LINKER=str(linker),
    )
    return env


def build_libc(data, patches, work, env, jobs):
    verify_source(data)
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as source:
        source.extractall(work, filter="data")
    src = work / "musl-1.2.6"
    for patch in patches:
        subprocess.run(["patch", "-p1", "-F0"], input=patch, cwd=src, env=env, check=True)
    subprocess.run(
        ["./configure", "--disable-shared", "--disable-wrapper", f"--target={TARGET}",
         "--disable-warnings", f"--prefix={src / 'build'}", "LIBCC=-lgcc"],
        cwd=src, check=True,
        env=dict(env, CC=f"clang --target={TARGET}", AR="llvm-ar", RANLIB="llvm-ranlib"),
    )
    subprocess.run(
        ["make", "-s", "AR=llvm-ar", "RANLIB=llvm-ranlib", f"-j{jobs}", "lib/libc.a"],
        cwd=src, env=env, check=True,
    )
    # Expose only libc to the linker. Keep the target's original startup files.
    native = work / "native"
    native.mkdir()
    return Path(shutil.copyfile(src / "lib/libc.a", native / "libc.a"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest-path", type=Path, required=True)
    parser.add_argument("--archive", type=Path, required=True)
    parser.add_argument("--patch-dir", type=Path, required=True)
    parser.add_argument("--llvm-bin", type=Path)
    parser.add_argument("--target-dir", type=Path)
    parser.add_argument("--lto", action="store_true",
                        help="compile Release with fat LTO and one codegen unit")
    parser.add_argument("--offline", action="store_true")
    parser.add_argument("--jobs", type=int, default=min(8, os.cpu_count() or 1))
    args = parser.parse_args()
    if args.jobs < 1:
        parser.error("--jobs must be positive")
    manifest = args.manifest_path.resolve(strict=True)
    target = (args.target_dir or manifest.parent / "target/musl-release").resolve()
    env = environment(args.llvm_bin)
    if args.lto:
        env.update(CARGO_PROFILE_RELEASE_LTO="fat", CARGO_PROFILE_RELEASE_CODEGEN_UNITS="1")
    with tempfile.TemporaryDirectory(prefix="maia-musl-") as tmp:
        work = Path(tmp).resolve()
        patches = read_patches(args.patch_dir)
        archive = build_libc(args.archive.read_bytes(), patches, work, env, args.jobs)
        link_map = work / "release.map"
        cmd = ["cargo", "rustc", "--locked", "--release", "--bin", "aeg-maia",
               "--manifest-path", str(manifest),
               "--target", TARGET, "--target-dir", str(target), "--jobs", str(args.jobs)]
        if args.offline:
            cmd.append("--offline")
        subprocess.run(cmd + ["--", "-L", f"native={archive.parent}",
                              f"-Clink-arg=-Map={link_map}"], env=env, check=True)
        verify_map(link_map.read_text(), archive)
        print((target / TARGET / "release/aeg-maia").resolve(strict=True))


if __name__ == "__main__":
    main()
