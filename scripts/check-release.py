#!/usr/bin/env python3
"""Compare a release archive directly with the Git index, without extracting it."""
import hashlib
import os
from pathlib import Path
import subprocess
import tarfile

ROOT = Path(__file__).resolve().parents[1]
NAME = "controller-runtime-blood-source"


def compare(entries, tar):
    staged = {}
    for entry in entries.rstrip(b"\0").split(b"\0"):
        if not entry:
            raise ValueError("missing Git index")
        header, path = entry.split(b"\t", 1)
        mode, digest, stage = header.split()
        if stage != b"0" or mode not in (b"100644", b"100755") or len(digest) not in (40, 64):
            raise ValueError(f"unmerged or unsupported index entry {os.fsdecode(path)!r}")
        staged[os.fsdecode(path)] = (int(mode[-3:], 8), digest.decode("ascii"))

    seen = set()
    for member in tar:
        root, _, path = member.name.partition("/")
        if root != NAME or not member.isfile() or path not in staged:
            raise ValueError(f"unexpected archive entry {member.name!r}")
        if path in seen:
            raise ValueError(f"duplicate archive entry {path!r}")
        seen.add(path)
        mode, digest = staged[path]
        if member.mode != mode:
            raise ValueError(f"mode differs from Git index for {path!r}")
        # A Git blob ID includes the object type and byte length. Verify
        # the staged bytes even when local permissions or filters differ.
        algorithm = "sha1" if len(digest) == 40 else "sha256"
        actual = hashlib.new(algorithm, f"blob {member.size}\0".encode("ascii"))
        with tar.extractfile(member) as data:
            for chunk in iter(lambda: data.read(128 * 1024), b""):
                actual.update(chunk)
        if actual.hexdigest() != digest:
            raise ValueError(f"content differs from Git index for {path!r}")
    missing = staged.keys() - seen
    if missing:
        raise ValueError(f"missing {len(missing)} staged files, including {min(missing)!r}")
    return len(seen)


def main():
    top = subprocess.check_output(["git", "rev-parse", "--show-toplevel"], cwd=ROOT)
    if Path(os.fsdecode(top.rstrip(b"\n"))).resolve() != ROOT:
        raise ValueError("run this check from the project checkout")
    entries = subprocess.check_output(["git", "ls-files", "--stage", "-z"], cwd=ROOT)
    with tarfile.open(ROOT / "dist" / f"{NAME}.tar.gz", "r|gz") as tar:
        count = compare(entries, tar)
    print(f"Source archive matches all {count} staged files and modes")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, tarfile.TarError, subprocess.CalledProcessError) as err:
        raise SystemExit(f"Release check failed. {err}") from err
