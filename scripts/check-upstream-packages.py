"""Check the Go import guide against the public packages in the local test module."""

from collections import Counter
import os
from pathlib import Path
import re
import subprocess
import sys


ROOT = Path(__file__).resolve().parents[1]
PREFIX = "sigs.k8s.io/controller-runtime/pkg/"
ROW = re.compile(r"^\| `([^`]+)` \| .+ \| .+ \|$", re.MULTILINE)


def public_packages():
    names = subprocess.check_output(
        ["go", "list", "-mod=readonly", "-find", PREFIX + "..."],
        cwd=ROOT / "test",
        env={**os.environ, "GOPROXY": "off", "GOWORK": "off"},
        text=True,
    )
    packages = {
        name[len(PREFIX):]
        for name in names.splitlines()
        if name.startswith(PREFIX) and "internal" not in name.split("/")
    }
    if not packages:
        sys.exit("No upstream packages found. Populate the test module cache first.")
    return packages


def main():
    packages = public_packages()
    guide = ROOT / "docs" / "upstream-packages.md"
    entries = Counter(ROW.findall(guide.read_text()))
    problems = {
        "Missing": packages - entries.keys(),
        "Obsolete": entries.keys() - packages,
        "Repeated": {name for name, count in entries.items() if count > 1},
    }
    for label, paths in problems.items():
        if paths:
            print(f"{label} in {guide.name}: {', '.join(sorted(paths))}", file=sys.stderr)
    if any(problems.values()):
        return 1
    print(f"Found one porting guide entry for each of {len(packages)} upstream packages.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
