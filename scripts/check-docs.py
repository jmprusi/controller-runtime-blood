#!/usr/bin/env python3
"""Check repository-relative Markdown links, fragments and documented Make targets."""
import argparse
from functools import lru_cache
from pathlib import Path
import re
import sys
from urllib.parse import unquote

ROOT = Path(__file__).resolve().parents[1]
PROJECT = "https://github.com/jmprusi/controller-runtime-blood/blob/main/"
LINK = re.compile(r"\]\(([^)\s]+)\)")
HEAD = re.compile(r"^#{1,6}\s+(.+)$")
TARGET = re.compile(r"^([a-z][a-z0-9-]*(?: [a-z][a-z0-9-]*)*):", re.MULTILINE)


def prose(path):
    inside = False
    for number, line in enumerate(path.read_text().splitlines(), 1):
        if line.startswith(("```", "~~~")):
            inside = not inside
        elif not inside:
            yield number, line
    if inside:
        raise ValueError(f"{path.relative_to(ROOT)} has an unterminated code block")


@lru_cache(maxsize=None)
def anchors(path):
    slugs = set()
    for _, line in prose(path):
        match = HEAD.match(line)
        if match:
            name = re.sub(r"[^\w -]", "", match[1].lower().strip()).replace(" ", "-")
            suffix = 0
            slug = name
            while slug in slugs:
                suffix += 1
                slug = f"{name}-{suffix}"
            slugs.add(slug)
    return slugs


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--workspace", type=Path, help="check the exported application and package guides")
    workspace = parser.parse_args().workspace
    root = workspace.resolve() if workspace else ROOT
    folders = ("pkg", "app") if workspace else ("docs", "pkg", "examples", "cmd", "scripts", "benchmarks", "test")
    files = sorted(root.glob("*.md"))
    for d in folders:
        files.extend(sorted((root / d).rglob("*.md")))
    if not (root / "README.md").is_file():
        sys.exit(f"missing README.md in {root}")
    targets = {word for row in TARGET.findall((ROOT / "Makefile").read_text()) for word in row.split()}
    count, errors = 0, []
    for doc in files:
        for line_num, line in prose(doc):
            where = f"{doc.relative_to(root)}:{line_num}"
            for ref in LINK.findall(line):
                # Distributed packages link to the public source for files
                # outside the SDK. Resolve those links locally even offline.
                if ref.startswith(PROJECT):
                    base = boundary = ROOT
                    local = ref[len(PROJECT):]
                elif ref.startswith(("https://", "http://", "mailto:")):
                    continue
                else:
                    base, boundary, local = doc.parent, root, ref
                count += 1
                path, _, fragment = unquote(local).partition("#")
                dest = (base / path).resolve() if path else doc
                if not dest.is_relative_to(boundary) or not dest.exists():
                    errors.append(f"{where} missing {ref}")
                elif fragment and dest.suffix == ".md" and fragment not in anchors(dest):
                    errors.append(f"{where} missing heading {ref}")
            for target in re.findall(r"`make ([a-z][a-z0-9-]*)", line):
                if target not in targets:
                    errors.append(f"{where} unknown target {target}")
    if errors:
        sys.exit("\n".join(errors))
    print(f"Checked {count} local links in {len(files)} Markdown files and documented Make targets")


if __name__ == "__main__":
    main()
