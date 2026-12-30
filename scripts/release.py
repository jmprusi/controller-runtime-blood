#!/usr/bin/env python3
"""Build reproducible source archives without reading Git metadata or credentials."""
import argparse
import gzip
import hashlib
import io
from pathlib import Path
import tarfile
import tempfile

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "dist"
VERSION = "0.0.25"
NAME = "controller-runtime-blood"
ROOT_FILES = (
    ".gitignore", ".gitattributes", "AGENTS.md", "README.md", "COMPATIBILITY.md",
    "BENCHMARKS.md", "CONTRIBUTING.md", "Makefile",
    "test/go.mod", "test/go.sum", "workspace.blood",
)
TREES = {
    "benchmarks": {".md", ".csv", ".svg"},
    "cmd": {".md", ".blood", ".yaml", ".in"},
    "docs": {".md"},
    "examples": {".md", ".blood", ".yaml"},
    "test": {".go", ".blood", ".md"},
    "pkg": {".md", ".blood"},
    "scripts": {".md", ".blood", ".py", ".sh", ".patch"},
}
IGNORES = (
    "examples/greeting/webhooks/server/.gitignore",
    "examples/greeting/webhooks-mtls/client-auth/.gitignore",
)
DEPENDENCIES = {"tls": "tls-client", "http": "http", "yaml": "yaml", "proto": "proto"}


def regular(path):
    if path.is_symlink() or not path.is_file() or path.resolve() != path:
        raise ValueError(f"expected regular source file {path.relative_to(ROOT)}")
    return path.read_bytes()


def tree(path, extensions, names=()):
    if not path.is_dir() or path.resolve() != path:
        raise ValueError(f"missing or indirect source directory {path.relative_to(ROOT)}")
    for item in sorted(path.rglob("*")):
        relative = item.relative_to(path)
        # Exclude local issuer material, hidden files and build caches.
        # The two webhook .gitignore files are explicitly included above.
        if any(s.startswith(".") or s in {"issued", "__pycache__", "node_modules"} for s in relative.parts):
            continue
        if item.is_symlink():
            raise ValueError(f"unexpected symlink {item.relative_to(ROOT)}")
        if item.is_file() and (item.suffix in extensions or item.name in names):
            yield relative.as_posix(), regular(item)


def notices():
    for name in ("LICENSE", "THIRD_PARTY_NOTICES.md"):
        yield name, regular(ROOT / name)
    if (ROOT / "NOTICE").exists():
        yield "NOTICE", regular(ROOT / "NOTICE")


def source():
    files = {path: regular(ROOT / path) for path in (*ROOT_FILES, *IGNORES)}
    files.update(notices())
    for directory, extensions in TREES.items():
        for path, data in tree(ROOT / directory, extensions):
            files[f"{directory}/{path}"] = data
    return files


def library():
    files = dict(notices())
    files["README.md"] = regular(ROOT / "docs" / "SDK.md")
    files[".gitignore"] = regular(ROOT / ".gitignore") + b"\n# Built by the SDK example\n/minimal\n"
    files["workspace.blood"] = ('''Workspace {
    members: ["app", "pkg", "pkg/ctrl", "pkg/workqueue", "pkg/envtest", "pkg/protobuf", "tls", "http", "yaml", "proto"],
    toolchain: "%s",
}
''' % VERSION).encode()
    for path, name in (("pkg", "pkg"), ("examples/minimal", "app")):
        for relative, data in tree(ROOT / path, {".blood", ".md"}):
            files[f"{name}/{relative}"] = data
    for name, local in DEPENDENCIES.items():
        path = ROOT / ".tools" / f"{local}-{VERSION}"
        for relative, data in tree(path, {".blood"}, ("LICENSE", "README.md", "client.patch")):
            files[f"{name}/{relative}"] = data
        for required in ("LICENSE", "package.blood"):
            if not files.get(f"{name}/{required}"):
                raise ValueError(f"missing {name}/{required}, run make setup-blood")
    for upstream, local in (("client.patch", "tls.patch"), ("client_auth.blood", "client_auth.blood"),
                            ("server_auth.blood", "server_auth.blood"),
                            ("client_issuer.blood", "client_issuer.blood")):
        if files.get("tls/" + upstream) != regular(ROOT / "scripts/blood-tls-client" / local):
            raise ValueError("TLS extension out of date, run make setup-blood")
    return files


def archive(label, files):
    # Stable paths, permissions, gzip headers, ownership and timestamps.
    output = io.BytesIO()
    # Python changed its gzip default in 3.15. Pin the level for identical
    # inputs and timestamps to give the same digest across those releases.
    with gzip.GzipFile(fileobj=output, mode="wb", compresslevel=9, mtime=0) as compressed:
        with tarfile.open(fileobj=compressed, mode="w", format=tarfile.PAX_FORMAT) as tar:
            for path, data in sorted(files.items()):
                entry = tarfile.TarInfo(f"{NAME}-{label}/{path}")
                entry.size = len(data)
                entry.mode = 0o755 if path.startswith("scripts/") and path.endswith(".sh") else 0o644
                if path == "scripts/operator-image.py":
                    entry.mode = 0o755
                tar.addfile(entry, io.BytesIO(data))
    return output.getvalue()


def write(name, data, check):
    path = OUT / name
    if check:
        if data != regular(path):
            raise ValueError(f"missing or stale {name}, run make package")
        return
    with tempfile.NamedTemporaryFile(dir=OUT, delete=False) as tmp:
        tmp.write(data)
    artifact = Path(tmp.name)
    artifact.chmod(0o644)
    artifact.replace(path)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="compare against a second build")
    args = parser.parse_args()
    if OUT.is_symlink():
        raise ValueError("dist must be a physical directory")
    OUT.mkdir(exist_ok=True)
    checksums = []
    for label, inputs in (("sdk", library()), ("source", source())):
        data = archive(label, inputs)
        name = f"{NAME}-{label}.tar.gz"
        digest = hashlib.sha256(data).hexdigest()
        checksums.append(f"{digest}  {name}\n")
        write(name, data, args.check)
        print(f"{name}  {len(inputs)} files  {len(data)} bytes")
    write("SHA256SUMS", "".join(checksums).encode(), args.check)


if __name__ == "__main__":
    main()
