#!/usr/bin/env python3
"""Package one static Linux operator as an offline OCI and docker-load archive."""
from hashlib import sha256
from io import BytesIO
import json
from pathlib import Path
import struct
import sys
import tarfile

TAG = "localhost/greeting-operator:lab"
OCI = "application/vnd.oci.image."


def verify_elf(arch, binary):
    # This minimal image has no interpreter or shared libraries.
    if binary[:6] != b"\x7fELF\x02\x01":
        raise ValueError("expected a 64-bit little-endian ELF executable")
    kind, machine, _, entry, offset = struct.unpack_from("<HHIQQ", binary, 16)
    stride, count = struct.unpack_from("<HH", binary, 54)
    if kind != 2 or machine != {"amd64": 62, "arm64": 183}[arch] or stride != 56:
        raise ValueError("incorrect ELF architecture or executable format")
    valid_entry = False
    for i in range(count):
        segment, flags, start, addr, _, size = struct.unpack_from("<IIQQQQ", binary, offset + i * stride)
        if segment in (2, 3) or start + size > len(binary):
            raise ValueError("dynamic or invalid program header")
        if segment == 1 and flags & 1 and addr <= entry < addr + size:
            valid_entry = True
    if not valid_entry:
        raise ValueError("no executable entry point")


def archive(entries):
    buf = BytesIO()
    with tarfile.open(fileobj=buf, mode="w", format=tarfile.USTAR_FORMAT) as tar:
        for name, mode, data in entries:
            member = tarfile.TarInfo(name)
            member.size, member.mode = len(data), mode
            tar.addfile(member, BytesIO(data))
    return buf.getvalue()


def encode(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()


def package(arch, binary, license_text):
    verify_elf(arch, binary)
    files = []

    def store(media, data):
        digest = sha256(data).hexdigest()
        path = "blobs/sha256/" + digest
        files.append((path, 0o644, data))
        return {"mediaType": OCI + media, "size": len(data), "digest": "sha256:" + digest}, path

    layer, layer_path = store("layer.v1.tar", archive([
        ("greeting", 0o555, binary),
        ("LICENSE.blood", 0o444, license_text),
    ]))
    platform = {"architecture": arch, "os": "linux"}
    config, config_path = store("config.v1+json", encode({
        **platform,
        "config": {"User": "65532:65532", "Entrypoint": ["/greeting"], "WorkingDir": "/"},
        "rootfs": {"type": "layers", "diff_ids": [layer["digest"]]},
        "history": [{"created_by": "Blood greeting operator"}],
    }))
    manifest, _ = store("manifest.v1+json", encode({
        "schemaVersion": 2, "mediaType": OCI + "manifest.v1+json", "config": config, "layers": [layer],
    }))
    manifest["platform"] = platform
    manifest["annotations"] = {"org.opencontainers.image.ref.name": TAG, "io.containerd.image.name": TAG}
    index = {"schemaVersion": 2, "mediaType": OCI + "index.v1+json", "manifests": [manifest]}
    legacy = [{"Config": config_path, "RepoTags": [TAG], "Layers": [layer_path]}]
    return archive([
        ("oci-layout", 0o644, encode({"imageLayoutVersion": "1.0.0"})),
        ("index.json", 0o644, encode(index)),
        ("manifest.json", 0o644, encode(legacy)),
        *files,
    ])


if __name__ == "__main__":
    _, arch, executable, license_path, dest = sys.argv
    Path(dest).write_bytes(package(arch, Path(executable).read_bytes(), Path(license_path).read_bytes()))
