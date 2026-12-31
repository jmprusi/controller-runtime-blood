#!/usr/bin/env python3
"""Check that the source release contains exactly the staged files."""
import hashlib
import io
from pathlib import Path
import runpy
import tarfile
import unittest

checker = runpy.run_path(str(Path(__file__).with_name("check-release.py")))
ROOT = "controller-runtime-blood-source/"
SCRIPT = ("scripts/build me.sh", b"exit 0\n", 0o755)
FILE = ("pkg/main.blood", b"namespace sample\n", 0o644)


def stage(*files, algorithm="sha1"):
    rows = []
    for path, data, mode in files:
        blob = f"blob {len(data)}\0".encode() + data
        digest = hashlib.new(algorithm, blob).hexdigest()
        rows.append(f"100{mode:o} {digest} 0\t{path}\0".encode())
    return b"".join(rows)


def archive(files, prefix=ROOT, kind=tarfile.REGTYPE):
    out = io.BytesIO()
    with tarfile.open(fileobj=out, mode="w") as tar:
        for path, data, mode in files:
            entry = tarfile.TarInfo(prefix + path)
            entry.mode, entry.type, entry.size = mode, kind, len(data)
            tar.addfile(entry, io.BytesIO(data))
    out.seek(0)
    return tarfile.open(fileobj=out, mode="r|")


class ReleaseTests(unittest.TestCase):
    def compare(self, entries, files, **kwargs):
        with archive(files, **kwargs) as tar:
            return checker["compare"](entries, tar)

    def test_exact_source(self):
        for algo in ("sha1", "sha256"):
            self.assertEqual(self.compare(stage(SCRIPT, FILE, algorithm=algo), [FILE, SCRIPT]), 2)

    def test_paths_and_metadata(self):
        for files, reason in [
            ([SCRIPT], "missing"),
            ([SCRIPT, FILE, ("unexpected.yaml", b"private", 0o644)], "unexpected"),
            ([SCRIPT, FILE, FILE], "duplicate"),
            ([SCRIPT, (FILE[0], b"changed", FILE[2])], "content"),
            ([(SCRIPT[0], SCRIPT[1], 0o644), FILE], "mode"),
        ]:
            with self.subTest(reason=reason), self.assertRaisesRegex(ValueError, reason):
                self.compare(stage(SCRIPT, FILE), files)

    def test_invalid_archive_member(self):
        for opts in ({"prefix": "another/"}, {"kind": tarfile.SYMTYPE}, {"kind": tarfile.LNKTYPE}):
            with self.subTest(opts=opts), self.assertRaises(ValueError):
                self.compare(stage(FILE), [FILE], **opts)

    def test_unmerged_or_missing_index(self):
        for entries in (b"", stage(FILE).replace(b" 0\t", b" 2\t"),
                        stage(FILE).replace(b"100644", b"120000")):
            with self.subTest(entries=entries), self.assertRaises(ValueError):
                self.compare(entries, [FILE])


if __name__ == "__main__":
    unittest.main()
