"""Negative checks for the Go event stream and live test inventory."""
from collections import Counter
import contextlib
import io
from pathlib import Path
import runpy
import unittest

runner = runpy.run_path(str(Path(__file__).with_name("test-contract.py")))


def event(action, name="TestRoot"):
    return {"Action": action, "Test": name, "Package": "fixture"}


def passed(*names):
    return [event(action, name) for name in names for action in ("run", "pass")]


class ContractTests(unittest.TestCase):
    def test_leaf_count_and_repeats(self):
        names = ["TestRoot", "TestRoot/a", "TestRoot/a/b/c", "TestSecond"]
        result = runner["cases"](passed(*names) * 2)
        self.assertEqual(result, Counter(names * 2))
        self.assertEqual(runner["compare"](result, result), 2)

    def test_incomplete_or_skipped(self):
        for events in ([], [event("run")], [event("pass")],
                       [*passed("TestFirst"), event("skip")],
                       [*passed("TestFirst"), event("fail")],
                       [*passed("TestFirst"), event("fail", "")]):
            with self.subTest(events=events), self.assertRaises(ValueError):
                runner["cases"](events)

    def test_same_size_different_cases_or_repetition(self):
        for other in (["TestOther"], ["TestFirst", "TestFirst"]):
            with self.subTest(other=other), contextlib.redirect_stderr(io.StringIO()), self.assertRaises(ValueError):
                runner["compare"](Counter(["TestFirst"]), Counter(other))

    def test_exact_batch_membership(self):
        selected = ["TestFirst", "TestSecond"]
        runner["check_batch"](selected, Counter([*selected, "TestFirst/case"]))
        for names in (selected[1:], [*selected, "TestFirst"], [*selected, "TestThird"]):
            with self.subTest(names=names), self.assertRaises(ValueError):
                runner["check_batch"](selected, Counter(names))


if __name__ == "__main__":
    unittest.main()
