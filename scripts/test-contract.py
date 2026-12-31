#!/usr/bin/env python3
"""Run paired fixture contracts or the complete local API suite with coverage checks."""
from collections import Counter
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory


def cases(events):
    started, passed = Counter(), Counter()
    failures, skipped = [], []
    for event in events:
        if event.get("Output"):
            sys.stdout.write(event["Output"])
        name = event.get("Test")
        action = event["Action"]
        if action == "fail":
            failures.append(name or event["Package"])
        if not name:
            continue
        if action == "run":
            started[name] += 1
        elif action == "pass":
            passed[name] += 1
        elif action == "skip":
            skipped.append(name)
    if failures:
        raise ValueError(f"failed tests or packages: {', '.join(failures[:10])}")
    if skipped:
        raise ValueError(f"skipped tests: {', '.join(skipped[:10])}")
    if not passed:
        raise ValueError("the selection ran no tests")
    if started != passed:
        raise ValueError("test run and pass records differ")
    return passed


def compare(reference, blood):
    if reference != blood:
        for host, missing in (("Blood", reference - blood), ("Go", blood - reference)):
            if missing:
                print(f"Missing on {host}: {', '.join(sorted(missing)[:10])}", file=sys.stderr)
        raise ValueError("the two hosts executed different tests")
    return leaf_count(reference)


def leaf_count(tests):
    # Go subtest names can themselves contain slashes. Check every prefix
    # to avoid counting a parent that has no direct child test name.
    parents = set()
    for name in tests:
        while "/" in name:
            name = name.rsplit("/", 1)[0]
            parents.add(name)
    return sum(name not in parents for name in tests)


def run(host, flags):
    path = Path(".build", host).resolve()
    print(f"\nChecking {host}", flush=True)
    command = ["go", "test", "-C", "test", "-count=1", "-json", *flags, "./conformance"]
    env = dict(os.environ, CONTROLLER=str(path))
    return checked_events(command, host, env=env)


def checked_events(command, host, **kwargs):
    with subprocess.Popen(command, stdout=subprocess.PIPE, **kwargs) as proc:
        result = cases(json.loads(line) for line in proc.stdout)
    if proc.returncode:
        raise ValueError(f"{host} runner exited with status {proc.returncode}")
    return result


def check_batch(selected, passed):
    top = Counter({name: count for name, count in passed.items() if "/" not in name})
    if top != Counter(selected):
        raise ValueError(f"mismatched top-level tests, expected {selected}, got {dict(top)}")


def live(race):
    # Upstream registers process-wide controller and workqueue collectors.
    # A new control plane alone does not clear labels from earlier managers.
    # Keep those collectors out of subsequent timing and shutdown checks.
    flags = ["-race"] if race else []
    directory = Path("test/integration")
    with TemporaryDirectory(prefix="envtest.", dir=".build") as tmp:
        binary = str(Path(tmp, "integration.test").resolve())
        subprocess.run(["go", "test", "-C", "test", "-c", "-tags=envtest", *flags,
                        "-o", binary, "./integration"], check=True)
        listing = subprocess.check_output(
            [binary, "-test.list=^(Test|Example|Fuzz)"], cwd=directory, text=True)
        tests = listing.splitlines()
        if not tests or len(set(tests)) != len(tests) or any(
                not re.fullmatch(r"(Test|Example|Fuzz)\w*", name) for name in tests):
            raise ValueError("empty, duplicate or invalid envtest inventory")
        passed = Counter()
        size = 16
        for start in range(0, len(tests), size):
            selected = tests[start:start + size]
            print(f"\nRunning live tests {start+1}–{start+len(selected)} of {len(tests)}", flush=True)
            pattern = "^(" + "|".join(selected) + ")$"
            result = checked_events(
                ["go", "tool", "test2json", "-t", "-p", "integration", binary,
                 "-test.v=test2json", "-test.count=1", "-test.timeout=25m", "-test.run=" + pattern],
                "envtest", cwd=directory)
            check_batch(selected, result)
            passed.update(result)
        check_batch(tests, passed)
    print(f"Live contract passed. {len(tests)} top-level tests, {leaf_count(passed):,} cases, no skips.")


def check_sdk_files(expected, selected):
    missing = expected - selected
    if not expected or missing:
        raise ValueError(f"missing SDK contracts: {sorted(missing)}")


def sdk_contract(tags, race):
    """Run all reference and SDK adapter tests with the same build tags."""
    flags = ["-tags=" + tags]
    if race:
        flags.append("-race")
    # Use Go's actual build selection, including platform constraints. An
    # omitted contract can otherwise disappear without producing a skip.
    listing = json.loads(subprocess.check_output(
        ["go", "list", "-C", "test", *flags, "-json=TestGoFiles,XTestGoFiles", "./reference"]))
    expected = {p.name for p in Path("test/reference").glob("*_contract*_test.go")}
    selected = set(listing.get("TestGoFiles", ())) | set(listing.get("XTestGoFiles", ()))
    check_sdk_files(expected, selected)
    passed = checked_events(["go", "test", "-C", "test", "-count=1", "-json", *flags,
                             "./reference"], "SDK")
    if any(n != 1 for n in passed.values()):
        raise ValueError("duplicate SDK test names")
    print(f"Reference and SDK contracts passed. {len(expected)} adapter files, "
          f"{leaf_count(passed):,} cases, no skips.")


def example_queues():
    """Run the same cases against the distributed example entry points."""
    selected = ["TestAssignments", "TestAssignmentsMetrics", "TestTypedConcurrentPriority",
                "TestRequests", "TestRequeueUntilLabel", "TestRequeuePriority",
                "TestConcurrentQueue", "TestConcurrentPriorityQueue", "TestConcurrentQueueMetrics",
                "TestConcurrentPriorityMetrics", "TestWatchSyncPeriod"]
    flags = ["-run", "^(" + "|".join(selected) + ")$"]
    reference = run("reference", flags)
    check_batch(selected, reference)
    with TemporaryDirectory(prefix="queue-examples.", dir=".build") as directory:
        # Keep argv and signals intact. The standalone requests program
        # consumes the command's arguments directly. The stream example
        # and manager host keep the leading verb.
        runner = Path(directory, "examples").resolve()
        runner.write_text("""#!/bin/sh
set -eu
here=${0%/*}
case "${1-}" in
    requests) shift; exec "$here/../requests" "$@" ;;
    assignments) exec "$here/../stream" "$@" ;;
    manager) exec "$here/../controller-lab" "$@" ;;
    *) : >"$here/unexpected"; exit 64 ;;
esac
""")
        runner.chmod(0o700)
        for program in ("requests", "stream", "controller-lab"):
            binary = Path(".build", program)
            if not binary.is_file() or not os.access(binary, os.X_OK):
                raise ValueError(f"missing executable {binary}")
        checked = run(runner, flags)
        if runner.with_name("unexpected").exists():
            raise ValueError("unexpected command in example queue contract")
        count = compare(reference, checked)
    print(f"Queue examples passed. {count:,} identical named cases, no skips.")


def main(args):
    if args[:1] == ["--sdk"]:
        if len(args) < 2 or args[2:] not in ([], ["-race"]):
            raise ValueError("expected --sdk TAGS [-race]")
        sdk_contract(args[1], "-race" in args)
        return
    if args == ["--examples"]:
        example_queues()
        return
    if args in (["--envtest"], ["--envtest", "-race"]):
        live("-race" in args)
        return
    hosts = [run(host, args) for host in ("reference", "controller-lab")]
    count = compare(*hosts)
    print(f"Shared contract passed on both hosts. {count:,} identical named cases each, no skips.")


if __name__ == "__main__":
    try:
        main(sys.argv[1:])
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"Contract failed. {error}")
