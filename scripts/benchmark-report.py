#!/usr/bin/env python3
"""Refresh the Markdown measurements using a complete local resource-test log."""
import csv
from datetime import datetime
import math
import platform
from pathlib import Path
import re
from statistics import median
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
REPORT = ROOT / "BENCHMARKS.md"
BUILD = ROOT / ".build"
GO_HOST, BLOOD_HOST = "reference", "controller-lab"
BINS = (GO_HOST, BLOOD_HOST)
BINARY_PATTERN = re.compile(
    r"/\.build/(" + "|".join(map(re.escape, BINS)) +
    r") (stream=(?:true|false) strip=(?:true|false) )?n=11 "
)
SECTIONS = {
    "One-shot runs": ["empty", "live-100", "cache-100", "cache-100-all-stale",
                      "live-1000", "cache-10000-converged"],
    "Open watch": ["watch-100", "watch-1000"],
    "Manager subscriptions": ["manager-1000"],
    "Manager fan-out": ["fanout-1000", "fanout-10000"],
    "Operator provisioning": ["operator-100"],
    "Cache field ownership": [f"stream={watch} strip={strip}" for watch in ("false", "true") for strip in ("false", "true")],
}


METRICS = ("wall_ms", "watch_ms", "cpu_ms", "peak_MiB")
SAMPLE = re.compile(
    r'sample workload="([^"]+)" binary="[^"]*/\.build/([^"]+)" trial=(\d+) '
    r'wall_ms=(\S+) watch_ms=(\S+) cpu_ms=(\S+) peak_MiB=(\S+)$'
)


def process_samples(log, summaries):
    samples = {}
    for line in log.splitlines():
        if "sample workload=" not in line:
            continue
        match = SAMPLE.search(line)
        if not match:
            raise ValueError(f"malformed benchmark sample {line}")
        workload, binary, trial, *fields = match.groups()
        key = (workload, binary, int(trial))
        if key in samples:
            raise ValueError(f"duplicate benchmark sample {key}")
        values = list(map(float, fields))
        samples[key] = dict(zip(METRICS, values))
    validate_samples(samples)
    for (work, name), row in summaries.items():
        for field in METRICS:
            value = median(samples[work, name, i][field] for i in range(1, 12))
            if f"{value:.2f}" != row.get(field, "0.00"):
                raise ValueError(f"summary mismatch for {work}, {name}, {field}")
    return samples


def clock_field(work):
    return "watch_ms" if work.startswith(("watch-", "manager-", "fanout-")) else "wall_ms"


def validate_samples(samples):
    expected = {(work, name, i) for group in SECTIONS.values() for work in group
                for name in BINS for i in range(1, 12)}
    if set(samples) != expected:
        raise ValueError(f"missing or unexpected benchmark samples: {sorted(expected ^ set(samples))[:5]}")
    for key, fields in samples.items():
        for field, value in fields.items():
            unused = field == "watch_ms" and clock_field(key[0]) != field
            if not math.isfinite(value) or (value != 0 if unused else value <= 0):
                raise ValueError(f"invalid {field} for benchmark sample {key}")


def read_samples(path):
    samples = {}
    with path.open(newline="") as stream:
        reader = csv.DictReader(stream)
        if reader.fieldnames != ["workload", "binary", "trial", *METRICS]:
            raise ValueError("unexpected controller benchmark columns")
        for row in reader:
            key = row["workload"], row["binary"], int(row["trial"])
            if key in samples or None in row:
                raise ValueError(f"duplicate or malformed benchmark sample {key}")
            samples[key] = {field: float(row[field]) for field in METRICS}
    validate_samples(samples)
    return samples


def sample_rows(samples):
    rows = {}
    for group in SECTIONS.values():
        for work in group:
            data = [median(samples[work, name, i][key] for i in range(1, 12))
                    for key in (clock_field(work), "cpu_ms", "peak_MiB") for name in BINS]
            if any(f"{value:.2f}" == "0.00" for value in data):
                raise ValueError(f"measurement below report precision for {work}")
            rows[work] = data
    return rows


def write_samples(path, samples):
    with path.open("w", newline="") as out:
        writer = csv.writer(out, lineterminator="\n")
        writer.writerow(["workload", "binary", "trial", *METRICS])
        for cases in SECTIONS.values():
            for case in cases:
                for i in range(1, 12):
                    for name in BINS:
                        values = samples[case, name, i]
                        writer.writerow([case, name, i, *(values[field] for field in METRICS)])


def measurements(log):
    for test in ("TestResources", "TestTransformResources"):
        if log.count(f"--- PASS: {test} (") != 1 or "FAIL" in log:
            raise ValueError(f"expected exactly one successful {test} run")
    sizes = {name: (BUILD / name).stat().st_size for name in (*BINS, "reference-stripped")}
    for name in BINS:
        if f"/.build/{name} {sizes[name]} bytes" not in log:
            raise ValueError(f"{name} changed since the benchmark")
    if "objects=5000 pages=20 managed_fields_bytes_per_object=2599 list_bytes=21246127" not in log:
        raise ValueError("the managed field workload changed, update the benchmark description")
    if "initial_events=5000 streaming_bytes=21374050" not in log:
        raise ValueError("the streaming workload changed, update the benchmark description")
    samples = {}
    workload = None
    for line in log.splitlines():
        if line.startswith("=== RUN   TestResources/"):
            workload = line.split("/", 1)[1]
        run = BINARY_PATTERN.search(line)
        if not run:
            continue
        name, mode = run.groups()
        key = (mode.strip() if mode else workload, name)
        if key in samples:
            raise ValueError(f"duplicate measurement {key}")
        samples[key] = dict(re.findall(r"(wall_ms|watch_ms|cpu_ms|peak_MiB)=(\d+\.\d+)", line))
    expected = {(work, name) for group in SECTIONS.values() for work in group for name in BINS}
    if set(samples) != expected:
        raise ValueError(f"missing or unexpected measurements: {expected ^ set(samples)}")
    return sizes, process_samples(log, samples)


def large_workloads(samples):
    output = [
        "| Workload | Measurement | Go median [p10–p90] | Blood median [p10–p90] | Go ÷ Blood |",
        "| --- | --- | ---: | ---: | ---: |",
    ]
    for name, title, clock in (
        ("cache-10000-converged", "Cached objects", "wall_ms"),
        ("fanout-10000", "Dependent roots", "watch_ms"),
    ):
        for key, label in ((clock, "Wall ms" if clock == "wall_ms" else "Burst ms"),
                           ("cpu_ms", "CPU ms"), ("peak_MiB", "Peak MiB")):
            pair = []
            for binary in BINS:
                values = sorted(samples[name, binary, i][key] for i in range(1, 12))
                pair.append((values[5], f"{values[5]:.2f} [{values[1]:.2f}–{values[-2]:.2f}]"))
            go, blood = pair
            output.append(f"| {title} | {label} | {go[1]} | {blood[1]} | {go[0]/blood[0]:.2f}× |")
    return "\n".join(output)


def replace_rows(text, section, rows):
    start = text.index("\n| ", text.index(f"\n## {section}\n"))
    end = text.index("\n\n", start)
    head, rule, *old = text[start + 1:end].splitlines()
    result = [head, rule]
    if section == "Manager fan-out":
        labels = [[f"{int(case.split('-')[1]):,}"] for case in SECTIONS[section]]
    elif section == "Cache field ownership":
        labels = [[name, "1"] for name in ("Paged, keep", "Paged, strip", "Stream, keep", "Stream, strip")]
    else:
        labels = [line.strip("| ").split(" | ")[:-len(rows[0])] for line in old]
    if len(labels) != len(rows):
        raise ValueError(f"unexpected table length for {section}")
    for prefix, row in zip(labels, rows):
        result.append("| " + " | ".join(prefix + row) + " |")
    return text[:start + 1] + "\n".join(result) + text[end:]


def replace_once(text, pattern, result):
    if len(re.findall(pattern, text, flags=re.S)) != 1:
        raise ValueError(f"unexpected report format for {pattern}")
    return re.sub(pattern, lambda _: result, text, flags=re.S)


def render(text, sizes, samples):
    rows = sample_rows(samples)
    table = [[f"{sizes[key]:,}", f"{sizes[key] / 2**20:.2f}"] for key in (GO_HOST, "reference-stripped", BLOOD_HOST)]
    text = replace_rows(text, "Binary sizes", table)
    for section, cases in SECTIONS.items():
        text = replace_rows(text, section, [[f"{x:.2f}" for x in rows[case]] for case in cases])
    text = replace_once(text, r"(?<=<!-- 10k:start -->\n).*?(?=\n<!-- 10k:end -->)", large_workloads(samples))
    operator = rows["operator-100"]
    cache = rows["cache-10000-converged"]
    fanout = rows["fanout-10000"]
    keep, strip, stream, trimmed = (rows[mode] for mode in SECTIONS["Cache field ownership"])
    text = replace_once(text, r"(?<=benchmarks\n\n)Blood provisioned .*?(?=\n\nEach multiplier)", f"""Blood provisioned **100 Greetings in {operator[1]:.2f} ms**. Go took **{operator[0]:.2f} ms** for the
same 300 writes. The Go to Blood ratios were **{operator[0]/operator[1]:.2f}× for elapsed time**,
**{operator[2]/operator[3]:.2f}× for CPU time** and **{operator[4]/operator[5]:.2f}× for peak memory**.
At 10,000 cached ConfigMaps, Blood peaked at **{cache[5]:.2f} MiB** and Go at
**{cache[4]:.2f} MiB**, a ratio of **{cache[4]/cache[5]:.2f}×**.""")
    text = replace_once(text, r"At 10,000 roots, .*?(?= For a quick,)",
                        f"At 10,000 roots, the Go to Blood ratios were **{fanout[0]/fanout[1]:.2f}×** for the burst,\n"
                        f"**{fanout[2]/fanout[3]:.2f}×** for CPU and **{fanout[4]/fanout[5]:.2f}×** for peak memory.")
    text = replace_once(text, r"Stripping field ownership .*?(?= Only enable)",
                        f"Stripping field ownership reduced peak RSS by **{1 - strip[5]/keep[5]:.0%} in Blood** and "
                        f"**{1 - strip[4]/keep[4]:.0%} in Go**\nwith paged lists. With streaming lists the reductions "
                        f"were **{1 - trimmed[5]/stream[5]:.0%}** and **{1 - trimmed[4]/stream[4]:.0%}**, respectively.")
    return text


def refresh(log):
    from benchmark_machine import environment

    sizes, samples = measurements(log.read_text())
    text = render(REPORT.read_text(), sizes, samples)
    measured = datetime.fromtimestamp(log.stat().st_mtime)
    text = replace_once(text, r"These results were measured on [^.]+\.",
                        f"These results were measured on {measured:%B} {measured.day}, {measured.year}.")
    os_name = "macOS " + platform.mac_ver()[0] if platform.system() == "Darwin" else "Linux " + platform.release()
    info = subprocess.check_output(["go", "version", "-m", BUILD / "reference"], text=True)
    version = info.splitlines()[0].split(": go")[-1]
    dependency = re.search(r"dep\s+sigs\.k8s\.io/controller-runtime\s+(\S+)", info)[1]
    blood = subprocess.check_output([ROOT / ".tools/blood/blood", "--version"], text=True).split()[1]
    machine = environment(ROOT, info)
    text = replace_once(text, r"Measured on .*?(?= The \[harness\])",
                        f"Measured on {os_name} {platform.machine()} with Go {version}, controller-runtime {dependency}\n"
                        f"and Blood {blood}." + (f" {machine}" if machine else ""))
    write_samples(ROOT / "benchmarks" / "controller.csv", samples)
    REPORT.write_text(text)


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: python3 scripts/benchmark-report.py .build/benchmark.txt")
    refresh(Path(sys.argv[1]))
