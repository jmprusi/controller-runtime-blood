#!/usr/bin/env python3
"""Publish a single validated live control-plane benchmark run."""
import csv
from datetime import datetime
from html import escape
import math
from pathlib import Path
import platform
import re
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
OUT = ROOT / "benchmarks"
BUILD = ROOT / ".build"
BINS = ("upstream-greeting", "greeting")
METRICS = (
    ("cold_ms", "Startup to Ready", "ms"),
    ("update_ms", "100 updates to Ready", "ms"),
    ("cpu_ms", "Process CPU time", "ms"),
    ("peak_MiB", "Peak memory", "MiB"),
    ("size_MiB", "Executable size", "MiB"),
)


COLUMNS = ["binary", "roots", "run", *(m[0] for m in METRICS[:-1]), "size_bytes"]


def validate_row(row, index):
    # The first measured pair follows the discarded Go-first warm-up.
    if (set(row) != set(COLUMNS) or row["roots"] != "100" or int(row["run"]) != index // 2
            or row["binary"] != BINS[(1 + index // 2 + index % 2) % 2]):
        raise ValueError(f"unexpected order or population for live sample {index}")
    for key, _, _ in METRICS[:-1]:
        value = float(row[key])
        if not math.isfinite(value) or value <= 0:
            raise ValueError(f"invalid {key}: {value}")


def read(log):
    text = log.read_text()
    if "FAIL" in text or text.count("--- PASS: TestLiveOperatorResources (") != 1:
        raise ValueError("expected one successful benchmark")
    sizes = {name: (BUILD / name).stat().st_size for name in BINS}
    for name, size in sizes.items():
        if text.count(f"live binary={name} protocol=h2 bytes={size}\n") != 1:
            raise ValueError(f"expected a run with HTTP/2 and the current {name} binary")
    samples = []
    for line in text.splitlines():
        if "live binary=" not in line or " roots=" not in line:
            continue
        row = dict(re.findall(r"(\w+)=([^\s]+)", line))
        if row.get("binary") not in sizes:
            raise ValueError(f"unexpected binary: {line}")
        row["size_bytes"] = sizes[row["binary"]]
        validate_row(row, len(samples) - 2)
        samples.append(row)
    if len(samples) != 24:
        raise ValueError(f"expected 24 processes, got {len(samples)}")
    return samples[2:]


def summarize(rows):
    if len(rows) != 22:
        raise ValueError(f"expected 22 measured processes, got {len(rows)}")
    sizes = {}
    for index, row in enumerate(rows):
        validate_row(row, index)
        name = row["binary"]
        size = int(row["size_bytes"])
        if size <= 0 or sizes.setdefault(name, size) != size:
            raise ValueError(f"inconsistent live size for {name}")
    results = {}
    for key, _, _ in METRICS:
        pair = []
        for name in BINS:
            if key == "size_MiB":
                pair.append((sizes[name] / 2**20,) * 3)
            else:
                values = sorted(float(row[key]) for row in rows if row["binary"] == name)
                pair.append((values[1], values[5], values[9]))
        results[key] = pair
    return results


def multiplier(pair):
    return f"{pair[0][1] / pair[1][1]:.2f}×"


def chart(results, host):
    ink, muted, line = "#152b38", "#475e6c", "#d9e3e7"
    colors = ("#126890", "#c4442e")
    svg = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="1180" height="724" viewBox="0 0 1180 724" role="img" aria-labelledby="title description">',
        '<title id="title">Upstream Go and Blood on a live Kubernetes API server</title>',
        '<desc id="description">Comparison of 100 creations and 100 updates. Each pair starts at zero on its own scale. The table in LIVE.md lists all medians and ranges.</desc>',
    ]

    def label(x, y, value, size=17, color=ink, bold=False, align="start"):
        weight = "bold" if bold else "normal"
        svg.append(f'<text x="{x}" y="{y}" text-anchor="{align}" font-family="Arial" font-size="{size}" font-weight="{weight}" fill="{color}">{escape(value)}</text>')

    def box(x, y, w, h, color, radius=0):
        svg.append(f'<rect x="{x:.2f}" y="{y}" width="{w:.2f}" height="{h}" rx="{radius}" fill="{color}"/>')

    box(0, 0, 1180, 724, "white")
    label(38, 35, "KUBERNETES    /    DISPOSABLE API SERVER AND ETCD", 14, muted, True)
    label(1142, 35, f"{host}   ·   11 runs per operator", 16, muted, False, "end")
    label(36, 81, "Upstream Go vs Blood", 39, ink, True)
    label(38, 113, "100 Greetings created and updated over HTTP/2 and TLS    /    Four workers per operator", 18, muted)
    for i, (x, name) in enumerate(((819, "Upstream Go"), (1018, "Blood"))):
        box(x, 65, 20, 16, colors[i], 3)
        label(x + 29, 80, name, 18, ink, True)
    box(20, 138, 1140, 40, "#eef4f6", 6)
    label(38, 164, "Measurement", 16, muted, True)
    label(296, 164, "Median   ·   separate scale for each pair", 16, muted, True)
    label(819, 164, "Value", 16, muted, True, "end")
    label(1003, 164, "p10 – p90", 16, muted, True, "end")
    label(1138, 164, "Go ÷ Blood", 16, muted, True, "end")
    for i, (key, title, unit) in enumerate(METRICS):
        top = 181 + 92 * i
        pair = results[key]
        largest = max(series[1] for series in pair)
        label(38, top + 39, title, 20, ink, True)
        label(38, top + 62, unit, 16, muted)
        for j, (low, val, high) in enumerate(pair):
            y = top + 22 + 28 * j
            box(296, y, 415 * val / largest, 17, colors[j], 3)
            label(819, y + 15, f"{val:.2f}", 18, colors[j], True, "end")
            span = f"{low:.2f} – {high:.2f}" if key != "size_MiB" else "—"
            label(1003, y + 14, span, 16, muted, False, "end")
        background, foreground = "#eef4f6", ink
        if pair[0][1] > pair[1][1]:
            background, foreground = "#e1f3eb", "#00624d"
        elif pair[0][1] < pair[1][1]:
            background, foreground = "#e2eef6", colors[0]
        box(1032, top + 26, 107, 39, background, 7)
        label(1086, top + 52, multiplier(pair), 21, foreground, True, "middle")
        box(30, top + 91, 1120, 1, line)
    label(38, 671, "Startup includes discovery and cache sync. Updates include the time to submit the changed specs.", 17, ink)
    label(38, 700, "CPU and peak RSS cover each operator process. Ratios above 1× favor Blood. The Go executable is stripped.", 16, muted)
    svg.append("</svg>")
    return "\n".join(svg) + "\n"


def publish(log):
    from benchmark_machine import environment

    rows = read(log)
    results = summarize(rows)
    info = subprocess.check_output(["go", "version", "-m", BUILD / BINS[0]], text=True)
    go = info.splitlines()[0].split(": go")[-1]
    manager = re.search(r"dep\s+sigs\.k8s\.io/controller-runtime\s+(\S+)", info)[1]
    blood = subprocess.check_output([ROOT / ".tools/blood/blood", "--version"], text=True).split()[1]
    date = datetime.fromtimestamp(log.stat().st_mtime).date().isoformat()
    system = "macOS" if platform.system() == "Darwin" else "Linux"
    version = platform.mac_ver()[0] if system == "macOS" else platform.release()
    arch = platform.machine()
    (OUT / "live.svg").write_text(chart(results, f"{system} {arch}"))
    with (OUT / "live.csv").open("w", newline="") as out:
        writer = csv.DictWriter(out, COLUMNS, lineterminator="\n")
        writer.writeheader()
        writer.writerows(rows)

    text, short = render(results, date, system, version, arch, go, manager, blood, environment(ROOT, info))
    (OUT / "LIVE.md").write_text(text)
    readme = ROOT / "README.md"
    intro, start, body = readme.read_text().partition("<!-- live-benchmark:start -->")
    _, end, rest = body.partition("<!-- live-benchmark:end -->")
    if not start or not end:
        raise ValueError("README benchmark markers missing")
    readme.write_text(intro + start + short + end + rest)


def render(results, date, system, version, arch, go, manager, blood, machine=""):
    table = []
    for key, title, unit in METRICS:
        pair = results[key]
        cells = [f"{v:.2f}" if key == "size_MiB" else f"{v:.2f} ({lo:.2f}–{hi:.2f})" for lo, v, hi in pair]
        table.append(f"| {title} ({unit}) | {cells[0]} | {cells[1]} | **{multiplier(pair)}** |")
    go_update, blood_update = results["update_ms"]
    overlap = max(go_update[0], blood_update[0]) <= min(go_update[2], blood_update[2])
    note = ("The middle 80% of update times overlap. Treat the update ratio as an estimate for this run."
            if overlap else "The middle 80% of update times were separate in this run.")
    cold = results["cold_ms"]
    text = f"""# Live Kubernetes operator benchmark

Blood brought all 100 Greetings to Ready in **{cold[1][1]:.2f} ms**. The upstream
Go manager took **{cold[0][1]:.2f} ms**. After startup, the median times for
100 more changes were **{blood_update[1]:.2f} ms** and **{go_update[1]:.2f} ms**, respectively.
{note}

![Upstream Go and native Blood with a local Kubernetes API server](live.svg)

Each cell gives the median and the 10th–90th percentile range across
11 processes. Ratios divide the unrounded Go median by the Blood median.
A value above one means Blood used less time, memory or disk space.

| Measurement | Upstream Go | Blood | Go ÷ Blood |
| --- | ---: | ---: | ---: |
{chr(10).join(table)}

## What ran

The [harness](../test/integration/envtest_resources_test.go) launched the
[upstream Go manager](../test/integration/upstream_greeting.go) and the
[standalone Blood operator](../examples/greeting/src/) as separate
processes. They ran one at a time against the same disposable Kubernetes
1.37.0 API server and etcd. Both required HTTP/2 over TLS for API calls.
Go used the client-go transport. Blood used `--http2` and separate
connections for workers and watches. Both used four workers, namespaced
service accounts with the same permissions, full-object watches and
a live read before changing a dependent. Neither used a client-side
requests-per-second limit, leader election, Events or webhooks.

1. Before timing each process, the fixture created a fresh namespace and
   100 Greetings, issued a short-lived token and opened a status watch.
2. **Startup** spans process launch through the final Ready notification
   for generation one. It includes discovery, cache sync, finalizers,
   ConfigMap creation and status updates.
3. **Updates** start with four concurrent writers changing all 100 specs
   and end when the last Ready notification for generation two arrives.
   This includes submitting the changes and API-server work.
4. The harness verifies every finalizer, dependent UID, owner link,
   message, Ready condition, generation and stable transition time.
   Both processes must shut down cleanly on SIGTERM.

CPU time and peak resident memory cover each complete operator process,
including startup and shutdown. They exclude the test harness and the
control plane. The executable sizes compare a stripped Go program
(`-ldflags="-s -w"`) with the normal Blood build. The Blood binary also
contains the optional webhook server. These results include differences
in cache sync, scheduling, clients and watches. They do not predict the
latency of a remote cluster or isolate the cost of either language.

## Reproduce

Run `make bench-live` from the repository root with Python 3.9 or newer
and the [local control-plane tools](../scripts/setup-envtest.sh).
The first pair warms the control plane and is discarded. The next eleven
pairs alternate execution order. [All 22 measured runs](live.csv) retain
their execution order and exact binary sizes. Verify both reports offline
with `make check-benchmarks`. Regenerate the report and figure from the log
with `python3 scripts/benchmark-live.py .build/benchmark-live.txt` while
the measured binaries are still in place.

Measured {date} on {system} {version} {arch}, Go {go},
controller-runtime {manager}, Blood {blood}.{" " + machine if machine else ""} For comparisons with
the project's Go reference and the local HTTP fixture, see the
[controller and manager benchmarks](../BENCHMARKS.md).
"""
    short = ["| Measurement | Upstream Go | Blood | Go ÷ Blood |", "| --- | ---: | ---: | ---: |"]
    for key, title, unit in METRICS:
        pair = results[key]
        short.append(f"| {title} ({unit}) | {pair[0][1]:.2f} | {pair[1][1]:.2f} | **{multiplier(pair)}** |")
    return text, "\n" + "\n".join(short) + "\n\n" + note + "\n"


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: python3 scripts/benchmark-live.py .build/benchmark-live.txt")
    publish(Path(sys.argv[1]))
