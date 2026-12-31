#!/usr/bin/env python3
"""Regenerate the comparison figure from the raw CSV and binary sizes in BENCHMARKS.md."""
from html import escape
from math import ceil
import re
import runpy
from pathlib import Path

root = Path(__file__).resolve().parents[1]
report = (root / "BENCHMARKS.md").read_text()
os_name, arch = re.search(r"Measured on (macOS|Linux) \S+ (\S+) with Go", report).groups()


def rows(section):
    body = report.split("## " + section + "\n", 1)[1].split("\n## ", 1)[0]
    table = [line.strip("| ").split(" | ") for line in body.splitlines() if line.startswith("| ")]
    return table[2:]


# Keep the raw precision when scaling bars and dividing the medians.
benchmark = runpy.run_path(str(root / "scripts" / "benchmark-report.py"))
samples = benchmark["read_samples"](root / "benchmarks" / "controller.csv")
medians = benchmark["sample_rows"](samples)


def measured(section):
    labels, cases = rows(section), benchmark["SECTIONS"][section]
    if len(labels) != len(cases):
        raise ValueError(f"unexpected table length for {section}")
    for row, name in zip(labels, cases):
        yield [*row[:-6], *medians[name]]


sizes = [float(row[-1]) for row in rows("Binary sizes")]
binary_bytes = [int(row[1].replace(",", "")) for row in rows("Binary sizes")]
runs = [(name, repairs, *values) for name, repairs, *values in measured("One-shot runs")]
watches = [(name + " events", name, *values) for name, *values in measured("Open watch")]
manager = [(name + " roots", name, *values) for name, *values in measured("Manager subscriptions")]
fanout_rows = [(name + " roots", name, *values) for name, *values in measured("Manager fan-out")]
fanout, scale_fanout = fanout_rows[:1], fanout_rows[1:]
operator = [(name + " roots", writes, *values) for name, writes, *values in measured("Operator provisioning")]
cache = [(name, writes, *values) for name, writes, *values in measured("Cache field ownership")]
large = next(row for row in runs if row[:2] == ("10,000 cached", "0"))
go_peak, blood_peak = large[-2:]


def ratio(reference, current):
    return f"{reference / current:.2f}×" if current else "—"


def scale(metric, step, data=runs + watches + manager + fanout + operator):
    largest = max(max(row[2 + 2 * metric:4 + 2 * metric]) for row in data)
    return max(1, ceil(largest / step)) * step


assert len(runs) == 6 and len(watches) == 2 and len(sizes) == 3 and len(manager) == 1
assert len(fanout) == len(scale_fanout) == len(operator) == 1 and len(cache) == 4

ink, muted, faint, rule = "#152b38", "#475e6c", "#e4e9ec", "#ccd7dc"
go, blood = "#126890", "#c4442e"
svg = ['<svg xmlns="http://www.w3.org/2000/svg" width="1180" height="1880" viewBox="0 0 1180 1880" role="img" aria-labelledby="title desc">',
       '<title id="title">Go and Blood controller and manager benchmarks</title>',
       '<desc id="desc">Go and Blood peak memory at 10,000 cached objects, binary sizes and paired bars comparing elapsed time, CPU time and peak resident memory. Each pair shows Go above Blood. Multipliers divide Go by Blood. All bars start at zero. Exact results are in BENCHMARKS.md.</desc>']


def rect(x, y, w, h, color, radius=0):
    svg.append(f'<rect x="{x}" y="{y}" width="{w:.2f}" height="{h}" rx="{radius}" fill="{color}"/>')


def label(x, y, value, size=16, color=ink, bold=False, anchor="start"):
    weight = "bold" if bold else "normal"
    svg.append(f'<text x="{x}" y="{y}" font-family="Arial" font-size="{size}" font-weight="{weight}" fill="{color}" text-anchor="{anchor}">{escape(str(value))}</text>')


def summary(x, title, names, values, colors, maximum):
    label(x, 158, title, 21, ink, True)
    if not len(names) == len(values) == len(colors):
        raise ValueError(f"unexpected series length for {title}")
    for i, (name, value, color) in enumerate(zip(names, values, colors)):
        y = 166 + (2 * i + 1) * 48 // len(names)
        label(x, y + 13, name, 16, muted)
        rect(x + 131, y, 305 * value / maximum, 16, color, 2)
        label(x + 515, y + 14, f"{value:.2f}", 17, ink, True, "end")


rect(0, 0, 1180, 1880, "#ffffff")
label(38, 36, "KUBERNETES    /    CONTROLLER AND MANAGER", 14, muted, True)
label(36, 82, "Go vs Blood", 40, ink, True)
label(1142, 39, f"{os_name} {arch}   ·   11 runs per binary and workload", 16, muted, False, "end")
label(1142, 79, "Medians   /   Lower bars are better", 18, ink, True, "end")
rect(20, 111, 1140, 217, "#f2f6f7", 10)
rect(590, 134, 1, 171, rule)
summary(39, "Peak memory at 10,000 cached objects  ·  MiB",
        ["Go", "Blood"], [go_peak, blood_peak], [go, blood], scale(2, 10))
summary(622, "Binary size  ·  MiB", ["Go", "Go stripped", "Blood"], sizes, [go, go, blood], max(sizes))
label(39, 302, f"Go used {ratio(go_peak, blood_peak)} as much peak memory as Blood.", 16, ink, True)
label(622, 302, f"Go ÷ Blood     {ratio(binary_bytes[0], binary_bytes[2])} default    ·    {ratio(binary_bytes[1], binary_bytes[2])} stripped", 16, ink, True)

label(38, 378, "Performance by workload", 26, ink, True)
label(425, 376, "Multipliers = Go ÷ Blood. Above 1× favors Blood.", 17, "#076453", True)
for x, color, name in [(941, go, "Go"), (1031, blood, "Blood")]:
    rect(x, 361, 19, 16, color, 2)
    label(x + 27, 375, name, 18, ink, True)
columns = [(278, "Elapsed time  ·  ms", scale(0, 10)),
           (580, "CPU time  ·  ms", scale(1, 20)),
           (881, "Peak RSS  ·  MiB", scale(2, 10))]
large_columns = [(x, name, scale(i, 100, scale_fanout)) for i, (x, name, _) in enumerate(columns)]
cache_columns = [(x, name, scale(i, 20, cache)) for i, (x, name, _) in enumerate(columns)]


def axes(top, columns, heading):
    label(38, top, heading, 17, muted, True)
    label(247, top, "Writes", 16, muted, True, "end")
    for x, name, maximum in columns:
        label(x, top, name, 18, ink, True)
        label(x + 243, top + 28, "Go ÷ Blood", 13, "#076453", True, "middle")
        for fraction in (0, 0.5, 1):
            label(x + 130 * fraction, top + 28, f"{maximum * fraction:g}", 14, muted, False, "middle")


def group(top, heading, data, columns):
    rect(27, top, 1126, 28, "#edf2f4", 3)
    label(38, top + 19, heading, 13, muted, True)
    for i, (name, repairs, *values) in enumerate(data):
        y = top + 28 + i * 55
        label(38, y + 33, name, 17, ink, True)
        label(247, y + 33, repairs, 16, muted, False, "end")
        rect(32, y + 54, 1116, 1, faint)
        for j, (x, _, maximum) in enumerate(columns):
            for tick in (0, 65, 130):
                rect(x + tick, y, 1, 54, rule if tick == 0 else faint)
            pair = values[2 * j:2 * j + 2]
            favors_blood = pair[0] >= pair[1]
            rect(x + 208, y + 12, 70, 31, "#e1f3ed" if favors_blood else "#e2eef6", 5)
            label(x + 243, y + 33, ratio(*pair), 17, "#076453" if favors_blood else go, True, "middle")
            for k, color in enumerate((go, blood)):
                value = values[j * 2 + k]
                assert 0 <= value <= maximum, "Expand the column scale to fit new results"
                rect(x, y + 10 + k * 21, 130 * value / maximum, 13, color, 2)
                label(x + 196, y + 22 + k * 21, f"{value:.2f}", 16, color, True, "end")


axes(421, columns, "Workload")
for top, heading, data in [(460, "ONE-SHOT RUNS", runs), (826, "OPEN WATCH", watches),
                           (964, "MANAGER   /   MULTIPLE SUBSCRIPTIONS", manager),
                           (1055, "MANAGER   /   ONE CHANGE WAKES 1,000 ROOTS", fanout),
                           (1146, "OPERATOR   /   FINALIZER, OWNED CONFIGMAP AND STATUS", operator)]:
    group(top, heading, data, columns)

label(38, 1280, "Large fan-out", 26, ink, True)
label(310, 1278, "One change wakes 10,000 roots   ·   Four workers   ·   Separate scales below", 17, muted, True)
axes(1320, large_columns, "Workload")
group(1359, "MANAGER   /   LIVE READ AND OPTIMISTIC REPAIR FOR EVERY SUBSCRIBER", scale_fanout, large_columns)

label(38, 1494, "Cache startup", 26, ink, True)
label(310, 1492, "5,000 ConfigMaps   ·   20 pages or one stream   ·   One worker   ·   Separate scales below", 17, muted, True)
axes(1534, cache_columns, "Source, fields")
group(1573, "MANAGER   /   KEEP OR STRIP MANAGED FIELDS, PROCESS ONE LIVE CHANGE AND EXIT", cache, cache_columns)
label(38, 1844, "Elapsed time covers startup through exit except for the watch, subscription and fan-out bursts, which end with the last patch.", 16, muted)
label(38, 1867, "The first 12 workloads use four workers. CPU and peak RSS cover the full process. The local HTTP fixture is excluded.", 16, muted)
svg.append("</svg>")
target = root / "benchmarks" / "controller.svg"
document = "\n".join(svg) + "\n"


def trial_chart(sample):
    """Show every measured pair so a single unusual process stays visible."""
    parts = [
        '<svg xmlns="http://www.w3.org/2000/svg" width="1180" height="700" viewBox="0 0 1180 700" role="img" aria-labelledby="title desc">',
        '<title id="title">Go and Blood at 10,000 objects, all eleven trials</title>',
        '<desc id="desc">The upper row shows one converged cached list. The lower row shows repair fan-out. '
        'Each panel includes the medians and eleven pairs of vertical bars starting at zero. '
        'Go is on the left of each pair. The table in BENCHMARKS.md gives the percentile ranges.</desc>',
    ]

    def box(x, y, width, height, color, radius=0):
        parts.append(f'<rect x="{x}" y="{y:.2f}" width="{width}" height="{height:.2f}" rx="{radius}" fill="{color}"/>')

    def text(x, y, value, size=16, color=ink, bold=False, align="start"):
        weight = "bold" if bold else "normal"
        parts.append(f'<text x="{x}" y="{y}" font-family="Arial" font-size="{size}" font-weight="{weight}" '
                     f'fill="{color}" text-anchor="{align}">{escape(str(value))}</text>')

    box(0, 0, 1180, 700, "#ffffff")
    text(32, 34, "LOCAL HTTP FIXTURE     /     11 TRIALS PER BINARY", 14, muted, True)
    text(30, 80, "10,000 objects", 40, ink, True)
    for x, name, color in [(831, "Go reference", go), (1010, "Blood", blood)]:
        box(x, 58, 15, 21, color, 2)
        text(x + 24, 76, name, 18, color, True)
    text(1148, 34, "Medians and Go ÷ Blood ratios", 16, muted, False, "end")

    for row, (case, heading, detail, clock, title) in enumerate((
        ("cache-10000-converged", "Cached ConfigMaps", "Already converged, no writes", "wall_ms", "Wall time · ms"),
        ("fanout-10000", "Dependent roots", "One change, 10,000 live reads and 10,000 writes", "watch_ms", "Burst time · ms"),
    )):
        top = 108 + 276 * row
        box(24, top, 1132, 39, "#edf2f4", 5)
        text(38, top + 26, heading, 20, ink, True)
        text(1142, top + 26, detail, 17, muted, False, "end")
        for col, (metric, caption) in enumerate(((clock, title), ("cpu_ms", "CPU time · ms"), ("peak_MiB", "Peak RSS · MiB"))):
            values = [[sample[case, binary, i][metric] for i in range(1, 12)] for binary in benchmark["BINS"]]
            m = [sorted(v)[5] for v in values]
            bound = max(map(max, values))
            step = 10 ** (len(str(int(bound))) - 1) if bound >= 10 else 1
            ceiling = max(1, ceil(bound * 2 / step)) * step / 2
            x, baseline = 38 + 381 * col, top + 224
            if col:
                box(x - 22, top + 58, 1, 194, faint)
            text(x, top + 76, caption, 20, ink, True)
            text(x + 338, top + 76, ratio(*m), 20, ink, True, "end")
            text(x, top + 104, f"Go  {m[0]:.2f}", 17, go, True)
            text(x + 171, top + 104, f"Blood  {m[1]:.2f}", 17, blood, True)
            for fraction in (0, 0.5, 1):
                y = baseline - 98 * fraction
                box(x + 52, y, 286, 1, rule if fraction == 0 else faint)
                text(x + 43, y + 5, f"{ceiling * fraction:g}", 14, muted, False, "end")
            for i in range(11):
                center = x + 65 + i * 26
                for j, color in enumerate((go, blood)):
                    value = values[j][i]
                    h = 98 * value / ceiling
                    parts.append(f'<g><title>{caption}, trial {i + 1}, {("Go", "Blood")[j]} {value:.3f}</title>')
                    box(center - 9 + j * 10, baseline - h, 8, h, color, 1)
                    parts.append("</g>")
                text(center, baseline + 21, i + 1, 13, muted, False, "middle")
    text(38, 679, "Each pair shows the same trial number. Run order alternates. Each panel starts at zero and uses its own scale.", 17, muted)
    return "\n".join([*parts, "</svg>", ""])


trials = trial_chart(samples)
if __name__ == "__main__":
    target.write_text(document)
    (target.parent / "trials.svg").write_text(trials)
