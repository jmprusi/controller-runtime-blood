"""Verify the benchmark log before publishing measurements or redrawing charts."""
import csv
from pathlib import Path
import re
import runpy
import tempfile
import unittest

SCRIPTS = Path(__file__).resolve().parent
ROOT = SCRIPTS.parent
BENCH = ROOT / "benchmarks"
report = runpy.run_path(str(SCRIPTS / "benchmark-report.py"))
live = runpy.run_path(str(SCRIPTS / "benchmark-live.py"))


class ProcessSamples(unittest.TestCase):
    def setUp(self):
        self.summary = {}
        self.log = []
        for cases in report["SECTIONS"].values():
            for case in cases:
                for binary in report["BINS"]:
                    watch = case.startswith(("watch-", "manager-", "fanout-"))
                    self.summary[case, binary] = {
                        "wall_ms": "6.00", "cpu_ms": "7.00", "peak_MiB": "8.00",
                    }
                    if watch:
                        self.summary[case, binary]["watch_ms"] = "3.00"
                    for i in range(1, 12):
                        self.log.append(
                            f'    resources_test.go:1: sample workload="{case}" '
                            f'binary="../../.build/{binary}" trial={i} '
                            f'wall_ms={i} watch_ms={i / 2 if watch else 0} cpu_ms={13-i} peak_MiB={i+2}'
                        )

    def parse(self, lines):
        return report["process_samples"]("\n".join(lines), self.summary)

    def test_trial_identity(self):
        samples = self.parse(reversed(self.log))
        self.assertEqual(len(samples), 352)
        with tempfile.TemporaryDirectory() as work:
            path = Path(work) / "samples.csv"
            report["write_samples"](path, samples)
            self.assertEqual(report["read_samples"](path), samples)
            with path.open(newline="") as source:
                rows = list(csv.DictReader(source))
        self.assertEqual(len(rows), len(samples))
        for row in rows:
            i = int(row["trial"])
            self.assertEqual(float(row["wall_ms"]), i)
            self.assertEqual(float(row["cpu_ms"]), 13 - i)
            self.assertEqual(float(row["peak_MiB"]), i + 2)

    def test_large_workload_ranges_and_clock(self):
        samples = self.parse(self.log)
        for i in range(1, 12):
            samples["fanout-10000", "controller-lab", i]["watch_ms"] *= 2
        table = report["large_workloads"](samples)
        self.assertIn("Cached objects | Wall ms | 6.00 [2.00–10.00]", table)
        self.assertIn("Dependent roots | Burst ms | 3.00 [1.00–5.00] | 6.00 [2.00–10.00] | 0.50×", table)
        self.assertIn("Peak MiB | 8.00 [4.00–12.00]", table)

    def test_invalid_or_incomplete_series(self):
        first, *rest = self.log
        for line in (None, first + "\n" + first, first.replace("trial=1", "trial=0"),
                     first.replace("cpu_ms=12", "cpu_ms=NaN"), first.replace("peak_MiB=3", "peak_MiB=-1"),
                     first.replace("watch_ms=0", "watch_ms=inf"), first.replace("trial=1", "run=1"),
                     first.replace("watch_ms=0", "watch_ms=1"), first.replace("wall_ms=1", "wall_ms=0")):
            with self.subTest(line=line), self.assertRaises(ValueError):
                self.parse(rest if line is None else [line, *rest])

    def test_wrong_median(self):
        self.summary["empty", "reference"]["cpu_ms"] = "7.01"
        with self.assertRaisesRegex(ValueError, "summary mismatch"):
            self.parse(self.log)


class LiveSamples(unittest.TestCase):
    def setUp(self):
        self.rows = []
        for i in range(11):
            for j in range(2):
                k = (i + j + 1) % 2
                self.rows.append(dict(binary=live["BINS"][k], roots="100", run=str(i),
                                      cold_ms=1 + i, update_ms=12 - i, cpu_ms=2, peak_MiB=3,
                                      size_bytes=(2 - k) * 2**20))

    def test_population_and_percentiles(self):
        summary = live["summarize"](self.rows)
        self.assertEqual(summary["cold_ms"], [(2, 6, 10)] * 2)
        self.assertEqual(summary["update_ms"], [(3, 7, 11)] * 2)
        self.assertEqual(live["multiplier"](summary["size_MiB"]), "2.00×")

    def test_integrity(self):
        for rows in (self.rows[:-1], list(reversed(self.rows)), self.rows[1:] + [self.rows[0]]):
            with self.assertRaises(ValueError):
                live["summarize"](rows)
        for key, value in (("run", -1), ("binary", "unknown"), ("size_bytes", 1), ("cpu_ms", "nan"),
                           ("peak_MiB", 0), ("cold_ms", -2), ("roots", "10")):
            with self.subTest(key=key), self.assertRaises(ValueError):
                live["summarize"]([{**self.rows[0], key: value}, *self.rows[1:]])


class PublishedFigures(unittest.TestCase):
    def test_controller(self):
        chart = runpy.run_path(str(SCRIPTS / "benchmark-charts.py"))
        go, stripped, blood = chart["binary_bytes"]
        sizes = {"reference": go, "reference-stripped": stripped, "controller-lab": blood}
        self.assertGreater(go, stripped)
        self.assertGreater(min(sizes.values()), 0)
        text = (ROOT / "BENCHMARKS.md").read_text()
        self.assertEqual(report["render"](text, sizes, chart["samples"]), text)
        self.assertEqual(chart["document"], (BENCH / "controller.svg").read_text())
        self.assertEqual(chart["trials"], (BENCH / "trials.svg").read_text())
        import xml.etree.ElementTree as ET
        trial_plot = ET.fromstring(chart["trials"])
        bars = trial_plot.findall("{*}g/{*}rect")
        self.assertEqual(len(bars), 2 * 3 * 11 * 2)
        self.assertTrue(all(0 < float(bar.attrib["height"]) <= 98 for bar in bars))

    def test_live(self):
        with (BENCH / "live.csv").open(newline="") as source:
            data = csv.DictReader(source)
            self.assertEqual(data.fieldnames, live["COLUMNS"])
            results = live["summarize"](list(data))
        text = (BENCH / "LIVE.md").read_text()
        machine = re.search(
            r"Measured (\S+) on (macOS|Linux) (\S+) (\S+), Go (\S+),\n"
            r"controller-runtime (\S+), Blood (\S+)\.(?: ([^\n]+?))? For comparisons", text,
        )
        self.assertIsNotNone(machine)
        expected, short = live["render"](results, *machine.groups())
        self.assertEqual(expected, text)
        host = f"{machine[2]} {machine[4]}"
        self.assertEqual(live["chart"](results, host), (BENCH / "live.svg").read_text())
        readme = (ROOT / "README.md").read_text()
        self.assertEqual(readme.count("<!-- live-benchmark:start -->"), 1)
        self.assertEqual(readme.count("<!-- live-benchmark:end -->"), 1)
        self.assertIn("<!-- live-benchmark:start -->" + short + "<!-- live-benchmark:end -->", readme)


if __name__ == "__main__":
    unittest.main()
