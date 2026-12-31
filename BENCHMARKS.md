# Go and Blood controller benchmarks

Blood provisioned **100 Greetings in 11.97 ms**. Go took **23.32 ms** for the
same 300 writes. The Go to Blood ratios were **1.95× for elapsed time**,
**3.28× for CPU time** and **4.14× for peak memory**.
At 10,000 cached ConfigMaps, Blood peaked at **9.80 MiB** and Go at
**46.33 MiB**, a ratio of **4.73×**.

Each multiplier divides Go’s unrounded median by Blood’s. Binary size ratios
use exact byte counts. These results were measured on December 31, 2026.

![Go and Blood controller benchmarks showing ratios for binary sizes, elapsed time, CPU time and peak RSS for all sixteen workloads](benchmarks/controller.svg)

The [352 individual runs](benchmarks/controller.csv) include all 11 trials
per workload and binary after warm-up. Each row keeps the same process’s
elapsed time, watch interval, CPU time and peak RSS together. A zero
`watch_ms` means the workload reports total elapsed time.

The timed binaries are the project’s Go reference and native Blood `controller-lab` executable.
Both include resource discovery, the manager, operator example and webhooks.
Go links Kubernetes client libraries and uses typed Kubernetes objects.
Blood uses native HTTP/1.1 and gzip. Both talk to a local HTTP fixture.
The comparison excludes TLS, authentication, admission and storage latency.
For a comparison with an **upstream controller-runtime manager**,
see the separate [live Kubernetes measurements](benchmarks/LIVE.md).
They include the API server, TLS, discovery, RBAC and persistent storage.

[![Startup, updates, CPU, peak RSS and executable size with a real local API server](benchmarks/live.svg)](benchmarks/LIVE.md)

## Binary sizes

| Build | Bytes | MiB |
| --- | ---: | ---: |
| Go reference | 44,215,874 | 42.17 |
| Go reference with `-ldflags="-s -w"` | 30,100,274 | 28.71 |
| Blood `controller-lab` | 7,247,947 | 6.91 |

The default Makefile builds were timed. The stripped Go build is a separate
size comparison. Sizes exclude installed tools and shared system libraries.

## One-shot runs

Each row includes process startup, one LIST, processing and exit. Live mode
does one GET per object. Cached mode uses the LIST and does no per-object
GETs. Each repair requires one optimistic PATCH. In the cached one-shot
sample, both implementations keep a key and resource version for a
converged or ineligible object while scanning the snapshot. Pending work
and same-version duplicates retain complete objects. This optimization
does not apply to a watch or shared cache.

| Objects and mode | Repairs | Go wall ms | Blood wall ms | Go CPU ms | Blood CPU ms | Go peak MiB | Blood peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Empty LIST | 0 | 7.74 | 2.63 | 7.58 | 1.83 | 23.05 | 4.78 |
| 100 live | 10 | 12.57 | 5.53 | 18.99 | 5.18 | 26.59 | 5.53 |
| 100 cached | 10 | 9.25 | 3.50 | 11.03 | 2.71 | 25.62 | 5.59 |
| 100 cached | 100 | 12.73 | 5.45 | 20.45 | 5.15 | 27.75 | 5.98 |
| 1,000 live | 100 | 42.21 | 22.55 | 113.75 | 34.25 | 30.59 | 5.91 |
| 10,000 cached | 0 | 36.85 | 26.40 | 44.93 | 24.18 | 46.33 | 9.80 |

## Open watch

The server waits for a watch after an empty LIST and delivers a burst of
distinct ADDED events. Each requires one repair. Burst time runs from
sending the events through receiving and checking the final PATCH. The
fixture then closes the stream, verifies the resumed version and stops the
controller with a 403. The reconnect delay is outside the burst interval.
CPU time and peak RSS include the whole process, including startup and
reconnect.

| Events | Go burst ms | Blood burst ms | Go CPU ms | Blood CPU ms | Go peak MiB | Blood peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 8.50 | 4.09 | 57.57 | 16.79 | 28.33 | 6.17 |
| 1,000 | 41.56 | 24.68 | 162.88 | 49.74 | 33.11 | 8.16 |

## Manager subscriptions

The [manager fixture](test/integration/manager_resources_test.go) uses a seed
Person to load 1,000 ConfigMaps and open both watches before timing.
It then sends 1,000 more Persons. Each subscribes to two names, two team
keys and one zone. One name overlaps a team key, so each PATCH must report
exactly four distinct matches. The fixture checks the resource version,
one repair per root, a single LIST and watch per collection, and no
per-object ConfigMap GETs.

| Roots | Go burst ms | Blood burst ms | Go CPU ms | Blood CPU ms | Go peak MiB | Blood peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 31.30 | 19.47 | 131.58 | 43.18 | 40.33 | 17.22 |

Burst time ends when the final PATCH is validated. CPU and peak RSS include
startup, discovery, index construction, the seed repair and shutdown.

## Manager fan-out

After all subscriptions have converged, adding one ConfigMap wakes every
root in the test. Each root requires a live GET and a new optimistic PATCH.
The timed burst begins with this one secondary event. The fixture checks
every root, rejects duplicate reads and repairs, and limits accepted TCP
connections to 32. The CPU and peak RSS columns cover both phases.

| Roots | Go burst ms | Blood burst ms | Go CPU ms | Blood CPU ms | Go peak MiB | Blood peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 45.86 | 30.10 | 269.98 | 90.79 | 43.56 | 18.11 |
| 10,000 | 472.88 | 310.23 | 2592.93 | 908.66 | 156.30 | 101.62 |

At 10,000 roots, the Go to Blood ratios were **1.52×** for the burst,
**2.85×** for CPU and **1.54×** for peak memory. For a quick, single-run
10,000-root stress check, run `make bench-scale`.

## Variation at 10,000 objects

The cached workload processes one already-converged collection. The
fan-out workload keeps 10,000 subscriptions active while one change
triggers 10,000 live reads and 10,000 writes. Peak RSS includes the
entire process in both cases. Burst latency covers the triggered work.

![Elapsed time, CPU and peak RSS in each of the 11 trials at 10,000 objects](benchmarks/trials.svg)

<!-- 10k:start -->
| Workload | Measurement | Go median [p10–p90] | Blood median [p10–p90] | Go ÷ Blood |
| --- | --- | ---: | ---: | ---: |
| Cached objects | Wall ms | 36.85 [36.33–37.74] | 26.40 [25.77–26.82] | 1.40× |
| Cached objects | CPU ms | 44.93 [44.53–45.92] | 24.18 [24.06–24.70] | 1.86× |
| Cached objects | Peak MiB | 46.33 [45.84–48.28] | 9.80 [9.72–9.80] | 4.73× |
| Dependent roots | Burst ms | 472.88 [465.03–483.13] | 310.23 [305.74–315.00] | 1.52× |
| Dependent roots | CPU ms | 2592.93 [2542.88–2651.02] | 908.66 [887.58–921.34] | 2.85× |
| Dependent roots | Peak MiB | 156.30 [155.56–157.45] | 101.62 [98.88–102.55] | 1.54× |
<!-- 10k:end -->

Ranges show the second smallest and second largest results from 11
fresh processes. Each multiple divides the two medians. A ratio above
1 means Blood used less time or memory for that measurement.

## Operator provisioning

The [operator fixture](test/integration/operator_resources_test.go) lists 100
unlabelled Greetings. Each needs a finalizer PATCH, a delayed live GET,
a ConfigMap GET and POST, then a status PATCH. Both executables must
preserve unrelated fields and pass the same owner and revision checks.
Timing includes process startup and shutdown. The sample uses its default
status fields with optional conditions and Event recording disabled.

| Roots | Writes | Go wall ms | Blood wall ms | Go CPU ms | Blood CPU ms | Go peak MiB | Blood peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 300 | 23.32 | 11.97 | 44.07 | 13.44 | 28.66 | 6.92 |

## Cache field ownership

The [cache fixture](test/integration/transform_resources_test.go) reads 5,000
ConfigMaps with 2,599 bytes of `metadata.managedFields` per object from
seven field managers. The paged runs receive 21,246,127 LIST bytes in
20 pages. The streaming runs receive the same objects as 5,000 initial
`ADDED` events and a synchronization bookmark, totaling 21,374,050 bytes.
The first live change arrives on the same connection.

All four modes use one worker and the current binaries. “Strip” enables
`--strip-managed-fields` before caching. Each run must repair the first
object after the live change, issue exactly 23 requests for paged mode
or three for streaming, and exit cleanly on SIGTERM. The timer includes
startup, discovery, loading the cache, the live update and shutdown.

| Cache mode | Writes | Go wall ms | Blood wall ms | Go CPU ms | Blood CPU ms | Go peak MiB | Blood peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| Paged, keep | 1 | 176.36 | 142.79 | 205.28 | 135.64 | 115.92 | 81.55 |
| Paged, strip | 1 | 192.74 | 140.75 | 220.16 | 134.08 | 60.72 | 42.50 |
| Stream, keep | 1 | 186.98 | 95.97 | 218.85 | 93.91 | 120.67 | 80.95 |
| Stream, strip | 1 | 203.35 | 86.45 | 237.41 | 84.63 | 60.66 | 41.75 |

Stripping field ownership reduced peak RSS by **48% in Blood** and **48% in Go**
with paged lists. With streaming lists the reductions were **48%** and **50%**, respectively. Only enable it for reconcilers that can do without ownership
history in the cache. A direct GET still returns the full object.

## Reproduce

Run `make check-benchmarks` to recompute the medians, ratios and charts in
both reports from the published CSV files and binary size table. This
offline check needs only Python 3.9 or later.

Use `make bench-report` to rebuild both binaries, measure all 16 workloads
and regenerate this report, raw CSV and chart with Python 3.9 or later. Run
`python3 scripts/benchmark-charts.py` to redraw only the figure.

To measure without changing files, run `make bench` and `make bench-transform`
on macOS or Linux. In shells that restrict loopback inside Make, run these
commands separately from the project root.

```sh
mkdir -p .build
go build -C test -o ../.build/reference ./reference
go build -C test -ldflags="-s -w" -o ../.build/reference-stripped ./reference
wc -c .build/reference-stripped
make controller-lab
go test -C test -tags=resources -run '^(TestResources|TestTransformResources)$' -count=1 -v ./integration
```

Measured on macOS 27.4 arm64 with Go 1.27.5, controller-runtime v0.25.3
and Blood 0.0.25. The host reported Apple M5, 10 logical CPUs, 16.0 GiB RAM. Operator sources matched Git revision `acdb563ee531`. The [harness](test/integration/resources_test.go) uses four
workers for the first twelve workloads, an empty PATH and no injected
network delay. It checks read counts, object identity, desired values
and resource versions.
Both binaries get a warm-up run followed by 11 fresh processes per
workload, alternating which binary runs first. For the cache experiment,
the harness rotates which of the four modes goes first. Reported metrics are
independent medians. Wall time is elapsed time, CPU is user plus system
time summed across threads, and peak RSS is the maximum resident set
reported at process exit. CPU and memory exclude the fixture. The
10,000-object peak includes decoding and cache construction, so it does
not establish steady-state cache size.
