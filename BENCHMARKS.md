# Go and Blood controller benchmarks

Blood provisioned **100 Greetings in 12.31 ms**. Go took **23.76 ms** for the
same 300 writes. The Go to Blood ratios were **1.93× for elapsed time**,
**3.19× for CPU time** and **4.39× for peak memory**.
At 10,000 cached ConfigMaps, Blood peaked at **9.55 MiB** and Go at
**46.75 MiB**, a ratio of **4.90×**.

Each multiplier divides Go’s measurement by Blood’s. Binary size ratios
use exact byte counts. These results were measured on December 30, 2026.

![Go and Blood controller benchmarks showing ratios for binary sizes, elapsed time, CPU time and peak RSS for all sixteen workloads](benchmarks/controller.svg)

The timed binaries are the project’s Go reference and native Blood mirror.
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
| Go reference | 43,348,210 | 41.34 |
| Go reference with `-ldflags="-s -w"` | 29,521,042 | 28.15 |
| Blood mirror | 6,403,347 | 6.11 |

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
| Empty LIST | 0 | 8.30 | 2.66 | 8.00 | 1.89 | 23.69 | 4.48 |
| 100 live | 10 | 12.68 | 5.35 | 20.14 | 5.05 | 27.27 | 5.23 |
| 100 cached | 10 | 9.32 | 3.46 | 11.17 | 2.59 | 26.19 | 5.31 |
| 100 cached | 100 | 12.65 | 5.30 | 20.73 | 5.09 | 28.17 | 5.67 |
| 1,000 live | 100 | 43.68 | 22.70 | 117.13 | 34.40 | 30.84 | 5.58 |
| 10,000 cached | 0 | 36.49 | 26.44 | 44.79 | 24.32 | 46.75 | 9.55 |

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
| 100 | 8.79 | 4.46 | 63.44 | 17.34 | 29.00 | 5.84 |
| 1,000 | 41.62 | 24.34 | 162.27 | 48.71 | 33.77 | 7.86 |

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
| 1,000 | 31.75 | 19.69 | 132.83 | 43.86 | 40.62 | 16.86 |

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
| 1,000 | 47.25 | 30.70 | 274.40 | 92.00 | 43.95 | 17.58 |
| 10,000 | 477.08 | 317.05 | 2613.58 | 924.10 | 157.20 | 101.56 |

At 10,000 roots, the Go to Blood ratios were **1.50×** for the burst,
**2.83×** for CPU and **1.55×** for peak memory. For a quick, single-run
10,000-root stress check, run `make bench-scale`.

## Operator provisioning

The [operator fixture](test/integration/operator_resources_test.go) lists 100
unlabelled Greetings. Each needs a finalizer PATCH, a delayed live GET,
a ConfigMap GET and POST, then a status PATCH. Both executables must
preserve unrelated fields and pass the same owner and revision checks.
Timing includes process startup and shutdown. The sample uses its default
status fields with optional conditions and Event recording disabled.

| Roots | Writes | Go wall ms | Blood wall ms | Go CPU ms | Blood CPU ms | Go peak MiB | Blood peak MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 100 | 300 | 23.76 | 12.31 | 43.66 | 13.69 | 29.31 | 6.67 |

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
| Paged, keep | 1 | 177.22 | 143.37 | 209.22 | 135.93 | 116.25 | 81.39 |
| Paged, strip | 1 | 193.12 | 141.72 | 220.67 | 135.09 | 60.95 | 42.20 |
| Stream, keep | 1 | 187.11 | 96.09 | 216.49 | 93.71 | 110.42 | 80.62 |
| Stream, strip | 1 | 201.66 | 86.32 | 234.15 | 84.40 | 60.69 | 41.47 |

Stripping field ownership reduced peak RSS by **48% in Blood** and **48% in Go**
with paged lists. With streaming lists the reductions were **49%** and **45%**, respectively. Only enable it for reconcilers that can do without ownership
history in the cache. A direct GET still returns the full object.

## Reproduce

Use `make bench-report` to rebuild both binaries, measure all 16 workloads
and regenerate this report and chart with Python 3.10 or later. Run
`python3 scripts/benchmark-charts.py` to redraw only the figure.

To measure without changing files, run `make bench` and `make bench-transform`
on macOS or Linux. In shells that restrict loopback inside Make, run these
commands separately from the project root.

```sh
mkdir -p .build
go build -C test -o ../.build/reference ./reference
go build -C test -ldflags="-s -w" -o ../.build/reference-stripped ./reference
wc -c .build/reference-stripped
make mirror
go test -C test -tags=resources -run '^(TestResources|TestTransformResources)$' -count=1 -v ./integration
```

Measured on macOS 27.4 arm64 with Go 1.27.5, controller-runtime v0.25.3
and Blood 0.0.25. The [harness](test/integration/resources_test.go) uses four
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
