# Go and Blood controller benchmarks

Blood provisioned **100 Greetings in 14.48 ms**. Go took **28.30 ms** for the
same 300 writes. The Go to Blood ratios were **1.95× for elapsed time**,
**3.26× for CPU time** and **4.40× for peak memory**.
At 10,000 cached ConfigMaps, Blood peaked at **9.48 MiB** and Go at
**46.67 MiB**, a ratio of **4.92×**.

Each multiplier divides Go’s measurement by Blood’s. Binary size ratios
use exact byte counts. These results were measured on December 30, 2026.

![Go and Blood controller benchmarks showing ratios for binary sizes, elapsed time, CPU time and peak RSS for all sixteen workloads](benchmarks/controller.svg)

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
| Go reference | 43,348,210 | 41.34 |
| Go reference with `-ldflags="-s -w"` | 29,521,042 | 28.15 |
| Blood `controller-lab` | 6,403,387 | 6.11 |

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
| Empty LIST | 0 | 7.91 | 2.56 | 7.67 | 1.79 | 23.62 | 4.42 |
| 100 live | 10 | 12.56 | 5.48 | 18.56 | 5.14 | 27.25 | 5.31 |
| 100 cached | 10 | 9.61 | 3.73 | 11.51 | 2.79 | 26.25 | 5.39 |
| 100 cached | 100 | 13.10 | 5.45 | 21.25 | 5.30 | 28.08 | 5.75 |
| 1,000 live | 100 | 50.04 | 26.29 | 134.88 | 38.93 | 31.09 | 5.64 |
| 10,000 cached | 0 | 40.08 | 29.42 | 50.21 | 27.11 | 46.67 | 9.48 |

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
| 100 | 8.29 | 3.68 | 55.55 | 11.61 | 28.95 | 5.92 |
| 1,000 | 37.52 | 21.99 | 137.99 | 41.42 | 33.34 | 7.91 |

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
| 1,000 | 31.32 | 19.74 | 132.77 | 43.67 | 40.72 | 16.86 |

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
| 1,000 | 49.09 | 31.42 | 281.33 | 93.90 | 43.91 | 17.50 |
| 10,000 | 571.50 | 358.84 | 3074.68 | 1068.70 | 157.27 | 103.12 |

At 10,000 roots, the Go to Blood ratios were **1.59×** for the burst,
**2.88×** for CPU and **1.53×** for peak memory. For a quick, single-run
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
| 100 | 300 | 28.30 | 14.48 | 54.14 | 16.62 | 29.47 | 6.70 |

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
| Paged, keep | 1 | 177.90 | 144.55 | 208.69 | 137.21 | 114.67 | 81.36 |
| Paged, strip | 1 | 196.37 | 141.89 | 222.73 | 135.43 | 60.80 | 42.23 |
| Stream, keep | 1 | 188.00 | 96.74 | 218.09 | 94.66 | 112.05 | 80.66 |
| Stream, strip | 1 | 208.11 | 86.99 | 243.13 | 84.99 | 61.28 | 41.50 |

Stripping field ownership reduced peak RSS by **48% in Blood** and **47% in Go**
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
make controller-lab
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
