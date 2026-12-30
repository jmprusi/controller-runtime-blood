# Live Kubernetes operator benchmark

Blood brought all 100 Greetings to Ready in **151.92 ms**. The upstream
Go manager took **345.78 ms**. After startup, the median times for
100 more changes were **78.56 ms** and **85.23 ms**, respectively.
The middle 80% of update times overlap. Treat the update ratio as an estimate for this run.

![Upstream Go and native Blood with a local Kubernetes API server](live.svg)

Each cell gives the median and the 10th–90th percentile range across
11 processes. Ratios divide the unrounded Go median by the Blood median.
A value above one means Blood used less time, memory or disk space.

| Measurement | Upstream Go | Blood | Go ÷ Blood |
| --- | ---: | ---: | ---: |
| Startup to Ready (ms) | 345.78 (343.15–352.37) | 151.92 (144.50–157.68) | **2.28×** |
| 100 updates to Ready (ms) | 85.23 (76.28–87.74) | 78.56 (73.66–86.10) | **1.08×** |
| Process CPU time (ms) | 277.21 (268.22–289.20) | 79.19 (78.05–80.06) | **3.50×** |
| Peak memory (MiB) | 37.52 (37.19–37.98) | 10.19 (9.94–10.33) | **3.68×** |
| Executable size (MiB) | 29.39 | 4.53 | **6.49×** |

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

Run `make bench-live` from the repository root with Python 3.10 or newer
and the [local control-plane tools](../scripts/setup-envtest.sh).
The first pair warms the control plane and is discarded. The next eleven
pairs alternate execution order. [All 22 measured runs](live.csv) retain
their execution order. Regenerate the report and figure from the log
with `python3 scripts/benchmark-live.py .build/benchmark-live.txt` while
the measured binaries are still in place.

Measured 2026-12-30 on macOS 27.4 arm64, Go 1.27.5,
controller-runtime v0.25.3, Blood 0.0.25. For comparisons with
the project's Go reference and the local HTTP fixture, see the
[controller and manager benchmarks](../BENCHMARKS.md).
