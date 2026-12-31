package conformance

import (
	"bytes"
	"io"
	"math"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// Process metrics describe the entire host, even when two controllers
// subscribe to the same cache. Inspect actual HTTP responses so a second
// registration cannot introduce another series or a per-controller label.
func TestProcessMetrics(t *testing.T) {
	binary := clientBinary(t)
	const (
		cpuName   = "process_cpu_seconds_total"
		rssName   = "process_resident_memory_bytes"
		discovery = "/apis/lab.example/v1"
	)
	for _, mode := range []string{"dedicated", "shared-probes"} {
		t.Run(mode, func(t *testing.T) {
			a, _, addr := observedManager(t, binary, devController+" "+ownerController+sharedFlags, mode == "shared-probes")
			scrape := func() float64 {
				t.Helper()
				response := readRuntimeMetrics(addr)
				if response.err != nil {
					t.Fatal(response.err)
				}
				parser := expfmt.NewTextParser(model.LegacyValidation)
				families, err := parser.TextToMetricFamilies(bytes.NewReader(response.body))
				if err != nil {
					t.Fatal(err)
				}
				for name := range families {
					if strings.HasPrefix(name, "process_") && name != cpuName && name != rssName {
						t.Fatalf("unexpected process metric %q", name)
					}
				}
				cpu, rss := families[cpuName], families[rssName]
				if cpu == nil || cpu.GetHelp() != "Total user and system CPU time spent in seconds." ||
					cpu.GetType().String() != "COUNTER" || len(cpu.Metric) != 1 || len(cpu.Metric[0].Label) != 0 || cpu.Metric[0].Counter == nil {
					t.Fatalf("want exactly one unlabelled %s counter with the process collector's HELP", cpuName)
				}
				if rss == nil || rss.GetHelp() != "Resident memory size in bytes." ||
					rss.GetType().String() != "GAUGE" || len(rss.Metric) != 1 || len(rss.Metric[0].Label) != 0 || rss.Metric[0].Gauge == nil {
					t.Fatalf("want exactly one unlabelled %s gauge with the process collector's HELP", rssName)
				}
				size := rss.Metric[0].Gauge.GetValue()
				// Wide bounds catch pages or KiB reported as bytes, and
				// conversion overflow, without depending on an allocator.
				if math.IsNaN(size) || math.IsInf(size, 0) || math.Trunc(size) != size || size < 256<<10 || size > 256<<30 {
					t.Fatalf("implausible resident memory in bytes: %g", size)
				}
				seconds := cpu.Metric[0].Counter.GetValue()
				if math.IsNaN(seconds) || math.IsInf(seconds, 0) || seconds < 0 {
					t.Fatalf("invalid CPU seconds: %g", seconds)
				}
				return seconds
			}
			held := a.expect("GET", discovery, nil)
			first := scrape()
			io.WriteString(held.ResponseWriter, groupDiscovery)
			close(held.done)
			a.discover(discovery, groupDiscovery, people)
			a.page("").ok(personList("start"))
			w := a.watch("start")
			last := scrape()
			if last < first {
				t.Fatalf("CPU regressed across cache startup: %g to %g", first, last)
			}
			// A fresh Linux process can initially report zero CPU or
			// repeated values within a clock tick. Supply real work by
			// scraping until the counter advances while the watch is open.
			start := last
			until := time.Now().Add(4 * time.Second)
			for i := 0; i < 512 && time.Now().Before(until); i++ {
				now := scrape()
				if now < last {
					t.Fatalf("CPU regressed on scrape %d: %g to %g", i, last, now)
				}
				last = now
				if i >= 7 && last > start {
					break
				}
			}
			if last <= start {
				t.Fatalf("no CPU growth during repeated active scrapes: %g", start)
			}
			stopManager(a, syscall.SIGTERM, w)
			// The child's final OS accounting includes cleanup after
			// the final sample. Allow for coarse process clock ticks.
			state := a.cmd.ProcessState
			total := (state.UserTime() + state.SystemTime()).Seconds()
			if last > total+0.05 {
				t.Fatalf("reported CPU %gs exceeds final process CPU %gs", last, total)
			}
		})
	}
}
