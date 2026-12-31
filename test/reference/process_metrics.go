package main

import (
	"fmt"
	"io"
	"strconv"
	"sync"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Process state is global across managers. Build a private registry only on
// the first metrics scrape, never during startup or health checks.
var processMetricsRegistry = sync.OnceValue(func() *prometheus.Registry {
	registry := prometheus.NewRegistry()
	registry.MustRegister(collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	return registry
})

func writeProcessMetrics(w io.Writer, family func(string, string, string)) {
	// Skip unavailable readings without dropping controller metrics. Expose
	// only these two unlabelled samples, even if the collector grows.
	readings, err := processMetricsRegistry().Gather()
	if err != nil {
		return
	}
	for _, f := range readings {
		if len(f.Metric) != 1 || len(f.Metric[0].Label) != 0 {
			continue
		}
		m := f.Metric[0]
		switch f.GetName() {
		case "process_cpu_seconds_total":
			family(f.GetName(), "counter", f.GetHelp())
			fmt.Fprintf(w, "%s %s\n", f.GetName(), strconv.FormatFloat(m.GetCounter().GetValue(), 'f', -1, 64))
		case "process_resident_memory_bytes":
			family(f.GetName(), "gauge", f.GetHelp())
			fmt.Fprintf(w, "%s %.0f\n", f.GetName(), m.GetGauge().GetValue())
		}
	}
}
