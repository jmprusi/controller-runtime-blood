//go:build envtest

package integration

import (
	"fmt"
	"net/http"
	"reflect"
	"testing"
)

// The upstream registry survives go test -count and is shared by all
// managers in the process. Compare increments around a known pair of API
// requests, after the admission plugin configurations have propagated.
type admissionPoint struct {
	Total  float64
	Bounds []float64
}

func observeAdmission(t *testing.T, run *operatorRun, client *http.Client, address string, before map[string]admissionPoint) map[string]admissionPoint {
	t.Helper()
	var result map[string]admissionPoint
	awaitOperator(t, run, "admission metrics", func() (bool, string) {
		all, ok := readPrometheus(t, client, address)
		if !ok {
			return false, "metrics unavailable"
		}
		result = map[string]admissionPoint{}
		for _, path := range []string{"/mutate-greetings", "/validate-greetings"} {
			var point admissionPoint
			var count uint64
			var active float64
			seen := map[string]bool{}
			for suffix, kind := range map[string]string{
				"requests_total": "COUNTER", "requests_in_flight": "GAUGE", "latency_seconds": "HISTOGRAM",
			} {
				family := all["controller_runtime_webhook_"+suffix]
				if family == nil {
					return false, "missing " + suffix
				}
				if family.GetType().String() != kind {
					t.Fatalf("unexpected type for %s: %v", suffix, family.GetType())
				}
				for _, m := range family.GetMetric() {
					labels := map[string]string{}
					for _, label := range m.GetLabel() {
						labels[label.GetName()] = label.GetValue()
					}
					if labels["webhook"] != path {
						continue
					}
					key := suffix
					want := map[string]string{"webhook": path}
					switch suffix {
					case "requests_total":
						code := labels["code"]
						want["code"] = code
						key += code
						switch code {
						case "200":
							point.Total = m.GetCounter().GetValue()
						case "500":
							if m.GetCounter().GetValue() != 0 {
								t.Fatalf("internal error reported on %s", path)
							}
						default:
							t.Fatalf("unexpected HTTP status series on %s: %s", path, code)
						}
					case "requests_in_flight":
						active = m.GetGauge().GetValue()
					case "latency_seconds":
						h := m.GetHistogram()
						count = h.GetSampleCount()
						point.Bounds = histogramBounds(t, h)
					}
					if seen[key] || !reflect.DeepEqual(labels, want) || len(m.GetLabel()) != len(want) {
						t.Fatalf("unexpected %s series: %v", key, labels)
					}
					seen[key] = true
				}
			}
			if len(seen) != 4 || active != 0 || count < 2 || float64(count) != point.Total {
				return false, fmt.Sprintf("%s series %v, active=%g latency count=%d total=%g", path, seen, active, count, point.Total)
			}
			// A rejected object yields HTTP 422 at the Kubernetes API and a
			// successful AdmissionReview (HTTP 200) at the webhook.
			if before != nil {
				if delta := point.Total - before[path].Total; delta != 2 {
					return false, fmt.Sprintf("%s: expected exactly two more 200 responses, got %g", path, delta)
				}
				if !reflect.DeepEqual(point.Bounds, before[path].Bounds) {
					t.Fatalf("%s changed latency bounds", path)
				}
			}
			result[path] = point
		}
		return true, ""
	})
	return result
}
