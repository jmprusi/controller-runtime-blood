//go:build envtest

package integration

import (
	"fmt"
	"io"
	"maps"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	crmetrics "sigs.k8s.io/controller-runtime/pkg/metrics"
)

// Compare the same manager and real resource operations with explicit
// backpressure on a watch handshake and an ordinary read. Every response
// after the first attempt for one unchanged URL belongs to the retry series.
type restReplay struct {
	sync.Mutex
	children, child   string
	handshakes, reads int
	pending           map[string]time.Time
	results           map[string]int
}

func newRESTReplay(collection, name string) *restReplay {
	return &restReplay{children: collection, child: collection + "/" + name, pending: map[string]time.Time{}, results: map[string]int{}}
}

func retryableRESTResponse(r *http.Response) bool {
	if r.Request.Method != "GET" || !(r.StatusCode == 429 || r.StatusCode >= 500 && r.StatusCode <= 599) {
		return false
	}
	values := r.Header.Values("Retry-After")
	if len(values) != 1 {
		return false
	}
	n, err := strconv.ParseUint(values[0], 10, 32)
	return err == nil && n <= 60
}

func temporaryRESTFailure(r *http.Response, code, seconds int) {
	_ = r.Body.Close()
	data := fmt.Sprintf(`{"apiVersion":"v1","kind":"Status","status":"Failure","message":"busy","code":%d}`, code)
	r.StatusCode = code
	r.Status = fmt.Sprintf("%d %s", code, http.StatusText(code))
	r.Body = io.NopCloser(strings.NewReader(data))
	r.ContentLength = int64(len(data))
	r.TransferEncoding = nil
	r.Header.Del("Content-Encoding")
	r.Header.Del("Content-Length")
	r.Header.Set("Content-Type", "application/json")
	r.Header.Set("Retry-After", strconv.Itoa(seconds))
}

func (p *restReplay) observe(t *testing.T, r *http.Response) {
	if r.Request.Method != "GET" {
		return
	}
	p.Lock()
	defer p.Unlock()
	q := r.Request.URL
	key := q.RequestURI()
	watch := q.Query().Get("watch")
	if q.Path == p.children && (watch == "true" || watch == "1") && r.StatusCode == 200 && p.handshakes == 0 {
		temporaryRESTFailure(r, 503, 0)
		p.handshakes++
	} else if q.Path == p.child && r.StatusCode == 404 && p.reads < 2 {
		if p.reads == 0 {
			temporaryRESTFailure(r, 429, 0)
		} else {
			temporaryRESTFailure(r, 503, 1)
		}
		p.reads++
	}
	if earliest, ok := p.pending[key]; ok {
		if time.Now().Add(5 * time.Millisecond).Before(earliest) {
			t.Errorf("repeated %s before Retry-After elapsed", q.Path)
		}
		delete(p.pending, key)
		p.results["GET "+strconv.Itoa(r.StatusCode)]++
	}
	if retryableRESTResponse(r) {
		delay, _ := strconv.Atoi(r.Header.Get("Retry-After"))
		p.pending[key] = time.Now().Add(time.Duration(delay) * time.Second)
	}
}
func (p *restReplay) matches(got, base map[string]int) (bool, string) {
	p.Lock()
	defer p.Unlock()
	if len(p.pending) != 0 {
		return false, "waiting for retries of the original request URI"
	}
	for key, n := range base {
		got[key] -= n
		if got[key] == 0 {
			delete(got, key)
		}
	}
	if !maps.Equal(got, p.results) {
		return false, fmt.Sprintf("retry series %v, wire %v", got, p.results)
	}
	return true, ""
}
func (p *restReplay) verify(t *testing.T) {
	t.Helper()
	p.Lock()
	defer p.Unlock()
	if p.handshakes != 1 || p.reads != 2 || len(p.pending) != 0 || p.results["GET 200"] < 1 || p.results["GET 503"] < 1 || p.results["GET 404"] != 1 {
		t.Fatalf("unverified watch and read recovery: %v", p.results)
	}
}
func TestKubernetesRESTRetries(t *testing.T) {
	crmetrics.RegisterRESTClientMetrics(crmetrics.MetricRequestLatency, crmetrics.MetricRequestSize, crmetrics.MetricResponseSize, crmetrics.MetricRateLimiterLatency, crmetrics.MetricRequestRetry)
	exerciseRESTMetrics(t, true, true)
}
