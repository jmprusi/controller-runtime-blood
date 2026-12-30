package main

import (
	"context"
	"fmt"
	"net/http"
	"strconv"
	"time"
)

// Bound the extra reads independently of workqueue retries. An omitted or
// zero programmatic limit preserves single-attempt reads.
const maxAPIReadRetries = 10

func apiRetriesFlag(target, watch *int, flag, raw string) error {
	if flag == "--api-watch-retries" {
		target = watch
	}
	n, err := strconv.ParseUint(raw, 10, 8)
	if err != nil || n == 0 || n > maxAPIReadRetries || *target != 0 {
		return fmt.Errorf("expected a single %s between 1 and %d", flag, maxAPIReadRetries)
	}
	*target = int(n)
	return nil
}

// WithAPIMaxRetries returns a read-retrying view sharing this client's
// discovery cache, limiter and authenticated transport. Streaming calls,
// local errors and mutations never enter the retry loop.
func (c *OperatorClient) WithAPIMaxRetries(n int) (*OperatorClient, error) {
	if n < 1 || n > maxAPIReadRetries || c.api.maxRetries != 0 {
		return nil, fmt.Errorf("expected a new API retry limit between 1 and %d", maxAPIReadRetries)
	}
	view, api := *c, *c.api
	api.maxRetries = n
	view.api = &api
	return &view, nil
}

// Only the HTTP status and one unambiguous delta-seconds header authorize
// a retry. Longer hints still reach the caller through ordinary APIError.
func apiReadDelay(resp *http.Response) (time.Duration, bool) {
	if resp.StatusCode != 429 && (resp.StatusCode < 500 || resp.StatusCode > 599) {
		return 0, false
	}
	hint := resp.Header.Values("Retry-After")
	if len(hint) != 1 {
		return 0, false
	}
	seconds, err := strconv.ParseUint(hint[0], 10, 8)
	if err != nil || seconds > 60 {
		return 0, false
	}
	return time.Duration(seconds) * time.Second, true
}

func waitAPIRead(ctx context.Context, delay time.Duration) error {
	if delay > 0 {
		timer := time.NewTimer(delay)
		defer timer.Stop()
		select {
		case <-ctx.Done():
		case <-timer.C:
		}
	}
	return ctx.Err()
}

// The caller owns the final attempt's cancellation until body consumption.
// Every attempt uses the original parent deadline and passes through normal
// auth (including token rotation). No per-attempt timer spans a retry wait.
func (c *apiClient) sendAPI(req *http.Request, stream bool, size int) (*http.Response, context.CancelFunc, error) {
	retries := 0
	if req.Method == http.MethodGet && size == 0 {
		retries = c.maxRetries
		if stream {
			retries = c.watchRetries
		}
	}
	if stream {
		size = -1
	}
	for attempt := 0; ; attempt++ {
		current := req
		var cancel context.CancelFunc
		// client-go Watch skips its first throttle, but withRetry.Before
		// throttles each additional request after the server's delay.
		if c.rate != nil && (!stream || attempt > 0) {
			if err := c.waitForREST(req); err != nil {
				return nil, nil, err
			}
		}
		if !stream {
			var ctx context.Context
			ctx, cancel = context.WithTimeout(req.Context(), requestTimeout)
			current = req.WithContext(ctx)
		}
		resp, err := c.http.Do(c.rest.traceDNS(current))
		c.rest.observeAttempt(current, resp, size, attempt > 0)
		if err != nil || attempt >= retries {
			return resp, cancel, err
		}
		delay, retry := apiReadDelay(resp)
		if !retry {
			return resp, cancel, nil
		}
		resp.Body.Close()
		if cancel != nil {
			cancel()
		}
		if err := waitAPIRead(req.Context(), delay); err != nil {
			return nil, nil, err
		}
	}
}
