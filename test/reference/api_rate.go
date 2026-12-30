package main

import (
	"context"
	"fmt"
	"strconv"
	"time"
)

const maxAPIRate = 100000

func apiRateFlag(qps, burst *int, flag, value string) error {
	target := qps
	if flag == "--api-burst" {
		target = burst
	}
	n, err := strconv.ParseUint(value, 10, 32)
	if err != nil || n == 0 || n > maxAPIRate || *target != 0 {
		return fmt.Errorf("expected a single %s between 1 and %d", flag, maxAPIRate)
	}
	*target = int(n)
	return nil
}

// One turn per token, never per HTTP exchange. A single waiter owns the
// refill timer. Others queue on the turn and can leave without creating
// debt or waking the whole pool at each refill.
type apiRate struct {
	turn             chan struct{}
	next             time.Time
	interval, credit time.Duration
}

func newAPIRate(qps, burst int) (*apiRate, error) {
	if qps == 0 && burst == 0 {
		return nil, nil
	}
	if qps <= 0 || qps > maxAPIRate || burst < 0 || burst > maxAPIRate {
		return nil, fmt.Errorf("API burst requires API QPS and both must be between 1 and %d", maxAPIRate)
	}
	step := (time.Second + time.Duration(qps) - 1) / time.Duration(qps)
	return &apiRate{turn: make(chan struct{}, 1), interval: step, credit: step * time.Duration(max(0, burst-1))}, nil
}

// WithAPIRate returns a throttled view. Its discovery and transport are
// shared with the original client. An inherited limit cannot be replaced.
func (c *OperatorClient) WithAPIRate(qps, burst int) (*OperatorClient, error) {
	if qps == 0 || c.api.rate != nil {
		return nil, fmt.Errorf("expected a new positive API rate")
	}
	rate, err := newAPIRate(qps, burst)
	if err != nil {
		return nil, err
	}
	view, api := *c, *c.api
	api.rate = rate
	view.api = &api
	return &view, nil
}

// waitForAPI runs before the transport timeout. The caller's own deadline
// and cancellation still apply. Streaming watches never enter this gate.
func (c *apiClient) waitForAPI(ctx context.Context) error {
	r := c.rate
	if r == nil {
		return nil
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case r.turn <- struct{}{}:
	}
	defer func() { <-r.turn }()
	now := time.Now()
	if delay := r.next.Sub(now); delay > r.credit {
		timer := time.NewTimer(delay - r.credit)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-timer.C:
			now = time.Now()
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if now.After(r.next) {
		r.next = now
	}
	r.next = r.next.Add(r.interval)
	return nil
}
