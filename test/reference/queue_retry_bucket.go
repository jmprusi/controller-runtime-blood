package main

import (
	"math"
	"time"
)

// Each dispatcher owns a full bucket at startup. Debt measures tokens
// already spent or reserved, in billionths of a token. Each nanosecond
// repays qps units. Round only the final delay, not every refill period.
type retryBucket struct {
	last time.Time
	debt int64
}

func (b *retryBucket) reserve(now time.Time, qps, burst int) time.Duration {
	if qps == 0 {
		return 0
	}
	const token = int64(time.Second)
	rate := int64(qps)
	elapsed := max(int64(0), now.Sub(b.last).Nanoseconds())
	b.last = now
	// Cap the elapsed interval before multiplication after a long idle.
	if elapsed > b.debt/rate {
		b.debt = 0
	} else {
		b.debt -= elapsed * rate
	}
	b.debt = min(b.debt, math.MaxInt64-token) + token
	excess := b.debt - int64(burst)*token
	if excess <= 0 {
		return 0
	}
	return time.Duration((excess + rate - 1) / rate)
}
