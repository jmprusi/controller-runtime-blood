package main

import (
	"errors"
	"io"
	"syscall"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

func TestWatchRecoveryPolicy(t *testing.T) {
	var recovery watchRecovery
	first := statusError(429, metav1.Status{Details: &metav1.StatusDetails{RetryAfterSeconds: 2}})
	if delay, ok := recovery.next(first); !ok || delay != 2*time.Second {
		t.Fatal(delay, ok)
	}
	for i := 0; i < 10; i++ {
		if delay, ok := recovery.next(nil); !ok || delay != (100*time.Millisecond)<<min(i, 5) {
			t.Fatalf("EOF %d: %s retry=%v", i, delay, ok)
		}
	}
	if delay, ok := recovery.next(syscall.ECONNRESET); !ok || delay != 200*time.Millisecond {
		t.Fatalf("no progress should retain previous failure: %s retry=%v", delay, ok)
	}
	if _, ok := recovery.next(io.ErrUnexpectedEOF); ok {
		t.Fatal("retried a third failure")
	}

	for _, err := range []error{
		statusError(403, metav1.Status{}),
		statusError(403, metav1.Status{Code: 503}),
		statusError(500, metav1.Status{Reason: metav1.StatusReasonExpired}),
		statusError(500, metav1.Status{Reason: metav1.StatusReasonForbidden}),
		statusError(409, metav1.Status{}),
		statusError(410, metav1.Status{}),
		errors.New("invalid object"),
	} {
		var fresh watchRecovery
		if _, ok := fresh.next(err); ok {
			t.Fatalf("unexpected retry for %v", err)
		}
	}
}
