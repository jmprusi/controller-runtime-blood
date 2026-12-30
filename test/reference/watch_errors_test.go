package main

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestWatchErrorsBounded(t *testing.T) {
	sink := make(chan WatchError, 1)
	b := Binding{resource: Resource{Version: "v1", Kind: "Pod", Namespace: "*"}}
	ctx := context.WithValue(t.Context(), watchErrorsKey{}, watchErrorSink{reports: sink})
	finished := make(chan struct{})
	go func() {
		defer close(finished)
		err := &APIError{HTTPCode: 403, Code: 429, Reason: "private-reason", Message: "private-message"}
		b.reportWatchError(ctx, err, WatchStop)
		b.reportWatchError(ctx, err, WatchStop)
	}()
	select {
	case <-finished:
	case <-time.After(time.Second):
		t.Fatal("blocked on full watch error sink")
	}
	want := WatchError{Event: "watch-error", APIVersion: "v1", Kind: "Pod", Namespace: "*", Code: 403, Action: WatchStop}
	if len(sink) != 1 || <-sink != want {
		t.Fatal("unexpected watch status")
	}
	stopped, cancel := context.WithCancel(ctx)
	cancel()
	b.reportWatchError(stopped, errors.New("private upstream failure"), WatchStop)
	if len(sink) != 0 {
		t.Fatal("reported cancellation as watch failure")
	}
	b.reportWatchError(ctx, &APIError{HTTPCode: 200, Code: 503, watchEvent: true}, WatchRetry)
	want.Code, want.Action = 503, WatchRetry
	if len(sink) != 1 || <-sink != want {
		t.Fatal("in-stream Status must supply code")
	}
	b.reportWatchError(ctx, &APIError{HTTPCode: 200, Reason: "Expired", watchEvent: true}, WatchRelist)
	want.Code, want.Action = 410, WatchRelist
	if len(sink) != 1 || <-sink != want {
		t.Fatal("expiry must report the relist decision")
	}
	close(sink)
	b.reportWatchError(ctx, nil, WatchRelist)
}

func TestWatchErrorRequiresWatch(t *testing.T) {
	m := Manager{WatchErrors: make(chan WatchError)}
	if err := m.Register("pods", Resource{Version: "v1", Kind: "Pod", Namespace: "dev"}, Controller{Name: "pods", Request: readKey(0)}); err != nil {
		t.Fatal(err)
	}
	if err := m.Run(t.Context()); err == nil || err.Error() != "watch error reporting requires --watch" {
		t.Fatal(err)
	}
}
