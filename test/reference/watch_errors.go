package main

import (
	"context"
	"errors"

	apierrors "k8s.io/apimachinery/pkg/api/errors"
)

// WatchError identifies the physical resource scope and the producer's
// recovery decision. A non-HTTP error has code zero. No cursor, URL,
// selector, error message or response body leaves the watch through this hook.
type WatchError struct {
	Event      string      `json:"event"`
	APIVersion string      `json:"apiVersion"`
	Kind       string      `json:"kind"`
	Namespace  string      `json:"namespace"`
	Code       int         `json:"code"`
	Action     WatchAction `json:"action"`
}

type WatchAction string

const (
	WatchRetry  WatchAction = "retry"
	WatchRelist WatchAction = "relist"
	WatchStop   WatchAction = "stop"
)

type watchErrorsKey struct{}
type watchErrorSink struct {
	reports chan<- WatchError
	cli     chan<- any
}

// Called once per physical stream attempt before any backoff or relist.
// The manager owns neither the sink nor its consumer. As for reconcile logs,
// keep it open until the manager returns. A slow sink drops excess records.
func (b *Binding) reportWatchError(ctx context.Context, err error, action WatchAction) {
	sink, ok := ctx.Value(watchErrorsKey{}).(watchErrorSink)
	if !ok || ctx.Err() != nil {
		return
	}
	code := 0
	var status *APIError
	if errors.As(err, &status) {
		code = int(status.Code)
		if !status.watchEvent && status.HTTPCode >= 400 {
			code = status.HTTPCode
		}
		if code < 400 || code > 599 {
			code = 0
		}
		if action == WatchRelist && (apierrors.IsGone(err) || apierrors.IsResourceExpired(err)) {
			code = 410
		}
	}
	r := b.resource
	record := WatchError{Event: "watch-error", APIVersion: r.Version, Kind: r.Kind, Namespace: r.Namespace, Code: code, Action: action}
	if sink.cli != nil {
		offerLog[any](sink.cli, record)
	} else {
		offerLog(sink.reports, record)
	}
}
