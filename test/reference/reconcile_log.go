package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"
)

// ReconcileContext belongs to a single execution of a concrete queue key.
// A retry, delayed verification or dirty follow-up receives a new ID.
// Typed workers leave Namespace and Name empty to keep application keys private.
type ReconcileContext struct {
	Controller  string `json:"controller"`
	Namespace   string `json:"namespace"`
	Name        string `json:"name"`
	ReconcileID string `json:"reconcileID"`
}

// ReconcileLog contains no request or response data. Fields are a fresh copy
// for the consumer. Only finish records set the result and timing fields.
type ReconcileLog struct {
	ReconcileContext
	Event        string            `json:"event"`
	Fields       map[string]string `json:"fields"`
	Message      string            `json:"message,omitempty"`
	Result       string            `json:"result,omitempty"`
	ElapsedNanos *int64            `json:"elapsedNanos,omitempty"`
	Terminal     *bool             `json:"terminal,omitempty"`
	TimedOut     *bool             `json:"timedOut,omitempty"`
}

type reconcileLogger struct {
	bindings     map[string]logBinding
	destinations map[string]chan<- ReconcileLog
	sink         chan<- ReconcileLog
	cli          chan<- any
	fields       map[string]string
}

type attemptLogKey struct{}
type cliLoggerKey struct{}

type attemptLog struct {
	ReconcileContext
	logger   *reconcileLogger
	mu       sync.Mutex
	finished atomic.Bool
}

var nextReconcileID atomic.Uint64

func logIdentifier(s string) bool {
	if len(s) < 1 || len(s) > 63 {
		return false
	}
	for i, c := range s {
		if c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' {
			continue
		}
		if i == 0 || !(c >= '0' && c <= '9' || c == '.' || c == '_' || c == '-') {
			return false
		}
	}
	return true
}

func logTags(static, extra map[string]string) map[string]string {
	if len(static)+len(extra) > 16 {
		return nil
	}
	out := make(map[string]string, len(static)+len(extra))
	for _, tags := range []map[string]string{static, extra} {
		for k, v := range tags {
			if _, present := out[k]; present || !logIdentifier(k) || len(v) == 0 || len(v) > 128 {
				return nil
			}
			for _, c := range v {
				if c < 32 || c > 126 {
					return nil
				}
			}
			out[k] = v
		}
	}
	return out
}

func (m Manager) reconcileLogger(ctx context.Context) (*reconcileLogger, error) {
	l := &reconcileLogger{sink: m.ReconcileLogSink, destinations: maps.Clone(m.logSinks)}
	if cli, ok := ctx.Value(cliLoggerKey{}).(*reconcileLogger); ok {
		l.cli, l.fields = cli.cli, cli.fields
	} else {
		if l.sink == nil && len(l.destinations) == 0 {
			if len(m.logConstructors) != 0 {
				return nil, fmt.Errorf("log constructors require a reconcile log sink")
			}
			if len(m.LogFields) != 0 {
				return nil, fmt.Errorf("log fields require a reconcile log sink")
			}
			return nil, nil
		}
		l.fields = logTags(m.LogFields, nil)
		if l.fields == nil {
			return nil, fmt.Errorf("invalid reconcile log fields")
		}
	}
	if err := m.buildLoggers(ctx, l); err != nil {
		return nil, err
	}
	return l, nil
}

// A full or closed application channel cannot stop reconciliation. Keep
// the channel open through Manager.Run to avoid racing send with close.
func (l *reconcileLogger) emit(event ReconcileLog) bool {
	if l.cli != nil {
		return offerLog[any](l.cli, event)
	}
	return offerLog(l.sink, event)
}

func offerLog[T any](sink chan<- T, event T) (sent bool) {
	defer func() {
		if recover() != nil {
			sent = false
		}
	}()
	select {
	case sink <- event:
		return true
	default:
		return false
	}
}

func (l *reconcileLogger) start(controller string, key client.ObjectKey) *attemptLog {
	return l.startWithPlan(controller, key, nil)
}

func (l *reconcileLogger) startWithPlan(controller string, key client.ObjectKey, plan func() ReconcileLogPlan) *attemptLog {
	if strings.HasSuffix(controller, "/typed") {
		key = client.ObjectKey{}
	}
	l = l.forAttempt(controller, key, plan)
	if l == nil {
		return nil
	}
	id := "r-" + strconv.FormatUint(nextReconcileID.Add(1), 36)
	attempt := &attemptLog{ReconcileContext: ReconcileContext{controller, key.Namespace, key.Name, id}, logger: l}
	l.emit(ReconcileLog{ReconcileContext: attempt.ReconcileContext, Event: "start", Fields: logTags(l.fields, nil)})
	return attempt
}

func (a *attemptLog) finish(elapsed time.Duration, result reconcile.Result, err error, timedOut bool) {
	a.mu.Lock()
	defer a.mu.Unlock()
	a.finished.Store(true)
	label := "success"
	switch {
	case err != nil:
		label = "error"
	case result.RequeueAfter > 0:
		label = "requeue_after"
	case result.Requeue:
		label = "requeue"
	}
	terminal := err != nil && errors.Is(err, reconcile.TerminalError(nil))
	nanos := elapsed.Nanoseconds()
	a.logger.emit(ReconcileLog{
		ReconcileContext: a.ReconcileContext, Event: "finish", Fields: logTags(a.logger.fields, nil),
		Result: label, Terminal: &terminal, TimedOut: &timedOut, ElapsedNanos: &nanos,
	})
}

// ReconcileContextFrom returns the active attempt when logging is enabled.
func ReconcileContextFrom(ctx context.Context) (ReconcileContext, bool) {
	a, ok := ctx.Value(attemptLogKey{}).(*attemptLog)
	if !ok || a == nil || a.finished.Load() {
		return ReconcileContext{}, false
	}
	return a.ReconcileContext, true
}

// LogReconcile submits a stable event identifier and public, bounded tags.
// Never pass object fields, credentials, response bodies or error strings.
func LogReconcile(ctx context.Context, message string, fields map[string]string) bool {
	logger, ok := ReconcileLoggerFrom(ctx)
	return ok && logger.LogReconcile(message, fields)
}

// ReconcileLogger is valid only for the lifetime of one attempt.
type ReconcileLogger struct {
	attempt *attemptLog
	fields  map[string]string
}

func ReconcileLoggerFrom(ctx context.Context) (ReconcileLogger, bool) {
	a, _ := ctx.Value(attemptLogKey{}).(*attemptLog)
	if a == nil || a.finished.Load() {
		return ReconcileLogger{}, false
	}
	return ReconcileLogger{attempt: a, fields: a.logger.fields}, true
}

// WithValues derives a logger for a nested operation. Existing fields may
// not be shadowed. The parent and any siblings remain unchanged.
func (l ReconcileLogger) WithValues(fields map[string]string) (ReconcileLogger, bool) {
	if l.attempt == nil || l.attempt.finished.Load() {
		return ReconcileLogger{}, false
	}
	tags := logTags(l.fields, fields)
	if tags == nil {
		return ReconcileLogger{}, false
	}
	return ReconcileLogger{attempt: l.attempt, fields: tags}, true
}

func (l ReconcileLogger) LogReconcile(message string, fields map[string]string) bool {
	a := l.attempt
	if a == nil || a.finished.Load() || !logIdentifier(message) {
		return false
	}
	tags := logTags(l.fields, fields)
	if tags == nil {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.finished.Load() {
		return false
	}
	return a.logger.emit(ReconcileLog{ReconcileContext: a.ReconcileContext, Event: "application", Message: message, Fields: tags})
}
