package main

import (
	"context"
	"strconv"
	"sync"
	"sync/atomic"
)

// AdmissionLog describes one successfully encoded allow or deny response.
// AdmissionID identifies the invocation even when the caller reuses its UID.
// Only canonical UUIDs are copied to UID. Other opaque UIDs become empty.
// No object identity, transport metadata or free-form decision text is logged.
type AdmissionLog struct {
	Event       string            `json:"event"`
	AdmissionID string            `json:"admissionID"`
	UID         string            `json:"uid"`
	Operation   string            `json:"operation"`
	APIVersion  string            `json:"apiVersion"`
	Kind        string            `json:"kind"`
	Allowed     bool              `json:"allowed"`
	Patched     bool              `json:"patched"`
	Fields      map[string]string `json:"fields,omitempty"`
}

// AdmissionLogInfo is limited to the validated operation, registered GVK
// and a canonical UID, if available. Constructors may run concurrently.
type AdmissionLogInfo struct {
	UID, Operation, APIVersion, Kind string
}

// AdmissionLogPlan contains only application-owned, non-sensitive labels.
// Invalid labels suppress this log without affecting the admission decision.
type AdmissionLogPlan struct {
	Disabled bool
	Fields   map[string]string
}

type AdmissionLogConstructor func(AdmissionLogInfo) AdmissionLogPlan

// AdmissionDecisionLog is owned by a single AdmissionWebhookWithLog invocation.
// No request, response or raw logging function is exposed through it.
type AdmissionDecisionLog struct {
	mu     sync.Mutex
	logger *admissionLogger
	info   AdmissionLogInfo
	fields map[string]string
}

// AddFields attaches trusted tags to this decision. The combined set must
// pass the normal log tag limits. Never pass user data to this method.
func (d *AdmissionDecisionLog) AddFields(fields map[string]string) bool {
	if d == nil {
		return false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.logger == nil {
		return false
	}
	d.fields = logTags(d.fields, fields)
	if d.fields == nil {
		d.logger = nil
		return false
	}
	return true
}

// Disable suppresses this decision only. Safe even if no sink is installed.
func (d *AdmissionDecisionLog) Disable() {
	if d == nil {
		return
	}
	d.mu.Lock()
	d.logger = nil
	d.mu.Unlock()
}

type admissionLogsKey struct{}
type admissionConstructorKey struct{}

type admissionLogger struct {
	next      atomic.Uint64
	sink      chan<- AdmissionLog
	cli       chan<- any
	construct AdmissionLogConstructor
}

func (s WebhookServer) withAdmissionLogs(ctx context.Context, next WebhookHTTPHandler) WebhookHTTPHandler {
	cli, _ := ctx.Value(admissionLogsKey{}).(chan<- any)
	if s.AdmissionLogs == nil && cli == nil {
		return next
	}
	constructor := s.AdmissionLogConstructor
	if cli != nil {
		if c, ok := ctx.Value(admissionConstructorKey{}).(AdmissionLogConstructor); ok {
			constructor = c
		}
	}
	logger := &admissionLogger{sink: s.AdmissionLogs, cli: cli, construct: constructor}
	return func(ctx context.Context, req WebhookRequest, body []byte) (int, []byte) {
		req.admissions = logger
		return next(ctx, req, body)
	}
}

func admissionUUID(uid string) string {
	if len(uid) != 36 {
		return ""
	}
	for i, c := range uid {
		switch i {
		case 8, 13, 18, 23:
			if c != '-' {
				return ""
			}
		default:
			if !(c >= '0' && c <= '9' || c >= 'A' && c <= 'F' || c >= 'a' && c <= 'f') {
				return ""
			}
		}
	}
	return uid
}

func (l *admissionLogger) start(uid, operation, version, kind string) *AdmissionDecisionLog {
	// Only log the GVK passed by the application, never requestKind.
	if l == nil || len(version) > 317 || len(kind) > 63 || (Resource{Version: version, Kind: kind}).validate() != nil {
		return nil
	}
	d := &AdmissionDecisionLog{logger: l, info: AdmissionLogInfo{UID: admissionUUID(uid), Operation: operation, APIVersion: version, Kind: kind}}
	if l.construct != nil {
		plan := l.construct(d.info)
		if plan.Disabled || !d.AddFields(plan.Fields) {
			return nil
		}
	}
	return d
}

func (d *AdmissionDecisionLog) record(allowed, patched bool) {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	l := d.logger
	if l == nil {
		return
	}
	d.logger = nil
	event := AdmissionLog{
		Event: "admission", AdmissionID: "a-" + strconv.FormatUint(l.next.Add(1), 10),
		UID: d.info.UID, Operation: d.info.Operation, APIVersion: d.info.APIVersion, Kind: d.info.Kind,
		Allowed: allowed, Patched: patched, Fields: d.fields,
	}
	if l.cli != nil {
		offerLog[any](l.cli, event)
	} else {
		offerLog(l.sink, event)
	}
}
