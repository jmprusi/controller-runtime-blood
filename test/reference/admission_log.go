package main

import (
	"context"
	"strconv"
	"sync/atomic"
)

// AdmissionLog describes one successfully encoded allow or deny response.
// AdmissionID identifies the invocation even when the caller reuses its UID.
// Only canonical UUIDs are copied to UID. Other opaque UIDs become empty.
// No object identity, transport metadata or free-form decision text is logged.
type AdmissionLog struct {
	Event       string `json:"event"`
	AdmissionID string `json:"admissionID"`
	UID         string `json:"uid"`
	Operation   string `json:"operation"`
	APIVersion  string `json:"apiVersion"`
	Kind        string `json:"kind"`
	Allowed     bool   `json:"allowed"`
	Patched     bool   `json:"patched"`
}

type admissionLogsKey struct{}

type admissionLogger struct {
	next atomic.Uint64
	sink chan<- AdmissionLog
	cli  chan<- any
}

func (s WebhookServer) withAdmissionLogs(ctx context.Context, next WebhookHTTPHandler) WebhookHTTPHandler {
	cli, _ := ctx.Value(admissionLogsKey{}).(chan<- any)
	if s.AdmissionLogs == nil && cli == nil {
		return next
	}
	logger := &admissionLogger{sink: s.AdmissionLogs, cli: cli}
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

func (l *admissionLogger) record(uid, operation, version, kind string, allowed, patched bool) {
	// Only log the GVK passed by the application, never requestKind.
	if len(version) > 317 || len(kind) > 63 || (Resource{Version: version, Kind: kind}).validate() != nil {
		return
	}
	event := AdmissionLog{
		Event: "admission", AdmissionID: "a-" + strconv.FormatUint(l.next.Add(1), 10),
		UID: admissionUUID(uid), Operation: operation, APIVersion: version, Kind: kind,
		Allowed: allowed, Patched: patched,
	}
	if l.cli != nil {
		offerLog[any](l.cli, event)
	} else {
		offerLog(l.sink, event)
	}
}
