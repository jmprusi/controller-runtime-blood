package main

import (
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"strings"
	"testing"
	"time"
)

func TestLeaseLabelsValidate(t *testing.T) {
	for _, tc := range []struct {
		key, value string
		valid      bool
	}{
		{"example.org/lease_01", "", true}, {"Owner", "one.prod", true},
		{"", "x", false}, {"team", "x=y", false}, {"team", strings.Repeat("x", 64), false},
		{"Bad.Domain/name", "x", false}, {"name/", "", false}, {"name", "_", false},
	} {
		e := LeaderElection{Namespace: "dev", ID: "lease", Identity: "self", LeaseDuration: 15, RenewDeadline: 10, RetryPeriod: 2,
			Labels: map[string]string{tc.key: tc.value}}
		if (e.validate(true) == nil) != tc.valid {
			t.Errorf("validation mismatch for %+v", tc)
		}
	}
}

func TestLeaseLabelsOnlyWriteConfiguredKeys(t *testing.T) {
	e := LeaderElection{Namespace: "dev", ID: "lease", Identity: "self", LeaseDuration: 15, RenewDeadline: 10, RetryPeriod: 2,
		Labels: map[string]string{"app.example/instance": "new", "empty": ""}}
	raw := strings.Replace(releaseRecord, `"resourceVersion":"23"`, `"resourceVersion":"23","labels":{"app.example/instance":"old","keep":"y"}`, 1)
	original, err := e.parse([]byte(raw))
	if err != nil {
		t.Fatal(err)
	}
	check := func(body []byte) lease {
		t.Helper()
		var write lease
		if err := json.Unmarshal(body, &write); err != nil || !maps.Equal(write.Metadata.Labels, e.Labels) {
			t.Fatalf("unexpected Lease labels: %s (%v)", body, err)
		}
		return write
	}
	api := subresourceClient(func(req *http.Request) (*http.Response, error) {
		data, err := io.ReadAll(req.Body)
		if err != nil {
			t.Fatal(err)
		}
		written := check(data)
		written.Metadata.Name, written.Metadata.Namespace, written.Metadata.Version = e.ID, e.Namespace, "24"
		written.Kind, written.APIVersion = "Lease", leaseVersion
		written.Metadata.Labels = map[string]string{"admission": "ok"}
		next, err := json.Marshal(written)
		if err != nil {
			t.Fatal(err)
		}
		return discoveryReply(200, string(next)), nil
	}).api
	for _, test := range []struct {
		old      *lease
		renewing bool
	}{{nil, false}, {original, false}, {original, true}} {
		if err := e.write(t.Context(), api, test.old, test.renewing); err != nil {
			t.Fatal(err)
		}
	}
	check(e.releasePatch([]byte(raw), time.Now()))
	if original.Metadata.Labels["keep"] != "y" || original.Metadata.Labels["app.example/instance"] != "old" {
		t.Fatal("mutated the observed Lease")
	}
}
