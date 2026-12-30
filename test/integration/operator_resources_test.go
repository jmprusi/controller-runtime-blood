//go:build resources

package integration

import (
	"context"
	"fmt"
	"net/http/httptest"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"
)

// Provision children from unlabelled roots. Include startup, LIST, a
// finalizer write, delayed fresh GET, child GET/create and status patch.
func operatorProvision(t *testing.T, binary string) measurement {
	t.Helper()
	const n = 100
	a := &greetingAPI{t: t, roots: make(map[string]*greetingDoc, n), children: make(map[string]*greetingDoc, n)}
	for i := range n {
		name := fmt.Sprintf("greeting-%03d", i)
		root := &greetingDoc{
			APIVersion: "lab.example/v1", Kind: "Greeting",
			Meta: greetingMeta{Name: name, Namespace: "dev", UID: "root-" + name, Generation: 1, Finalizers: []string{foreignKey}},
			Spec: map[string]string{"message": "Hello " + name}, Status: map[string]any{"unrelated": "preserve"},
		}
		a.revisionOf(root)
		a.roots[name] = root
	}
	server := httptest.NewServer(a)
	defer server.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, binary, "operator", strings.TrimPrefix(server.URL, "http://127.0.0.1:"), "dev", "--workers=4")
	cmd.Env = []string{"PATH="}
	begin := time.Now()
	out, err := cmd.CombinedOutput()
	elapsed := time.Since(begin)
	if err != nil {
		t.Fatalf("%s operator: %v %s", binary, err, out)
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	if a.writes != 3*n || a.lists != 1 || a.rootReads != n || a.childReads != n || len(a.children) != n {
		t.Fatalf("%s: writes=%d lists=%d root GETs=%d child GETs=%d children=%d", binary, a.writes, a.lists, a.rootReads, a.childReads, len(a.children))
	}
	for name, root := range a.roots {
		child := a.children[name]
		if child == nil || child.Data["message"] != root.Spec["message"] ||
			!slices.Equal(root.Meta.Finalizers, []string{foreignKey, ourKey}) ||
			root.Status["ready"] != true || root.Status["reason"] != "Reconciled" ||
			root.Status["observedGeneration"] != float64(1) || root.Status["unrelated"] != "preserve" {
			t.Fatalf("%s: failed to reconcile %s", binary, name)
		}
	}
	return processMeasurement(cmd.ProcessState, elapsed)
}
