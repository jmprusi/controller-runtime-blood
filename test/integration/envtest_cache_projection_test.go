//go:build envtest

package integration

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/rest"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// Use incarnation and version as well as payload. A projection of the wrong
// row must not pass just because two objects happen to have matching data.
type cacheValue struct {
	NS, Name, UID, RV, Message string
}

type cacheProjectionResult struct {
	Left, Right                     cacheValue
	Matches, Limited, Scoped, Empty []cacheValue
	Missing, Outside, Unindexed     bool
}

func cacheValueOf(cm *core.ConfigMap) cacheValue {
	return cacheValue{cm.Namespace, cm.Name, string(cm.UID), cm.ResourceVersion, cm.Data["message"]}
}

func upstreamProjection(t *testing.T, ctx context.Context, cfg *rest.Config, left, right string) cacheProjectionResult {
	t.Helper()
	reader, join := cachedConfigMaps(t, ctx, cfg, left, right)
	defer join()
	get := func(ns, name string) (cacheValue, error) {
		var cm core.ConfigMap
		err := reader.Get(ctx, client.ObjectKey{Namespace: ns, Name: name}, &cm, client.UnsafeDisableDeepCopy)
		return cacheValueOf(&cm), err
	}
	list := func(ns, team string, n int64) []cacheValue {
		var rows core.ConfigMapList
		opts := []client.ListOption{client.UnsafeDisableDeepCopy, client.MatchingFields{"data.role": "worker"}, client.MatchingLabels{"team": team}, client.Limit(n)}
		if ns != "" {
			opts = append(opts, client.InNamespace(ns))
		}
		checkAPI(t, reader.List(ctx, &rows, opts...))
		result := make([]cacheValue, 0, len(rows.Items))
		for i := range rows.Items {
			result = append(result, cacheValueOf(&rows.Items[i]))
		}
		return result
	}
	a, err := get(left, "demo")
	checkAPI(t, err)
	b, err := get(right, "demo")
	checkAPI(t, err)
	_, missing := get(left, "not-found")
	_, outside := get("default", "demo")
	outsideList := reader.List(ctx, &core.ConfigMapList{}, client.InNamespace("default"), client.UnsafeDisableDeepCopy)
	unindexed := reader.List(ctx, &core.ConfigMapList{}, client.MatchingFields{"data.missing": "not-indexed"}, client.UnsafeDisableDeepCopy)
	return cacheProjectionResult{
		Left: a, Right: b, Missing: apierrors.IsNotFound(missing),
		Matches: list("", "blue", 0), Limited: list("", "blue", 2), Scoped: list(right, "blue", 0), Empty: list("", "absent", 0),
		Outside: outside != nil && outsideList != nil, Unindexed: unindexed != nil,
	}
}

// Compare the same projections on two synced namespace caches. Each input
// carries a large field that the consumer never needs to return or retain.
func TestKubernetesCacheProjection(t *testing.T) {
	cfg, _ := startControlPlane(t)
	for _, binary := range []string{"upstream", "bloodclient"} {
		t.Run(binary, func(t *testing.T) {
			left, right := pairedNamespaces(t, cfg, "-project-"+binary)
			ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
			defer cancel()
			want := make(map[cacheValue]bool)
			byNS := make(map[string]cacheValue)
			for _, ns := range []string{left.ns, right.ns} {
				maps := left.admin.CoreV1().ConfigMaps(ns)
				for _, input := range []struct{ name, team, role string }{
					{"demo", "blue", "worker"}, {"peer", "blue", "worker"},
					{"wrong-team", "red", "worker"}, {"wrong-role", "blue", "leader"},
				} {
					cm, err := maps.Create(ctx, &core.ConfigMap{
						ObjectMeta: metav1.ObjectMeta{Name: input.name, Labels: map[string]string{"team": input.team}},
						Data:       map[string]string{"role": input.role, "message": ns + "/" + input.name + " ☃", "padding": strings.Repeat("x", 64<<10)},
					}, metav1.CreateOptions{})
					checkAPI(t, err)
					if input.team == "blue" && input.role == "worker" {
						want[cacheValueOf(cm)] = true
					}
					if input.name == "demo" {
						byNS[ns] = cacheValueOf(cm)
					}
				}
			}
			front, checkReads := cacheQueryProxy(t, left, right)
			var got cacheProjectionResult
			if binary == "upstream" {
				got = upstreamProjection(t, ctx, front, left.ns, right.ns)
			} else {
				cmd := left.configured(ctx, binary, "--cache-projection")
				cmd.Stdin = strings.NewReader(left.ns + "+" + right.ns)
				out, err := cmd.Output()
				checkAPI(t, err)
				checkAPI(t, json.Unmarshal(out, &got))
			}
			checkReads()
			if got.Left != byNS[left.ns] || got.Right != byNS[right.ns] || !got.Missing || !got.Outside || !got.Unindexed {
				t.Fatalf("unexpected cache lookup or access result %+v", got)
			}
			check := func(rows []cacheValue, n int, ns string) {
				t.Helper()
				if rows == nil || len(rows) != n {
					t.Fatalf("expected %d values, got %v", n, rows)
				}
				seen := make(map[cacheValue]bool)
				for _, row := range rows {
					if !want[row] || seen[row] || ns != "" && ns != row.NS {
						t.Fatalf("unexpected or repeated cache value %+v", row)
					}
					seen[row] = true
				}
			}
			// Upstream may choose a different subset on each limited call.
			check(got.Matches, 4, "")
			check(got.Limited, 2, "")
			check(got.Scoped, 2, right.ns)
			check(got.Empty, 0, "")
		})
	}
}
