//go:build offline

package integration

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os/exec"
	"reflect"
	"sync/atomic"
	"testing"
	"time"

	core "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/watch"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
)

type providedWatchTrace struct {
	Events    []string `json:"events"`
	Visits    int      `json:"visits"`
	Denied    bool     `json:"denied"`
	Stopped   bool     `json:"stopped"`
	EOF       bool     `json:"eof"`
	Delegated int      `json:"delegated"`
}

func upstreamProvidedWatch(t *testing.T) providedWatchTrace {
	t.Helper()
	var trace providedWatchTrace
	// A replacement is returned instead of calling the underlying client's
	// Watch. Exercise a separate outer filter as in a layered application.
	trap := interceptor.NewClient(fake.NewClientBuilder().Build(), interceptor.Funcs{
		Watch: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) (watch.Interface, error) {
			trace.Delegated++
			return nil, errors.New("unexpected delegation")
		},
	})
	var source *watch.RaceFreeFakeWatcher
	provider := interceptor.NewClient(trap, interceptor.Funcs{
		Watch: func(_ context.Context, _ client.WithWatch, list client.ObjectList, opts ...client.ListOption) (watch.Interface, error) {
			o := (&client.ListOptions{}).ApplyOptions(opts)
			if _, ok := list.(*core.PodList); !ok || o.Namespace != "dev" || o.Raw == nil || !o.Raw.AllowWatchBookmarks || o.Raw.ResourceVersion != "1" || o.LabelSelector.String() != "team=blue" {
				t.Fatal("wrong replacement request")
			}
			source = watch.NewRaceFreeFake()
			return source, nil
		},
	})
	var visits atomic.Int32
	filtered := interceptPodWatch(provider, &visits)
	_, err := filtered.Watch(t.Context(), &core.PodList{}, client.InNamespace("prod"))
	trace.Denied = errors.Is(err, errDeniedWatch) && source == nil
	open := func(c client.WithWatch) watch.Interface {
		t.Helper()
		stream, err := c.Watch(t.Context(), &core.PodList{}, client.InNamespace("dev"), client.MatchingLabels{"team": "blue"}, &client.ListOptions{Raw: &metav1.ListOptions{ResourceVersion: "1", AllowWatchBookmarks: true}})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(stream.Stop)
		return stream
	}
	pod := func(name, rv string) *core.Pod {
		return &core.Pod{ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "dev", UID: "user", ResourceVersion: rv, Labels: map[string]string{"team": "blue"}}, Spec: core.PodSpec{NodeName: "private"}}
	}
	record := func(e watch.Event) {
		p := e.Object.(*core.Pod)
		trace.Events = append(trace.Events, fmt.Sprintf("%s:%s:%s:%s", e.Type, p.Name, p.ResourceVersion, p.Spec.NodeName))
	}
	stream := open(filtered)
	source.Add(pod("skip", "2"))
	source.Add(pod("sample", "3"))
	source.Action(watch.Bookmark, &core.Pod{ObjectMeta: metav1.ObjectMeta{ResourceVersion: "4"}})
	source.Modify(pod("sample", "5"))
	source.Delete(pod("sample", "6"))
	source.Error(&metav1.Status{Status: metav1.StatusFailure, Code: 410, Reason: metav1.StatusReasonExpired})
	record(watchHookNext(t, stream, watch.Added))
	marker := watchHookNext(t, stream, watch.Bookmark).Object.(*core.Pod)
	trace.Events = append(trace.Events, "BOOKMARK:"+marker.ResourceVersion)
	record(watchHookNext(t, stream, watch.Modified))
	record(watchHookNext(t, stream, watch.Deleted))
	// Go emits an error event. The SDK raises that same Status from next().
	status := watchHookNext(t, stream, watch.Error).Object.(*metav1.Status)
	trace.Events = append(trace.Events, fmt.Sprintf("ERROR:%d:%s", status.Code, status.Reason))
	finishHookWatch(t, stream)
	trace.Visits = int(visits.Load())

	stream = open(provider)
	source.Add(pod("sample", "7"))
	record(watchHookNext(t, stream, watch.Added))
	stream.Stop()
	trace.Stopped = source.IsStopped()

	stream = open(provider)
	source.Stop()
	select {
	case _, ok := <-stream.ResultChan():
		trace.EOF = !ok
	case <-time.After(2 * time.Second):
		t.Fatal("provider EOF failed")
	}
	return trace
}

func TestProvidedWatch(t *testing.T) {
	want := providedWatchTrace{Events: []string{"ADDED:sample:3:redacted", "BOOKMARK:4", "MODIFIED:sample:5:redacted", "DELETED:sample:6:redacted", "ERROR:410:Expired", "ADDED:sample:7:private"}, Visits: 4, Denied: true, Stopped: true, EOF: true}
	for _, host := range []string{"upstream", "bloodclient"} {
		t.Run(host, func(t *testing.T) {
			var got providedWatchTrace
			if host == "upstream" {
				got = upstreamProvidedWatch(t)
			} else {
				ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
				defer cancel()
				cmd := exec.CommandContext(ctx, "../../.build/bloodclient", "--provided-watch")
				cmd.Env = []string{"PATH=", "HOME=" + t.TempDir(), "KUBECONFIG="}
				data, err := cmd.Output()
				if err != nil {
					t.Fatal(err)
				}
				if err = json.Unmarshal(data, &got); err != nil {
					t.Fatal(err)
				}
			}
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("got %+v, want %+v", got, want)
			}
		})
	}
}
