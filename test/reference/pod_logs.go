package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/validation"
)

// PodLogOptions are sent to the Kubernetes pods/log endpoint. A nil
// TailLines requests the server default, while an explicit zero is meaningful.
type PodLogOptions struct {
	Container                           string
	Follow, Previous, Timestamps        bool
	SinceSeconds, TailLines, LimitBytes *int64
}

func (opts *PodLogOptions) option(arg, flag, value string) error {
	switch {
	case arg == "--previous":
		opts.Previous = true
	case arg == "--timestamps":
		opts.Timestamps = true
	case arg == "--follow":
		opts.Follow = true
	case flag == "--container":
		opts.Container = value
	case flag == "--since-seconds" || flag == "--tail-lines" || flag == "--limit-bytes":
		n, err := strconv.ParseUint(value, 10, 63)
		if err != nil {
			return fmt.Errorf("invalid %s", flag)
		}
		v := int64(n)
		switch flag {
		case "--since-seconds":
			opts.SinceSeconds = &v
		case "--tail-lines":
			opts.TailLines = &v
		case "--limit-bytes":
			opts.LimitBytes = &v
		}
	default:
		return fmt.Errorf("invalid logs option %q", flag)
	}
	return nil
}

func (opts PodLogOptions) validate(ns, pod string) error {
	if len(validation.IsDNS1123Label(ns)) != 0 || len(validation.IsDNS1123Subdomain(pod)) != 0 ||
		opts.Container != "" && len(validation.IsDNS1123Label(opts.Container)) != 0 {
		return fmt.Errorf("expected a namespace, Pod name and optional container name")
	}
	if opts.SinceSeconds != nil && *opts.SinceSeconds < 1 || opts.LimitBytes != nil && *opts.LimitBytes < 1 || opts.TailLines != nil && *opts.TailLines < 0 {
		return fmt.Errorf("invalid pod log limits")
	}
	return nil
}

func (opts PodLogOptions) path(ns, pod string) string {
	path := "/api/v1/namespaces/" + ns + "/pods/" + pod + "/log"
	q := url.Values{}
	if opts.Container != "" {
		q.Set("container", opts.Container)
	}
	if opts.Follow {
		q.Set("follow", "true")
	}
	if opts.Previous {
		q.Set("previous", "true")
	}
	if opts.Timestamps {
		q.Set("timestamps", "true")
	}
	for k, n := range map[string]*int64{"sinceSeconds": opts.SinceSeconds, "tailLines": opts.TailLines, "limitBytes": opts.LimitBytes} {
		if n != nil {
			q.Set(k, strconv.FormatInt(*n, 10))
		}
	}
	if len(q) == 0 {
		return path
	}
	return path + "?" + q.Encode()
}

func checkLogDiscovery(list *metav1.APIResourceList) error {
	var root, logs bool
	for _, r := range list.APIResources {
		switch r.Name {
		case "pods":
			if root {
				return fmt.Errorf("ambiguous Pod discovery")
			}
			root = true
		case "pods/log":
			if logs || !slices.Contains(r.Verbs, "get") {
				return fmt.Errorf("expected a unique GET pods/log resource")
			}
			logs = true
		default:
			if r.Kind == "Pod" && !strings.Contains(r.Name, "/") {
				return fmt.Errorf("ambiguous Pod discovery")
			}
			continue
		}
		if !r.Namespaced || r.Kind != "Pod" || r.Group != "" || r.Version != "" && r.Version != "v1" {
			return fmt.Errorf("unexpected pods/log discovery")
		}
	}
	if !root || !logs {
		return &discoveryMiss{fmt.Errorf("missing pods/log resource")}
	}
	return nil
}

func (c *apiClient) discoverPodLogs(ctx context.Context) error {
	if slot := c.discovered.slot("v1"); c.refreshOnMiss && slot != nil {
		if cached := slot.Load(); cached != nil {
			err := checkLogDiscovery(cached)
			if _, missing := err.(*discoveryMiss); !missing {
				return err
			}
			refreshed, err := c.refreshDiscovery(ctx, slot, cached)
			if err != nil {
				return err
			}
			return checkLogDiscovery(refreshed)
		}
	}
	list, err := c.discover(ctx, "v1")
	if err != nil {
		return err
	}
	return checkLogDiscovery(list)
}

// A kubelet can defer sending headers until the first log entry. Isolate
// this one long-lived GET from all regular request and watch timeouts. Keep
// bounded dialing, TLS handshake, the verified peer and rotating credentials.
func podLogHTTPClient(client *http.Client, follow bool) *http.Client {
	if !follow {
		return client
	}
	clone := func(t *http.Transport) *http.Transport {
		stream := t.Clone()
		stream.ResponseHeaderTimeout = 0
		stream.DisableKeepAlives = true
		return stream
	}
	stream := *client
	inner, subject := splitSubjectTransport(client.Transport)
	switch t := inner.(type) {
	case *http.Transport:
		stream.Transport = clone(t)
	case *certificatePool:
		stream.Transport = clone(t.current().Transport)
	case authenticated:
		t.Transport = clone(t.Transport)
		stream.Transport = t
	default:
		return client
	}
	stream.Transport = withSubject(stream.Transport, subject)
	return &stream
}

// openPodLogs never hands error bodies to the caller, even on an HTTP 200
// containing a JSON Status. Conversely text/plain is always opaque bytes.
func (c *OperatorClient) openPodLogs(ctx context.Context, ns, pod string, opts PodLogOptions) (io.ReadCloser, error) {
	if err := opts.validate(ns, pod); err != nil {
		return nil, err
	}
	if err := c.api.discoverPodLogs(ctx); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.api.base+opts.path(ns, pod), nil)
	if err != nil {
		return nil, err
	}
	// The apiserver negotiates a Status serializer before streaming text/plain.
	req.Header.Set("Accept", "application/json")
	if err := c.api.waitForREST(req); err != nil {
		return nil, err
	}
	resp, err := podLogHTTPClient(c.api.http, opts.Follow).Do(c.api.rest.traceDNS(req))
	c.api.rest.observe(req, resp)
	if err != nil {
		return nil, err
	}
	c.api.warnings.observe(resp)
	// A Pod not yet assigned to a node has no log stream.
	if resp.StatusCode == http.StatusNoContent {
		resp.Body.Close()
		return http.NoBody, nil
	}
	media, _, _ := strings.Cut(resp.Header.Get("Content-Type"), ";")
	if resp.StatusCode >= 200 && resp.StatusCode < 300 && strings.EqualFold(strings.TrimSpace(media), "text/plain") {
		return resp.Body, nil
	}
	defer resp.Body.Close()
	const maxError = 1 << 20
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxError+1))
	if err != nil {
		return nil, err
	}
	status, valid := decodeAPIStatus(data)
	if !valid || len(data) > maxError {
		status = metav1.Status{Message: "invalid pod logs response"}
		valid = false
	}
	failure := statusError(resp.StatusCode, status)
	failure.structured = valid
	if resp.StatusCode == http.StatusNotFound {
		failure.inconsistent404 = !validMissingResponse(data)
	}
	recordResponseError(resp, failure)
	return nil, failure
}

// StreamPodLogs writes raw chunks as they arrive. Cancel ctx to stop following.
func (c *OperatorClient) StreamPodLogs(ctx context.Context, ns, pod string, opts PodLogOptions, out io.Writer) error {
	if out == nil {
		return fmt.Errorf("expected a pod log destination")
	}
	if !opts.Follow {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, requestTimeout)
		defer cancel()
	}
	body, err := c.openPodLogs(ctx, ns, pod, opts)
	if err != nil {
		return err
	}
	defer body.Close()
	_, err = io.Copy(out, body)
	return err
}

// PodLogs collects one finite response. Enforce the caller's memory bound
// independently of the server-side limitBytes hint and never return a prefix.
func (c *OperatorClient) PodLogs(ctx context.Context, ns, pod string, opts PodLogOptions, maxBytes int64) ([]byte, error) {
	if opts.Follow || maxBytes < 1 || maxBytes > 128<<20 {
		return nil, fmt.Errorf("pod logs require a finite read with a 1..134217728 byte limit")
	}
	ctx, cancel := context.WithTimeout(ctx, requestTimeout)
	defer cancel()
	body, err := c.openPodLogs(ctx, ns, pod, opts)
	if err != nil {
		return nil, err
	}
	defer body.Close()
	data, err := io.ReadAll(io.LimitReader(body, maxBytes+1))
	if err != nil {
		return nil, err
	}
	if int64(len(data)) > maxBytes {
		return nil, fmt.Errorf("pod logs exceed requested memory bound")
	}
	return data, nil
}
