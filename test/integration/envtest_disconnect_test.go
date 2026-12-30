//go:build envtest

package integration

import (
	"io"
	"net"
	"net/url"
	"sync"
	"testing"
	"time"
)

// Relay only encrypted bytes to one known loopback control plane. Closing
// every existing stream forces a new TLS handshake with the real API. No
// credentials or HTTP headers are available to this relay.
func interruptibleAPI(t *testing.T, origin string) (string, func() int) {
	t.Helper()
	target, err := url.Parse(origin)
	if err != nil || target.Scheme != "https" || target.User != nil || target.Port() == "" ||
		!net.ParseIP(target.Hostname()).IsLoopback() || (target.Path != "" && target.Path != "/") || target.RawQuery != "" || target.Fragment != "" {
		t.Fatal("expected a disposable loopback API")
	}
	l, err := net.Listen("tcp", net.JoinHostPort(target.Hostname(), "0"))
	checkAPI(t, err)
	var mu sync.Mutex
	pairs := map[net.Conn]net.Conn{}
	disconnect := func() int {
		mu.Lock()
		defer mu.Unlock()
		count := len(pairs)
		for in, out := range pairs {
			in.Close()
			out.Close()
			delete(pairs, in)
		}
		return count
	}
	var transfers sync.WaitGroup
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		for {
			in, err := l.Accept()
			if err != nil {
				return
			}
			out, err := net.DialTimeout("tcp", target.Host, 2*time.Second)
			if err != nil {
				in.Close()
				continue
			}
			mu.Lock()
			pairs[in] = out
			mu.Unlock()
			transfers.Go(func() {
				defer func() { mu.Lock(); delete(pairs, in); mu.Unlock() }()
				done := make(chan struct{})
				go func() {
					_, _ = io.Copy(out, in)
					out.Close()
					close(done)
				}()
				_, _ = io.Copy(in, out)
				in.Close()
				<-done
			})
		}
	}()
	t.Cleanup(func() {
		l.Close()
		<-stopped
		disconnect()
		transfers.Wait()
	})
	return "https://" + l.Addr().String(), disconnect
}
