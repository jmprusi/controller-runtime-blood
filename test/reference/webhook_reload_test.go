package main

import (
	"slices"
	"testing"
	"time"
)

func TestWebhookReloadOptions(t *testing.T) {
	base := []string{"--tls-key-file=x=k", "--watch", "--webhook-bind-address=127.0.0.1:9443", "--tls-cert-file=c"}
	flags := func(values ...string) []string {
		args := slices.Clone(base)
		for _, v := range values {
			args = append(args, "--tls-reload-ms="+v)
		}
		return args
	}
	for _, test := range []struct {
		values []string
		want   time.Duration
	}{
		{nil, 0}, {[]string{"1"}, time.Millisecond}, {[]string{"86400000"}, 24 * time.Hour},
	} {
		server, rest, err := operatorWebhookFlags(flags(test.values...))
		if err != nil || server == nil || server.ReloadInterval != test.want || server.KeyFile != "x=k" ||
			!slices.Equal(rest, []string{"--watch"}) {
			t.Fatalf("valid options: %+v %v %v", server, rest, err)
		}
	}
	for _, invalid := range [][]string{{""}, {"0"}, {"-1"}, {"+1"}, {"1.2"}, {"1", "2"}, {"86400001"}, {"18446744073709551616"}} {
		if _, _, err := operatorWebhookFlags(flags(invalid...)); err == nil {
			t.Errorf("accepted reload %q", invalid)
		}
	}
}
