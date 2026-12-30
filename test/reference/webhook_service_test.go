package main

import (
	"slices"
	"testing"
)

func TestWebhookServiceAddress(t *testing.T) {
	// Parse example pod IPs only. All listener tests bind 127.0.0.1.
	cfg := WebhookServer{ServiceName: "admit-2.1team.svc", CAFile: "ca"}
	for _, addr := range []string{"127.0.0.1:1", "10.1.2.3:9443", "172.20.0.1:65535"} {
		cfg.Address = addr
		if got, err := cfg.bindAddress(); err != nil || got != addr {
			t.Errorf("valid %q got %q: %v", addr, got, err)
		}
	}
	for _, addr := range []string{"", "0", ":443", "0.0.0.0:443", "0.1.2.3:443", "255.255.255.255:443",
		"224.0.0.1:443", "239.255.255.251:443", "240.0.0.1:443", "localhost:443", "[::1]:443",
		"[::ffff:127.0.0.1]:443", "127.1:443", "127.0.0.1:0", "127.0.0.1:0443", "127.0.0.1:+443", "127.00.0.1:443"} {
		cfg.Address = addr
		if _, err := cfg.bindAddress(); err == nil {
			t.Errorf("accepted %q", addr)
		}
	}
	cfg.Address = "10.1.2.3:9443"
	cfg.ServiceName, cfg.CAFile = "", ""
	if _, err := cfg.bindAddress(); err == nil {
		t.Fatal("enabled pod IP without service trust")
	}
	if _, err := listenAddress("10.1.2.3:9443"); err == nil {
		t.Fatal("relaxed diagnostic binding")
	}
}

func TestWebhookServiceOptions(t *testing.T) {
	base := []string{"--watch", "--webhook-bind-address=127.0.0.1:9443", "--tls-key-file=k", "--tls-cert-file=c"}
	name := "--webhook-service-name=review.dev.svc"
	ca := "--webhook-ca-file=ca=1"
	server, rest, err := operatorWebhookFlags(append(slices.Clone(base), name, ca, "--tls-reload-ms=20"))
	if err != nil || server == nil || server.CAFile != "ca=1" || server.ServiceName != "review.dev.svc" || !slices.Equal(rest, []string{"--watch"}) {
		t.Fatal(server, rest, err)
	}
	for _, more := range [][]string{{name}, {ca}, {name, name, ca}, {name, ca, ca}, {"--webhook-service-name=", ca}, {name, "--webhook-ca-file="}} {
		if _, _, err := operatorWebhookFlags(append(slices.Clone(base), more...)); err == nil {
			t.Errorf("accepted %q", more)
		}
	}
	for _, invalid := range []string{"1review.dev.svc", "review.-dev.svc", "review..svc", "review.dev", "review.dev.svc.", "Review.dev.svc", "review.dev.svc.local", "*.dev.svc", "127.0.0.1"} {
		server.ServiceName = invalid
		if err := server.validateService(); err == nil {
			t.Errorf("accepted %s", invalid)
		}
	}
}
