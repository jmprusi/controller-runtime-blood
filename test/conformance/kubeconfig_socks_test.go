package conformance

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
)

func TestKubeconfigSOCKS5(t *testing.T) {
	for name, auth := range map[string]bool{"anonymous": false, "authenticated": true} {
		t.Run(name, func(t *testing.T) {
			testKubeconfigProxy(t, "socks5://", auth)
		})
	}
}

func socksBoundReply(variant string) string {
	switch variant {
	case "bound-dns":
		return "\x05\x00\x00\x03\x05bound\x12\x34"
	case "bound-ipv6":
		return "\x05\x00\x00\x04" + string(net.IPv6loopback) + "\x00\x00"
	default:
		return "\x05\x00\x00\x01\x7f\x00\x00\x01\x00\x00"
	}
}

// The first two failure prefixes select an earlier point in negotiation.
// All other replies are sent only after verifying the CONNECT target.
func socksFailures(auth bool) map[string]string {
	failures := map[string]string{
		"method-version": "method:\x04\x00", "no-method": "method:\x05\xff", "short-method": "method:\x05",
		"denied":             "\x05\x02\x00\x01\x00\x00\x00\x00\x00\x00",
		"version":            "\x04\x00\x00\x01\x00\x00\x00\x00\x00\x00",
		"reserved":           "\x05\x00\x01\x01\x00\x00\x00\x00\x00\x00",
		"wrong-address-type": "\x05\x00\x00\xff",
		"empty-address":      "\x05\x00\x00\x03\x00\x00\x00",
		"short-port":         "\x05\x00\x00\x01\x7f\x00\x00\x01\x00",
		"short-ipv6":         "\x05\x00\x00\x04\x01",
		"short-dns":          "\x05\x00\x00\x03\x08short",
		"trailing":           socksBoundReply("") + "sensitive-proxy-diagnostic",
	}
	if auth {
		failures["downgrade"] = "method:\x05\x00"
		failures["auth-version"] = "auth:\x05\x00"
		failures["auth-rejected"] = "auth:\x01\x01"
		failures["auth-truncated"] = "auth:\x01"
	} else {
		failures["auth-not-offered"] = "method:\x05\x02"
	}
	return failures
}

// Validate each exact message before granting the next phase. Only the
// fixture's fixed loopback origin can receive the eventual TLS stream.
func socksHandshake(t *testing.T, c net.Conn, b *bufio.Reader, authority, credential, reply string) (string, bool) {
	t.Helper()
	expect := func(phase string, want []byte) bool {
		got := make([]byte, len(want))
		if _, err := io.ReadFull(b, got); err != nil || !bytes.Equal(got, want) || b.Buffered() != 0 {
			t.Errorf("unexpected SOCKS5 %s", phase)
			return false
		}
		return true
	}
	method := byte(0)
	if credential != "" {
		method = 2
	}
	if !expect("greeting", []byte{5, 1, method}) {
		return "", false
	}
	if msg, ok := strings.CutPrefix(reply, "method:"); ok {
		return msg, true
	}
	if _, err := c.Write([]byte{5, method}); err != nil {
		t.Error(err)
		return "", false
	}
	if method == 2 {
		username, password, _ := strings.Cut(credential, ":")
		login := append([]byte{1, byte(len(username))}, username...)
		login = append(login, byte(len(password)))
		login = append(login, password...)
		if !expect("username/password", login) {
			return "", false
		}
		if msg, ok := strings.CutPrefix(reply, "auth:"); ok {
			return msg, true
		}
		if _, err := c.Write([]byte{1, 0}); err != nil {
			t.Error(err)
			return "", false
		}
	}
	host, port, err := net.SplitHostPort(authority)
	if err != nil {
		t.Error(err)
		return "", false
	}
	n, err := strconv.ParseUint(port, 10, 16)
	if err != nil {
		t.Error(err)
		return "", false
	}
	target := []byte{5, 1, 0}
	if ip := net.ParseIP(host); ip == nil {
		target = append(target, 3, byte(len(host)))
		target = append(target, host...)
	} else if v4 := ip.To4(); v4 != nil {
		target = append(target, 1)
		target = append(target, v4...)
	} else {
		target = append(target, 4)
		target = append(target, ip...)
	}
	target = binary.BigEndian.AppendUint16(target, uint16(n))
	return reply, expect("CONNECT address or port", target)
}
