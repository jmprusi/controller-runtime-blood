//go:build envtest

package integration

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"net/url"
	"strconv"
	"sync"
	"testing"
	"time"
)

// This test endpoint is deliberately not a general proxy. It accepts a
// single virtual API authority and can dial only its own loopback envtest.
func newFixedSOCKSTunnel(t *testing.T, server, authority string, authenticate bool) *fixedTunnel {
	t.Helper()
	local, err := url.Parse(server)
	if err != nil || local.Scheme != "https" || !net.ParseIP(local.Hostname()).IsLoopback() || local.Port() == "" || local.User != nil {
		t.Fatal("tunnel must target the disposable loopback control plane")
	}
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	checkAPI(t, err)
	uri := url.URL{Scheme: "socks5", Host: ln.Addr().String()}
	if authenticate {
		uri.User = url.UserPassword(tunnelUser, tunnelPassword)
	}
	p := &fixedTunnel{active: map[net.Conn]struct{}{}, url: uri.String()}
	var jobs sync.WaitGroup
	accepting := make(chan struct{})
	go func() {
		defer close(accepting)
		for {
			front, err := ln.Accept()
			if err != nil {
				if !errors.Is(err, net.ErrClosed) {
					t.Errorf("local proxy accept: %v", err)
				}
				return
			}
			p.Lock()
			p.active[front] = struct{}{}
			p.Unlock()
			jobs.Go(func() {
				defer front.Close()
				defer func() { p.Lock(); delete(p.active, front); p.Unlock() }()
				input := bufio.NewReader(front)
				if front.SetDeadline(time.Now().Add(5*time.Second)) != nil {
					return
				}
				if err := negotiateLocalSOCKS(front, input, authority, authenticate); err != nil {
					if !errors.Is(err, io.EOF) && !errors.Is(err, net.ErrClosed) && !errors.Is(err, io.ErrUnexpectedEOF) {
						t.Errorf("SOCKS handshake: %v", err)
					}
					return
				}
				back, err := net.DialTimeout("tcp", local.Host, 3*time.Second)
				if err != nil {
					t.Errorf("dial private API: %v", err)
					return
				}
				defer back.Close()
				if _, err := front.Write([]byte{5, 0, 0, 1, 127, 0, 0, 1, 0, 0}); err != nil {
					return
				}
				if front.SetDeadline(time.Time{}) != nil {
					return
				}
				p.relay(t, front, back, input)
			})
		}
	}()
	t.Cleanup(func() {
		_ = ln.Close()
		<-accepting
		p.interrupt()
		jobs.Wait()
	})
	return p
}

func negotiateLocalSOCKS(conn net.Conn, input *bufio.Reader, authority string, auth bool) error {
	field := func() ([]byte, error) {
		n, err := input.ReadByte()
		if err != nil {
			return nil, err
		}
		data := make([]byte, n)
		_, err = io.ReadFull(input, data)
		return data, err
	}
	version, err := input.ReadByte()
	if err != nil {
		return err
	}
	methods, err := field()
	if err != nil {
		return err
	}
	method := byte(0)
	if auth {
		method = 2
	}
	if version != 5 || !bytes.Contains(methods, []byte{method}) {
		return errors.New("required SOCKS method unavailable")
	}
	if _, err := conn.Write([]byte{5, method}); err != nil {
		return err
	}
	if auth {
		version, err = input.ReadByte()
		if err != nil {
			return err
		}
		name, err := field()
		if err != nil {
			return err
		}
		password, err := field()
		if err != nil {
			return err
		}
		if version != 1 || string(name) != tunnelUser || string(password) != tunnelPassword {
			return errors.New("incorrect SOCKS credentials")
		}
		if _, err := conn.Write([]byte{1, 0}); err != nil {
			return err
		}
	}
	var hdr [4]byte
	if _, err := io.ReadFull(input, hdr[:]); err != nil {
		return err
	}
	if hdr != [4]byte{5, 1, 0, 3} {
		return errors.New("expected a domain CONNECT")
	}
	host, err := field()
	if err != nil {
		return err
	}
	var port [2]byte
	if _, err := io.ReadFull(input, port[:]); err != nil {
		return err
	}
	if net.JoinHostPort(string(host), strconv.Itoa(int(binary.BigEndian.Uint16(port[:])))) != authority {
		return errors.New("unexpected SOCKS authority")
	}
	return nil
}

func TestKubernetesKubeconfigSOCKS5(t *testing.T) {
	exerciseKubernetesProxy(t, newFixedSOCKSTunnel)
}
