package main

import (
	"bufio"
	"bytes"
	"encoding/base64"
	"io"
	"net/netip"
	"net/url"
	"strconv"
)

// The authority was validated by kubeServer. Leave DNS resolution to the
// proxy. Neither the TLS server name override nor any URL path belongs here.
func socksTarget(origin *url.URL) []byte {
	host := origin.Hostname()
	port := uint64(443)
	if value := origin.Port(); value != "" {
		port, _ = strconv.ParseUint(value, 10, 16)
	}
	request := []byte{5, 1, 0}
	if ip, err := netip.ParseAddr(host); err == nil {
		if ip.Is4() {
			request = append(request, 1)
		} else {
			request = append(request, 4)
		}
		request = append(request, ip.AsSlice()...)
	} else {
		request = append(request, 3, byte(len(host)))
		request = append(request, host...)
	}
	return append(request, byte(port>>8), byte(port))
}

// Offer exactly one authentication method. In particular a credentialed
// tunnel cannot be downgraded by a proxy selecting "no authentication".
func socksHandshake(conn io.ReadWriter, target []byte, basic string) bool {
	in := bufio.NewReaderSize(conn, 512)
	method := byte(0)
	if basic != "" {
		method = 2
	}
	if !socksExchange(conn, in, []byte{5, 1, method}, 5, method) {
		return false
	}
	if method == 2 && !socksAuthenticate(conn, in, basic) {
		return false
	}
	n, err := conn.Write(target)
	return err == nil && n == len(target) && socksReply(in)
}

func socksExchange(out io.Writer, in *bufio.Reader, frame []byte, version, status byte) bool {
	if n, err := out.Write(frame); err != nil || n != len(frame) {
		return false
	}
	var response [2]byte
	_, err := io.ReadFull(in, response[:])
	return err == nil && in.Buffered() == 0 && response == [2]byte{version, status}
}

func socksAuthenticate(out io.Writer, in *bufio.Reader, basic string) bool {
	pair, err := base64.StdEncoding.Strict().DecodeString(basic)
	defer clear(pair)
	username, password, ok := bytes.Cut(pair, []byte{':'})
	if err != nil || !ok || len(username) == 0 || len(username) > 255 || len(password) == 0 || len(password) > 255 {
		return false
	}
	// RFC 1929 uses byte lengths. The credentials are confined to this write.
	frame := make([]byte, 0, len(pair)+2)
	frame = append(frame, 1, byte(len(username)))
	frame = append(frame, username...)
	frame = append(frame, byte(len(password)))
	frame = append(frame, password...)
	defer clear(frame)
	return socksExchange(out, in, frame, 1, 0)
}

// Read exactly one bounded CONNECT reply. BND.ADDR and BND.PORT describe
// the proxy's listener, never a new endpoint to dial or an origin identity.
func socksReply(in *bufio.Reader) bool {
	var head [4]byte
	if _, err := io.ReadFull(in, head[:]); err != nil || head[0] != 5 || head[1] != 0 || head[2] != 0 {
		return false
	}
	length := 0
	switch head[3] {
	case 1:
		length = 4
	case 4:
		length = 16
	case 3:
		n, err := in.ReadByte()
		if err != nil || n == 0 {
			return false
		}
		length = int(n)
	default:
		return false
	}
	var tail [255 + 2]byte
	_, err := io.ReadFull(in, tail[:length+2])
	return err == nil && in.Buffered() == 0
}
