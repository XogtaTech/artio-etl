// Package proxytest is an HTTP CONNECT proxy for tests: it records each
// tunnel it is asked for and splices it to one fixed address, so a test can
// name a destination host that does not resolve and still reach its server.
package proxytest

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"sync"
	"testing"
)

// Tunnel is one CONNECT the proxy was asked for.
type Tunnel struct {
	Target        string // host:port from the request line
	Authorization string // the Proxy-Authorization header, if any
}

// Proxy is a running CONNECT proxy.
type Proxy struct {
	Addr string // host:port the proxy listens on

	mu      sync.Mutex
	tunnels []Tunnel
}

// Tunnels returns the tunnels asked for so far.
func (p *Proxy) Tunnels() []Tunnel {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]Tunnel(nil), p.tunnels...)
}

// Start runs a proxy that splices every tunnel to upstream ("" refuses each
// one with 502 after recording it). It stops when the test ends.
func Start(t testing.TB, upstream string) *Proxy {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &Proxy{Addr: ln.Addr().String()}
	t.Cleanup(func() { _ = ln.Close() })
	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go p.serve(conn, upstream)
		}
	}()
	return p
}

func (p *Proxy) serve(conn net.Conn, upstream string) {
	defer conn.Close()
	br := bufio.NewReader(conn)
	req, err := http.ReadRequest(br)
	if err != nil {
		return
	}
	p.mu.Lock()
	p.tunnels = append(p.tunnels, Tunnel{Target: req.Host, Authorization: req.Header.Get("Proxy-Authorization")})
	p.mu.Unlock()
	if req.Method != http.MethodConnect || upstream == "" {
		_, _ = io.WriteString(conn, "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
		return
	}
	up, err := net.Dial("tcp", upstream)
	if err != nil {
		_, _ = io.WriteString(conn, "HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
		return
	}
	defer up.Close()
	if _, err := io.WriteString(conn, "HTTP/1.1 200 Connection established\r\n\r\n"); err != nil {
		return
	}
	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(up, br); done <- struct{}{} }()
	go func() { _, _ = io.Copy(conn, up); done <- struct{}{} }()
	<-done
}
