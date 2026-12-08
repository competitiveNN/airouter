package main

import (
	"bufio"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"
	"time"

	"crypto/tls"
)

func newBufReader(c net.Conn) *bufio.Reader { return bufio.NewReader(c) }

func insecureTLSConfig() *tls.Config { return &tls.Config{InsecureSkipVerify: true} }

func smallBody() io.Reader {
	return strings.NewReader(`{"model":"bench","messages":[{"role":"user","content":"hi"}],"max_tokens":8}`)
}

// startConnectProxy runs a minimal HTTP CONNECT proxy that tunnels to whatever
// the client asks for, so a benchmark can measure the real proxied-attempt cost
// (dial + CONNECT + TLS) instead of a fabricated one.
func startConnectProxy(b *testing.B) string {
	b.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		b.Fatalf("listen: %v", err)
	}
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go func(c net.Conn) {
				defer c.Close()
				br := newBufReader(c)
				req, err := http.ReadRequest(br)
				if err != nil || req.Method != http.MethodConnect {
					c.Write([]byte("HTTP/1.1 400 Bad Request\r\n\r\n"))
					return
				}
				up, err := net.Dial("tcp", req.Host)
				if err != nil {
					c.Write([]byte("HTTP/1.1 502 Bad Gateway\r\n\r\n"))
					return
				}
				defer up.Close()
				c.Write([]byte("HTTP/1.1 200 Connection Established\r\n\r\n"))
				go io.Copy(up, br)
				io.Copy(c, up)
			}(c)
		}
	}()
	b.Cleanup(func() { l.Close() })
	return "http://" + l.Addr().String()
}

func benchBaseTransport() *http.Transport {
	return &http.Transport{
		MaxIdleConns:          1000,
		MaxIdleConnsPerHost:   200,
		MaxConnsPerHost:       500,
		IdleConnTimeout:       90 * time.Second,
		ForceAttemptHTTP2:     false,
		DialContext:           (&net.Dialer{Timeout: 30 * time.Second, KeepAlive: 30 * time.Second}).DialContext,
		TLSHandshakeTimeout:   30 * time.Second,
		ResponseHeaderTimeout: maxRequestAttemptTimeout,
		TLSClientConfig:       insecureTLSConfig(),
	}
}

func benchProxyInfo(proxyURL string) *ProxyInfo {
	u, _ := url.Parse(proxyURL)
	return &ProxyInfo{
		URL:      proxyURL,
		Protocol: "https",
		IP:       u.Hostname(),
		Port:     u.Port(),
	}
}

func runProxiedAttempt(b *testing.B, client *http.Client, target string) {
	b.Helper()
	req, err := http.NewRequest(http.MethodPost, target, smallBody())
	if err != nil {
		b.Fatalf("request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		b.Fatalf("do: %v", err)
	}
	io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
	resp.Body.Close()
}

// BenchmarkProxiedAttemptFreshClone is the OLD shape: a transport cloned per
// attempt, so every attempt pays dial + CONNECT + TLS over the same proxy.
func BenchmarkProxiedAttemptFreshClone(b *testing.B) {
	proxyURL := startConnectProxy(b)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	svc := NewProxyService("", time.Minute)
	p := benchProxyInfo(proxyURL)
	base := benchBaseTransport()

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tr := svc.TransportFor(base, p)
		if tr == nil {
			b.Fatal("no transport")
		}
		applyAttemptTimeouts(tr, requestTimeout(0))
		runProxiedAttempt(b, &http.Client{Transport: tr}, srv.URL+"/v1/chat/completions")
		tr.CloseIdleConnections()
	}
}

// BenchmarkProxiedAttemptCached is the NEW shape: one pooled transport per
// (proxy, attempt timeout), so an attempt to the same proxy reuses its
// connection instead of re-dialing.
func BenchmarkProxiedAttemptCached(b *testing.B) {
	proxyURL := startConnectProxy(b)
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.Write([]byte(`{"ok":true}`))
	}))
	defer srv.Close()
	svc := NewProxyService("", time.Minute)
	p := benchProxyInfo(proxyURL)
	base := benchBaseTransport()
	timeout := requestTimeout(0)

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		tr := svc.TransportForCached(base, p, timeout, false)
		if tr == nil {
			b.Fatal("no transport")
		}
		runProxiedAttempt(b, &http.Client{Transport: tr}, srv.URL+"/v1/chat/completions")
	}
}
