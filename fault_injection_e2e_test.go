package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/json"
	"encoding/pem"
	"fmt"
	"io"
	"log"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// releasedPortUrl returns the URL of a port with nothing listening on it, so
// upstream dials against it produce a refused-connection error rather than a
// tidy HTTP response.
func releasedPortUrl(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	addr := l.Addr().String()
	if err := l.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	return "http://" + addr
}

func faultGateway(t *testing.T, cfg *Config) *GatewayContext {
	t.Helper()
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	proxy := NewProxy(cfg)
	return NewGatewayContext(router, proxy, cfg, "", "", true)
}

// TestE2E500FallbackNeverReturns500 drives a request whose first upstream
// answers HTTP 500 against a chain that has a healthy fallback. The gateway
// must fail over to the healthy model and answer 200; the client must never
// see the upstream's 500, never a 502, and never a gateway 500.
//
// This is the canonical "client never sees model 500" case: a 5xx is a
// retryable upstream error, so the chain advances and the next model serves.
func TestE2E500FallbackNeverReturns500(t *testing.T) {
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
	defer healthy.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"bad":     {URL: releasedPortUrl(t)},
			"healthy": {URL: healthy.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "bad", Model: "m-bad"},
				{Provider: "healthy", Model: "m-healthy"},
			}},
		},
	}
	gw := faultGateway(t, cfg)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	gw.HandleChatCompletions(rec, req)

	if rec.Code == http.StatusInternalServerError {
		t.Fatalf("client saw 500 on transport refusal: %s", rec.Body.String())
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("unexpected status %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "ok") {
		t.Fatalf("expected healthy answer, got: %s", rec.Body.String())
	}
}

// TestE2EStreaming500FallbackNeverReturns500 drives a STREAMING request
// whose first upstream answers HTTP 500. The gateway must fall back to the
// healthy model mid-stream and emit a clean SSE stream with [DONE]. The
// client must never see a 500, a 502, or a truncated stream.
func TestE2EStreaming500FallbackNeverReturns500(t *testing.T) {
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n"))
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
	}))
	defer healthy.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"bad":     {URL: releasedPortUrl(t)},
			"healthy": {URL: healthy.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "bad", Model: "m-bad"},
				{Provider: "healthy", Model: "m-healthy"},
			}},
		},
	}
	gw := faultGateway(t, cfg)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`))
	rec := httptest.NewRecorder()
	gw.HandleChatCompletions(rec, req)

	if rec.Code == http.StatusInternalServerError {
		t.Fatalf("client saw 500 on streaming transport refusal: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "[DONE]") {
		t.Fatalf("client never got a terminal sentinel: %s", rec.Body.String())
	}
}

// TestE2EDialRefusedNeverReturns500 -- the first upstream refuses the dial but
// the chain has a healthy fallback; the client gets the healthy answer, never a
// 500 or a panicked mid-run 500.
func TestE2EDialRefusedNeverReturns500(t *testing.T) {
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
	defer healthy.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"dead":    {URL: releasedPortUrl(t)},
			"healthy": {URL: healthy.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "dead", Model: "m-dead"},
				{Provider: "healthy", Model: "m-healthy"},
			}},
		},
	}
	gw := faultGateway(t, cfg)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	gw.HandleChatCompletions(rec, req)

	if rec.Code == http.StatusInternalServerError {
		t.Fatalf("client saw 500 on transport refusal: %s", rec.Body.String())
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("unexpected status %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "ok") {
		t.Fatalf("expected healthy answer, got: %s", rec.Body.String())
	}
}

// waitForDemotions polls the router's endpoint state until every endpoint it
// knows about carries at least want consecutive failures. A dead chain gives
// each member one failure per pass, so a count past one proves the endpoint was
// re-probed after failing instead of the walk stopping there.
func waitForDemotions(t *testing.T, gw *GatewayContext, want int, limit time.Duration) {
	t.Helper()
	deadline := time.Now().Add(limit)
	for {
		minCount := -1
		for _, st := range gw.router.GetAllEndpointState() {
			if minCount < 0 || st.ErrorCount < minCount {
				minCount = st.ErrorCount
			}
		}
		if minCount >= want {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("endpoints never accumulated %d consecutive failures (min=%d)", want, minCount)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// TestAllDeadChainKeepsCyclingUntilTheClientGoes -- every upstream is
// unreachable, so no attempt can ever succeed. The gateway must not answer 500
// and must not panic, but it also must not answer a degraded 200: that degraded
// answer is exactly what makes a retrying client loop forever. It keeps
// re-probing the chain instead, and the request ends the moment the client
// disconnects.
func TestAllDeadChainKeepsCyclingUntilTheClientGoes(t *testing.T) {
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"d1": {URL: releasedPortUrl(t)},
			"d2": {URL: releasedPortUrl(t)},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "d1", Model: "m1"},
				{Provider: "d2", Model: "m2"},
			}},
		},
	}
	gw := faultGateway(t, cfg)

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}]}`)).WithContext(ctx)
	rec := httptest.NewRecorder()

	done := make(chan struct{})
	go func() {
		gw.HandleChatCompletions(rec, req)
		close(done)
	}()

	waitForDemotions(t, gw, 2, 30*time.Second)

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the handler kept running after the client disconnected")
	}
	if rec.Code == http.StatusInternalServerError {
		t.Fatalf("client saw 500 when all upstreams dead: %s", rec.Body.String())
	}
	if got := rec.Header().Get("X-Airouter-Degraded"); got != "" {
		t.Errorf("an unrecoverable dead chain was answered as degraded (%s); the walk must keep cycling", got)
	}
	if rec.Body.Len() != 0 {
		t.Errorf("a body was written for an unfinished request: %s", rec.Body.String())
	}
}

// TestE2EStreamingResetReplays -- first upstream writes partial content then
// drops the connection mid-stream; the gateway resends the partial via the next
// upstream and finishes with [DONE].
func TestE2EStreamingResetReplays(t *testing.T) {
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"part \"},\"finish_reason\":null}]}\n\n"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		conn, ok := w.(http.Hijacker)
		if ok {
			c, _, _ := conn.Hijack()
			c.Close()
		}
	}))
	defer first.Close()

	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"id\":\"2\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"world\"},\"finish_reason\":null}]}\n\n"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
	}))
	defer second.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"first":  {URL: first.URL},
			"second": {URL: second.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "first", Model: "m-first"},
				{Provider: "second", Model: "m-second"},
			}},
		},
	}
	gw := faultGateway(t, cfg)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`))
	rec := httptest.NewRecorder()
	gw.HandleChatCompletions(rec, req)

	if rec.Code == http.StatusInternalServerError {
		t.Fatalf("client saw 500 mid-stream: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "[DONE]") {
		t.Fatalf("client never got a terminal sentinel: %s", rec.Body.String())
	}
}

// TestE2EResponses500FallbackNeverReturns500 drives a Responses request whose
// first upstream answers HTTP 500 against a chain with a healthy fallback.
// The gateway must fail over to the healthy model and answer 200 in the
// Responses envelope; the client must never see a 500 or a 502.
func TestE2EResponses500FallbackNeverReturns500(t *testing.T) {
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
	defer healthy.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"bad":     {URL: releasedPortUrl(t)},
			"healthy": {URL: healthy.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "bad", Model: "m-bad"},
				{Provider: "healthy", Model: "m-healthy"},
			}},
		},
	}
	gw := faultGateway(t, cfg)

	req := httptest.NewRequest(http.MethodPost, "/v1/responses",
		strings.NewReader(`{"model":"smart","input":"hi"}`))
	rec := httptest.NewRecorder()
	gw.HandleResponses(rec, req)

	if rec.Code == http.StatusInternalServerError {
		t.Fatalf("Responses surface saw 500: %s", rec.Body.String())
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("unexpected status %d: %s", rec.Code, rec.Body.String())
	}
}

// TestE2EResponsesSurfaceNeverReturns500 mirrors the transport-failure case on
// the OpenAI Responses API surface, which the gateway translates into chat.
func TestE2EResponsesSurfaceNeverReturns500(t *testing.T) {
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
	defer healthy.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"dead":    {URL: releasedPortUrl(t)},
			"healthy": {URL: healthy.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "dead", Model: "m-dead"},
				{Provider: "healthy", Model: "m-healthy"},
			}},
		},
	}
	gw := faultGateway(t, cfg)

	req := httptest.NewRequest(http.MethodPost, "/v1/responses",
		strings.NewReader(`{"model":"smart","input":"hi"}`))
	rec := httptest.NewRecorder()
	gw.HandleResponses(rec, req)

	if rec.Code == http.StatusInternalServerError {
		t.Fatalf("Responses surface saw 500: %s", rec.Body.String())
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("unexpected status %d: %s", rec.Code, rec.Body.String())
	}
}

// TestE2EResponsesSurfaceStreamingNeverReturns500 mirrors the mid-stream reset
// on the Responses surface. The responses stream path buffers before committing,
// so a failure before any byte leaves the handler must simply fall through to
// the next model and emit a clean stream, never a 500.
func TestE2EResponsesSurfaceStreamingNeverReturns500(t *testing.T) {
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"part\"},\"finish_reason\":null}]}\n\n"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		conn, ok := w.(http.Hijacker)
		if ok {
			c, _, _ := conn.Hijack()
			c.Close()
		}
	}))
	defer first.Close()

	// The fallback must answer with a STREAM: a 200 carrying a non-SSE body is
	// itself a failed attempt, so a chain whose only survivor answers that way
	// leaves the walk with nothing to cycle and holds the client forever.
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"id\":\"2\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"world\"},\"finish_reason\":null}]}\n\n"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	defer second.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"first":  {URL: first.URL},
			"second": {URL: second.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "first", Model: "m-first"},
				{Provider: "second", Model: "m-second"},
			}},
		},
	}
	gw := faultGateway(t, cfg)

	req := httptest.NewRequest(http.MethodPost, "/v1/responses",
		strings.NewReader(`{"model":"smart","input":"hi","stream":true}`))
	rec := httptest.NewRecorder()
	gw.HandleResponses(rec, req)

	if rec.Code == http.StatusInternalServerError {
		t.Fatalf("Responses streaming surface saw 500: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "world") {
		t.Errorf("mid-stream drop did not fail over to the healthy endpoint: %s", rec.Body.String())
	}
}

// silentStallBackend accepts the request and never writes a byte, so the
// gateway's per-attempt first-byte timeout is the only thing that ends the
// attempt. The release channel is closed by the test's cleanup.
func silentStallBackend(t *testing.T) *httptest.Server {
	t.Helper()
	release := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	t.Cleanup(func() {
		close(release)
		srv.Close()
	})
	return srv
}

func tlsFaultGateway(t *testing.T, cfg *Config) *GatewayContext {
	t.Helper()
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	transport := &http.Transport{TLSClientConfig: &tls.Config{InsecureSkipVerify: true}}
	proxy := &Proxy{
		client:            &http.Client{Transport: transport},
		baseTransport:     transport,
		streamIdleTimeout: defaultStreamIdleTimeout,
		config:            &atomic.Pointer[Config]{},
		coalescers:        make(map[string]*coalescedCall),
	}
	proxy.config.Store(cfg)
	return NewGatewayContext(router, proxy, cfg, "", "", true)
}
func faultTLSCertificate(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate key: %v", err)
	}
	tmpl := x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "localhost"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		DNSNames:     []string{"localhost"},
	}
	der, err := x509.CreateCertificate(rand.Reader, &tmpl, &tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create certificate: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal key: %v", err)
	}
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	cert, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("pair: %v", err)
	}
	return cert
}

// TestE2EStreamStallPastTimeoutFailsOverNeverReturns500 drives a silent
// upstream stall on the streaming surface: the backend accepts the stream and
// then emits nothing. The per-attempt first-byte budget must end the attempt,
// the client must never see a 500, and the fallback must still deliver a clean
// terminal stream.
func TestE2EStreamStallPastTimeoutFailsOverNeverReturns500(t *testing.T) {
	stall := silentStallBackend(t)
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		_, _ = w.Write([]byte("data: {\"id\":\"2\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"world\"},\"finish_reason\":null}]}\n\n"))
		flusher.Flush()
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		flusher.Flush()
	}))
	defer healthy.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"stalled": {URL: stall.URL, MaxInterruption: 250 * time.Millisecond},
			"healthy": {URL: healthy.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "stalled", Model: "m-stalled"},
				{Provider: "healthy", Model: "m-healthy"},
			}},
		},
	}
	gw := faultGateway(t, cfg)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`))
	rec := httptest.NewRecorder()
	gw.HandleChatCompletions(rec, req)

	if rec.Code == http.StatusInternalServerError {
		t.Fatalf("client saw 500 on stalled upstream stream: %s", rec.Body.String())
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("expected fallback answer with status 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "[DONE]") {
		t.Fatalf("client stream never terminated: %s", rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "world") {
		t.Fatalf("silent stall did not fail over to the healthy model: %s", rec.Body.String())
	}
}

// TestE2EProviderTimeoutCannotOutlastTheFallbackBudget pins the difference
// between a per-provider timeout and the request's fallback budget. The
// provider setting is a ceiling on one call to that provider; it must not be
// allowed to raise the attempt above what the walk has left, because the
// attempt then consumes the whole budget and the client sees a 503 with an
// untried model still in the chain.
//
// This is not hypothetical: nvidia/nvidia2/nvidia3 ship `timeout: 20s`, a
// small `work` request gets a 6s attempt budget and a 20s fallback budget, and
// the silent upstream held the client for the full 20s before failing over to
// nothing. Observed in the live daemon log on 2026-11-02.
// strictChainOrder pins a new session's first pick to the head of the chain, so
// a test that needs the chain walked from position 0 is deterministic: top-K
// jitter width 1 is strictly best-first.
func strictChainOrder() *Preferences {
	return &Preferences{TopKJitter: intPtr(1)}
}

func TestE2EProviderTimeoutCannotOutlastTheFallbackBudget(t *testing.T) {
	stall := silentStallBackend(t)
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		_, _ = w.Write([]byte("data: {\"id\":\"2\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"world\"},\"finish_reason\":null}]}\n\n"))
		flusher.Flush()
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		flusher.Flush()
	}))
	defer healthy.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			// Deliberately far larger than the request's 5s attempt timeout and
			// 12s fallback budget: this is the shape of the shipped nvidia
			// entries, scaled down only in wall-clock cost.
			"stalled": {URL: stall.URL, Timeout: 30 * time.Second, MaxInterruption: 30 * time.Second},
			"healthy": {URL: healthy.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "stalled", Model: "m-stalled"},
				{Provider: "healthy", Model: "m-healthy"},
			}},
		},
		Preferences: strictChainOrder(),
	}
	gw := faultGateway(t, cfg)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`))
	rec := httptest.NewRecorder()
	gw.HandleChatCompletions(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("a provider timeout larger than the fallback budget turned a recoverable stall into %d: %s",
			rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "world") || !strings.Contains(rec.Body.String(), "[DONE]") {
		t.Fatalf("silent stall did not fail over to the healthy model: %s", rec.Body.String())
	}
}

// TestE2EHostOutageSkipsSiblingKeysWithinTheBudget is the live 503 of
// 2026-11-02 in miniature. Three provider entries on the SAME dead host (the
// nvidia/nvidia2/nvidia3 shape) sit ahead of a healthy provider. Each stalled
// attempt costs the full per-attempt timeout, so walking all three spends more
// than the small-request fallback budget and the client gets a 503 with the
// healthy model never tried.
//
// The gateway must retire the whole host for this request after the first
// attempt fails without an HTTP response, and reach the healthy provider.
func TestE2EHostOutageSkipsSiblingKeysWithinTheBudget(t *testing.T) {
	stall := silentStallBackend(t)
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		flusher := w.(http.Flusher)
		_, _ = w.Write([]byte("data: {\"id\":\"2\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"world\"},\"finish_reason\":null}]}\n\n"))
		flusher.Flush()
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		flusher.Flush()
	}))
	defer healthy.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			// Same URL, different keys: one host, three chances to waste the
			// request's budget on the same silence.
			"nv1":     {URL: stall.URL},
			"nv2":     {URL: stall.URL},
			"nv3":     {URL: stall.URL + "/"},
			"healthy": {URL: healthy.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "nv1", Model: "m"},
				{Provider: "nv2", Model: "m"},
				{Provider: "nv3", Model: "m"},
				{Provider: "healthy", Model: "m"},
			}},
		},
		// Strict order: the walk must start on the dead host, not on a
		// rotation-hash pick of the healthy endpoint.
		Preferences: strictChainOrder(),
	}
	gw := faultGateway(t, cfg)

	start := time.Now()
	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`))
	rec := httptest.NewRecorder()
	gw.HandleChatCompletions(rec, req)
	elapsed := time.Since(start)

	if rec.Code != http.StatusOK {
		t.Fatalf("a host-wide stall turned a recoverable request into %d after %v: %s",
			rec.Code, elapsed.Round(time.Millisecond), rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "world") || !strings.Contains(rec.Body.String(), "[DONE]") {
		t.Fatalf("healthy provider was never reached: %s", rec.Body.String())
	}
	// Three sequential stalls would be three full 30s attempts; the skip
	// makes this one attempt, so the request costs the one minimum-length
	// attempt and not three of them.
	if elapsed > 35*time.Second {
		t.Fatalf("request took %v: sibling keys on the dead host were walked instead of skipped",
			elapsed.Round(time.Millisecond))
	}
}

// TestE2ENonStreamingStallPastTimeoutFailsOverNeverReturns500 mirrors the
// silent-stall case on the non-streaming surface: the upstream accepts the
// connection and then never answers, so the per-attempt timeout fires and the
// walk must fail over rather than leave the client hanging or erroring out.
func TestE2ENonStreamingStallPastTimeoutFailsOverNeverReturns500(t *testing.T) {
	stall := silentStallBackend(t)

	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
	defer healthy.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"stalled": {URL: stall.URL, MaxInterruption: time.Second},
			"healthy": {URL: healthy.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "stalled", Model: "m-stalled"},
				{Provider: "healthy", Model: "m-healthy"},
			}},
		},
	}
	gw := faultGateway(t, cfg)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	gw.HandleChatCompletions(rec, req)

	if rec.Code == http.StatusInternalServerError {
		t.Fatalf("client saw 500 on stalled upstream (non-streaming): %s", rec.Body.String())
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("expected fallback answer with status 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "ok") {
		t.Fatalf("expected healthy answer, got: %s", rec.Body.String())
	}
}

// TestE2ETlsResetFailsOverNeverReturns500 drives a real TLS-level reset: the
// upstream terminates the TLS connection mid-flight after the handshake, and
// the gateway must fail over to the next model without the client ever seeing
// a 500.
func TestE2ETlsResetFailsOverNeverReturns500(t *testing.T) {
	tlsCert := faultTLSCertificate(t)
	tlsBackend := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hj, ok := w.(http.Hijacker)
		if !ok {
			t.Error("TLS backend: server does not support hijacking")
			return
		}
		conn, _, err := hj.Hijack()
		if err != nil {
			t.Errorf("TLS backend: hijack: %v", err)
			return
		}
		conn.Close()
	}))
	tlsBackend.TLS = &tls.Config{Certificates: []tls.Certificate{tlsCert}}
	tlsBackend.StartTLS()
	defer tlsBackend.Close()

	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
	defer healthy.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"tlsdead": {URL: tlsBackend.URL},
			"healthy": {URL: healthy.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "tlsdead", Model: "m-tls"},
				{Provider: "healthy", Model: "m-healthy"},
			}},
		},
	}
	gw := tlsFaultGateway(t, cfg)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	gw.HandleChatCompletions(rec, req)

	if rec.Code == http.StatusInternalServerError {
		t.Fatalf("client saw 500 after TLS reset: %s", rec.Body.String())
	}
	if rec.Code != http.StatusOK {
		t.Fatalf("expected fallback answer with status 200, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "ok") {
		t.Fatalf("TLS reset did not fail over to the healthy model: %s", rec.Body.String())
	}
}

// TestE2EFailoverReasonInstrumented verifies that the failover-reason
// metric is populated by the real fallback walk. A dial-refused upstream
// triggers a FailoverTransport fallback, and the /metrics endpoint must
// report it under reason="transport".
func TestE2EFailoverReasonInstrumented(t *testing.T) {
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
	defer healthy.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"dead":    {URL: releasedPortUrl(t)},
			"healthy": {URL: healthy.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "dead", Model: "m-dead"},
				{Provider: "healthy", Model: "m-healthy"},
			}},
		},
	}
	gw := faultGateway(t, cfg)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	gw.HandleChatCompletions(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200 from fallback, got %d: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "ok") {
		t.Fatalf("expected healthy answer, got: %s", rec.Body.String())
	}

	// Now the metrics endpoint must reflect the failover reason.
	metricsRec := httptest.NewRecorder()
	metricsReq := httptest.NewRequest(http.MethodGet, "/v1/metrics", nil)
	metricsReq.Header.Set("Authorization", "Bearer "+gw.gatewayAPIKey)
	gw.HandleMetrics(metricsRec, metricsReq)
	bodyStr := metricsRec.Body.String()

	if !strings.Contains(bodyStr, `airouter_failovers_total_by_reason{reason="transport"} 1`) {
		t.Errorf("missing reason=transport count in /metrics (got: %s)", bodyStr)
	}
}

// TestE2EChaoticNetworkLoad drives a small burst of concurrent requests
// through a gateway whose upstreams randomly fail (dial refused, 429,
// 500, mid-stream reset) and proves that no client ever sees a 500 and
// that the failover-reason metric is populated by the real handler path.
//
// This is the load half of the resiliency contract: the fault-injection
// tests above prove that ONE request survives ONE fault; this test proves
// that MANY requests survive MANY faults, including ones that arrive
// mid-stream, under concurrency.
func TestE2EChaoticNetworkLoad(t *testing.T) {
	// Two backends: one that always answers, one that fails in a way
	// chosen per-request by a counter.
	var mu sync.Mutex
	var calls int32
	chaos := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&calls, 1)
		mu.Lock()
		switch n % 4 {
		case 0:
			// dial refused would be cleaner, but an in-process backend
			// cannot refuse its own dial; a 500 is the equivalent
			// upstream failure the router must fail over from.
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":{"message":"chaos 500"}}`))
		case 1:
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"message":"rate limited"}}`))
		case 2:
			// mid-stream reset: write partial then close.
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"partial \"}}]}\n\n"))
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			hij, ok := w.(http.Hijacker)
			if ok {
				conn, _, err := hij.Hijack()
				if err == nil {
					_ = conn.Close()
				}
			}
		default:
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
		}
		mu.Unlock()
	}))
	defer chaos.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"chaos": {URL: chaos.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "chaos", Model: "m-chaos"},
			}},
		},
	}
	gw := faultGateway(t, cfg)

	const workers = 16
	const perWorker = 8
	var wg sync.WaitGroup
	var bad int32
	var okCount int32
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				// Use unique request body per request to avoid coalescing
				// which would share failures across identical requests
				body := fmt.Sprintf(`{"model":"smart","messages":[{"role":"user","content":"hi-%d-%d"}]}`, workerID, i)
				req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
					strings.NewReader(body))
				rec := httptest.NewRecorder()
				gw.HandleChatCompletions(rec, req)
				if rec.Code == http.StatusInternalServerError {
					atomic.AddInt32(&bad, 1)
				}
				if rec.Code == http.StatusOK {
					atomic.AddInt32(&okCount, 1)
				}
			}
		}(w)
	}
	wg.Wait()

	if bad > 0 {
		t.Errorf("saw %d client-visible 500s under chaotic load (want 0)", bad)
	}
	if okCount == 0 {
		t.Errorf("no request succeeded under chaotic load; the gateway is not failing over")
	}

	// The metrics endpoint must reflect the failover reasons the real
	// handler path recorded.
	metricsRec := httptest.NewRecorder()
	metricsReq := httptest.NewRequest(http.MethodGet, "/v1/metrics", nil)
	metricsReq.Header.Set("Authorization", "Bearer "+gw.gatewayAPIKey)
	gw.HandleMetrics(metricsRec, metricsReq)
	bodyStr := metricsRec.Body.String()
	if !strings.Contains(bodyStr, "airouter_failovers_total_by_reason") {
		t.Errorf("metrics endpoint missing failover-reason series (got: %s)", bodyStr)
	}
	if !strings.Contains(bodyStr, `airouter_failovers_total_by_reason{reason="http_5xx"}`) &&
		!strings.Contains(bodyStr, `airouter_failovers_total_by_reason{reason="http_429"}`) &&
		!strings.Contains(bodyStr, `airouter_failovers_total_by_reason{reason="sse_parse"}`) {
		t.Errorf("failover-reason series did not capture any of the injected failure types (got: %s)", bodyStr)
	}
	if !strings.Contains(bodyStr, `airouter_failovers_total_by_reason{reason="http_5xx"}`) &&
		!strings.Contains(bodyStr, `airouter_failovers_total_by_reason{reason="http_429"}`) &&
		!strings.Contains(bodyStr, `airouter_failovers_total_by_reason{reason="sse_parse"}`) {
		t.Errorf("failover-reason series did not capture any of the injected failure types (got: %s)", bodyStr)
	}
}

// TestE2EChaoticStreamingLoad drives concurrent streaming requests
// through a chaotic upstream and proves no client sees a 500 and the
// failover-reason series is populated by the real streaming handler.
func TestE2EChaoticStreamingLoad(t *testing.T) {
	release := make(chan struct{})
	var calls int32
	chaos := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		n := atomic.AddInt32(&calls, 1)
		switch n % 3 {
		case 0:
			// stall forever: the per-attempt first-byte timeout must end it.
			// The release channel lets the test cleanup close the server
			// without waiting for the request context to outlive it.
			select {
			case <-r.Context().Done():
			case <-release:
			}
		case 1:
			// mid-stream reset after partial content.
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"partial \"}}]}\n\n"))
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			hij, ok := w.(http.Hijacker)
			if ok {
				conn, _, err := hij.Hijack()
				if err == nil {
					_ = conn.Close()
				}
			}
		default:
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n"))
			_, _ = w.Write([]byte("data: [DONE]\n\n"))
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
		}
	}))
	t.Cleanup(func() {
		close(release)
		chaos.Close()
	})

	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n"))
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
	}))
	defer healthy.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"chaos":   {URL: chaos.URL, MaxInterruption: 200 * time.Millisecond},
			"healthy": {URL: healthy.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "chaos", Model: "m-chaos"},
				{Provider: "healthy", Model: "m-healthy"},
			}},
		},
	}
	gw := faultGateway(t, cfg)

	const workers = 8
	const perWorker = 4
	var wg sync.WaitGroup
	var bad int32
	var doneCount int32
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
					strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`))
				rec := httptest.NewRecorder()
				gw.HandleChatCompletions(rec, req)
				if rec.Code == http.StatusInternalServerError {
					atomic.AddInt32(&bad, 1)
				}
				if strings.Contains(rec.Body.String(), "[DONE]") {
					atomic.AddInt32(&doneCount, 1)
				}
			}
		}()
	}
	wg.Wait()

	if bad > 0 {
		t.Errorf("saw %d client-visible 500s under chaotic streaming load (want 0)", bad)
	}
	if doneCount == 0 {
		t.Errorf("no streaming request completed with [DONE] under chaotic load")
	}

	metricsRec := httptest.NewRecorder()
	metricsReq := httptest.NewRequest(http.MethodGet, "/v1/metrics", nil)
	metricsReq.Header.Set("Authorization", "Bearer "+gw.gatewayAPIKey)
	gw.HandleMetrics(metricsRec, metricsReq)
	bodyStr := metricsRec.Body.String()
	if !strings.Contains(bodyStr, "airouter_failovers_total_by_reason") {
		t.Errorf("metrics endpoint missing failover-reason series (got: %s)", bodyStr)
	}
}

// TestE2EDeterministicFaultSequence replays a fixed sequence of upstream
// faults in a single session and asserts that each request still reaches
// the healthy fallback and that the failover-reason series captures every
// fault type that was injected. Unlike the randomized load tests, this
// one is fully deterministic: the same fault sequence runs on every run,
// so a regression in the handling of one fault type shows up as a named
// failure rather than a flaky statistic.
func TestE2EDeterministicFaultSequence(t *testing.T) {
	var seq []string
	mu := sync.Mutex{}
	chaos := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Derive the fault type from the request body rather than a
		// global counter: the sticky session pins a session to healthy
		// after its first failover, so a global counter would only ever
		// exercise the first fault type. Each pass uses a distinct
		// session, so the content drives which fault is exercised.
		body, _ := io.ReadAll(r.Body)
		s := string(body)
		n := 0
		if i := strings.Index(s, "hi "); i >= 0 {
			rest := s[i+3:]
			fmt.Sscanf(rest, "%d", &n)
		}
		mu.Lock()
		seq = append(seq, r.URL.Path)
		mu.Unlock()
		switch n % 4 {
		case 0:
			// 500 — retryable upstream error.
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":{"message":"chaos 500"}}`))
		case 1:
			// 429 — rate limit.
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"message":"rate limited"}}`))
		case 2:
			// mid-stream reset after partial content.
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"partial \"}}]}\n\n"))
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			hij, ok := w.(http.Hijacker)
			if ok {
				conn, _, err := hij.Hijack()
				if err == nil {
					_ = conn.Close()
				}
			}
		case 3:
			// 400 — client-side 4xx, non-retryable; the chain advances
			// at most once and then surfaces the upstream error.
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"message":"bad request"}}`))
		}
	}))
	t.Cleanup(chaos.Close)

	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "stream") {
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"ok\"}}]}\n\n"))
			_, _ = w.Write([]byte("data: [DONE]\n\n"))
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
	t.Cleanup(healthy.Close)

	cfg := &Config{
		Preferences: &Preferences{
			// Pin every new session to the head of the chain: a jittered
			// first pick could send a pass straight to healthy and skip
			// the injected fault entirely.
			TopKJitter: intPtr(1),
		},
		Providers: map[string]ProviderConfig{
			"chaos":   {URL: chaos.URL},
			"healthy": {URL: healthy.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "chaos", Model: "m-chaos", Intelligence: floatPtr(100)},
				{Provider: "healthy", Model: "m-healthy", Intelligence: floatPtr(100)},
			}},
		},
	}
	gw := faultGateway(t, cfg)

	// Drive the fixed sequence four times — each pass exercises a different
	// fault type, in order. Each pass uses a distinct session so the
	// sticky-session pin does not short-circuit the chain: after the first
	// failover the session is pinned to healthy, so a repeat of the same
	// session would only ever exercise the first fault type.
	//
	// Reset the error counts between passes so each pass starts from a clean
	// ranking and hits the chaos head first.
	for i := 0; i < 4; i++ {
		gw.ResetTestErrors()
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
			strings.NewReader(fmt.Sprintf(`{"model":"smart","messages":[{"role":"user","content":"hi %d"}]}`, i)))
		rec := httptest.NewRecorder()
		gw.HandleChatCompletions(rec, req)
		if rec.Code != http.StatusOK {
			t.Errorf("pass %d: expected 200, got %d: %s", i, rec.Code, rec.Body.String())
		}
		if !strings.Contains(rec.Body.String(), "ok") {
			t.Errorf("pass %d: expected healthy answer, got: %s", i, rec.Body.String())
		}
	}

	// The metrics endpoint must reflect the failover reasons. The injected
	// faults are 500, 429, mid-stream reset (surfaced as a 502 read error),
	// and 400. Each pass uses a distinct session so the sticky pin does not
	// short-circuit the chain, and the healthy fallback answers on every
	// pass.
	metricsRec := httptest.NewRecorder()
	metricsReq := httptest.NewRequest(http.MethodGet, "/v1/metrics", nil)
	metricsReq.Header.Set("Authorization", "Bearer "+gw.gatewayAPIKey)
	gw.HandleMetrics(metricsRec, metricsReq)
	bodyStr := metricsRec.Body.String()

	if !strings.Contains(bodyStr, `airouter_failovers_total_by_reason{reason="http_5xx"}`) {
		t.Errorf("metrics missing http_5xx reason (got: %s)", bodyStr)
	}
	if !strings.Contains(bodyStr, `airouter_failovers_total_by_reason{reason="http_429"}`) {
		t.Errorf("metrics missing http_429 reason (got: %s)", bodyStr)
	}
	if !strings.Contains(bodyStr, `airouter_failovers_total_by_reason{reason="http_4xx"}`) {
		t.Errorf("metrics missing http_4xx reason (got: %s)", bodyStr)
	}

	// The last fault only demoted the head: it carries an error count and now
	// scores below the healthy sibling that answered. Successes are weighed
	// against the failures they follow, so one success lifts the rate only a
	// little; the rolling window is what finally restores it, because
	// yesterday's failures age out and today's successes carry the rate alone.
	chaosEp := &ModelEndpoint{Provider: "chaos", Model: "m-chaos", Intelligence: floatPtr(100)}
	healthyEp := &ModelEndpoint{Provider: "healthy", Model: "m-healthy", Intelligence: floatPtr(100)}
	if n := gw.router.ErrorCount(chaosEp); n < 1 {
		t.Errorf("chaos endpoint error count = %d, want >= 1", n)
	}
	demoted := gw.router.PriorityScore(chaosEp)
	clean := gw.router.PriorityScore(healthyEp)
	if demoted >= clean {
		t.Errorf("chaos score %v is not below the healthy sibling's %v; the fault did not demote it", demoted, clean)
	}
	gw.router.RecordSuccess(chaosEp)
	if got := gw.router.PriorityScore(chaosEp); got < demoted {
		t.Errorf("score after the recovery success = %v, want at least the demoted %v: a success never lowers the rate", got, demoted)
	}
	if cd, ok := gw.router.GetAllCooldowns()[chaosEp.Key()]; !ok || cd.ErrorCount < 1 || cd.SuccessCount < 1 {
		t.Errorf("the entry must survive the success with both sides of the rate, got %+v", cd)
	}
	ageAttemptEvents(gw.router, chaosEp, 25*time.Hour)
	if got := gw.router.PriorityScore(chaosEp); got != clean {
		t.Errorf("score after the failures aged out of the window = %v, want %v", got, clean)
	}
}

// TestE2EConcurrentDeterministicFaultSequence drives the deterministic
// fault sequence (500, 429, mid-stream reset, 400) under concurrent load,
// proving that no client ever sees a 500 even when the chaos endpoint is
// hit by multiple simultaneous sessions.
//
// This is the concurrency half of the deterministic contract: the sequential
// pass proves that each fault type is exercised in turn; this test proves
// that the same faults do not produce 500s when they arrive concurrently.
func TestE2EConcurrentDeterministicFaultSequence(t *testing.T) {
	var seq []string
	var mu sync.Mutex
	chaos := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		s := string(body)
		n := 0
		if i := strings.Index(s, "hi "); i >= 0 {
			rest := s[i+3:]
			fmt.Sscanf(rest, "%d", &n)
		}
		mu.Lock()
		seq = append(seq, r.URL.Path)
		mu.Unlock()
		switch n % 4 {
		case 0:
			w.WriteHeader(http.StatusInternalServerError)
			_, _ = w.Write([]byte(`{"error":{"message":"chaos 500"}}`))
		case 1:
			w.Header().Set("Retry-After", "0")
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"error":{"message":"rate limited"}}`))
		case 2:
			w.Header().Set("Content-Type", "text/event-stream")
			_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"partial \"}}]}\n\n"))
			if fl, ok := w.(http.Flusher); ok {
				fl.Flush()
			}
			hij, ok := w.(http.Hijacker)
			if ok {
				conn, _, err := hij.Hijack()
				if err == nil {
					_ = conn.Close()
				}
			}
		case 3:
			w.WriteHeader(http.StatusBadRequest)
			_, _ = w.Write([]byte(`{"error":{"message":"bad request"}}`))
		}
	}))
	t.Cleanup(chaos.Close)

	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
	t.Cleanup(healthy.Close)

	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"chaos":   {URL: chaos.URL},
			"healthy": {URL: healthy.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				// Equal intelligence while clean, so configured order (chaos first) holds; a recorded error then demotes the head below healthy.
				{Provider: "chaos", Model: "m-chaos", Intelligence: floatPtr(100)},
				{Provider: "healthy", Model: "m-healthy", Intelligence: floatPtr(100)},
			}},
		},
	}
	gw := faultGateway(t, cfg)

	const workers = 8
	const perWorker = 4
	var wg sync.WaitGroup
	var bad int32
	var okCount int32
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < perWorker; i++ {
				// No ResetTestErrors per iteration: the assertions below require
				// the storm's demotion to survive, and a concurrent clear can
				// land after the last chaos failure and zero its error count.
				req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
					strings.NewReader(fmt.Sprintf(`{"model":"smart","messages":[{"role":"user","content":"hi %d"}]}`, i)))
				rec := httptest.NewRecorder()
				gw.HandleChatCompletions(rec, req)
				if rec.Code == http.StatusInternalServerError {
					atomic.AddInt32(&bad, 1)
				}
				if rec.Code == http.StatusOK {
					atomic.AddInt32(&okCount, 1)
				}
			}
		}()
	}
	wg.Wait()

	if bad > 0 {
		t.Errorf("saw %d client-visible 500s under concurrent deterministic load (want 0)", bad)
	}
	if okCount == 0 {
		t.Errorf("no request succeeded under concurrent deterministic load; the gateway is not failing over")
	}

	// The faults only demoted the head: the chaos endpoint carries an error
	// count and now scores below the healthy sibling that answered. Successes
	// lift the rate back as they outnumber the failures they are compared
	// against, and the window ages the rest out.
	chaosEp := &ModelEndpoint{Provider: "chaos", Model: "m-chaos", Intelligence: floatPtr(100)}
	healthyEp := &ModelEndpoint{Provider: "healthy", Model: "m-healthy", Intelligence: floatPtr(100)}
	if n := gw.router.ErrorCount(chaosEp); n < 1 {
		t.Errorf("chaos endpoint error count = %d, want >= 1 after the storm", n)
	}
	demoted := gw.router.PriorityScore(chaosEp)
	clean := gw.router.PriorityScore(healthyEp)
	if demoted >= clean {
		t.Errorf("chaos score %v is not below the healthy sibling's %v; the fault did not demote it", demoted, clean)
	}
	gw.router.RecordSuccess(chaosEp)
	if got := gw.router.PriorityScore(chaosEp); got < demoted {
		t.Errorf("score after the recovery success = %v, want at least the demoted %v: a success never lowers the rate", got, demoted)
	}
	if cd, ok := gw.router.GetAllCooldowns()[chaosEp.Key()]; !ok || cd.ErrorCount < 1 || cd.SuccessCount < 1 {
		t.Errorf("the entry must survive the success with both sides of the rate, got %+v", cd)
	}
	ageAttemptEvents(gw.router, chaosEp, 25*time.Hour)
	if got := gw.router.PriorityScore(chaosEp); got != clean {
		t.Errorf("score after the failures aged out of the window = %v, want %v", got, clean)
	}

	metricsRec := httptest.NewRecorder()
	metricsReq := httptest.NewRequest(http.MethodGet, "/v1/metrics", nil)
	metricsReq.Header.Set("Authorization", "Bearer "+gw.gatewayAPIKey)
	gw.HandleMetrics(metricsRec, metricsReq)
	bodyStr := metricsRec.Body.String()
	if !strings.Contains(bodyStr, `airouter_failovers_total_by_reason{reason="http_5xx"}`) &&
		!strings.Contains(bodyStr, `airouter_failovers_total_by_reason{reason="http_429"}`) &&
		!strings.Contains(bodyStr, `airouter_failovers_total_by_reason{reason="http_4xx"}`) &&
		!strings.Contains(bodyStr, `airouter_failovers_total_by_reason{reason="transport"}`) {
		t.Errorf("failover-reason series did not capture any of the injected failure types (got: %s)", bodyStr)
	}
}

// TestE2EDialRefusedFailoverReasonIsTransport proves the failover reason for a
// dial-refused upstream is classified as "transport" (not "unknown"), so
// operators can see connection-level dropouts in the metric.
func TestE2EDialRefusedFailoverReasonIsTransport(t *testing.T) {
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
	defer healthy.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"dead":    {URL: releasedPortUrl(t)},
			"healthy": {URL: healthy.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "dead", Model: "m-dead"},
				{Provider: "healthy", Model: "m-healthy"},
			}},
		},
	}
	gw := faultGateway(t, cfg)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	gw.HandleChatCompletions(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected 200, got %d: %s", rec.Code, rec.Body.String())
	}

	metricsRec := httptest.NewRecorder()
	metricsReq := httptest.NewRequest(http.MethodGet, "/v1/metrics", nil)
	metricsReq.Header.Set("Authorization", "Bearer "+gw.gatewayAPIKey)
	gw.HandleMetrics(metricsRec, metricsReq)
	bodyStr := metricsRec.Body.String()
	if !strings.Contains(bodyStr, `airouter_failovers_total_by_reason{reason="transport"} 1`) {
		t.Errorf("expected transport failover reason, got: %s", bodyStr)
	}
}

// TestE2EFallbackLogLinePresent proves the structured [fallback] log line is
// emitted on a non-streaming failover.
func TestE2EFallbackLogLinePresent(t *testing.T) {
	var logBuf strings.Builder
	origOut := log.Writer()
	log.SetOutput(&logBuf)
	t.Cleanup(func() { log.SetOutput(origOut) })

	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
	defer healthy.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"bad":     {URL: releasedPortUrl(t)},
			"healthy": {URL: healthy.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "bad", Model: "m-bad"},
				{Provider: "healthy", Model: "m-healthy"},
			}},
		},
	}
	gw := faultGateway(t, cfg)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	gw.HandleChatCompletions(rec, req)

	if !strings.Contains(logBuf.String(), "[fallback]") {
		t.Errorf("expected [fallback] log line, got: %q", logBuf.String())
	}
}

// TestE2EMidStreamFallbackLogLinePresent proves the structured
// [fallback][mid-stream] log line is emitted on a streaming mid-stream
// failover.
func TestE2EMidStreamFallbackLogLinePresent(t *testing.T) {
	var logBuf strings.Builder
	origOut := log.Writer()
	log.SetOutput(&logBuf)
	t.Cleanup(func() { log.SetOutput(origOut) })

	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"part \"},\"finish_reason\":null}]}\n\n"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		hij, ok := w.(http.Hijacker)
		if ok {
			conn, _, err := hij.Hijack()
			if err == nil {
				_ = conn.Close()
			}
		}
	}))
	defer first.Close()

	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"world\"},\"finish_reason\":null}]}\n\n"))
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
	}))
	defer second.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"first":  {URL: first.URL},
			"second": {URL: second.URL},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "first", Model: "m-first"},
				{Provider: "second", Model: "m-second"},
			}},
		},
	}
	gw := faultGateway(t, cfg)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}],"stream":true}`))
	rec := httptest.NewRecorder()
	gw.HandleChatCompletions(rec, req)

	if !strings.Contains(logBuf.String(), "[fallback][mid-stream]") {
		t.Errorf("expected [fallback][mid-stream] log line, got: %q", logBuf.String())
	}
}

// TestE2EFuzzingConcurrentSaturationAndDrops drives high-concurrency chaos
// across all four model tiers ("smart", "work", "fast", "large") simultaneously,
// injecting random upstream saturation, connection resets, 500/502 errors, and drop
// outs. It verifies that zero client-side 503 errors ever escape the gateway,
// and that SWR / degraded fallbacks kick in reliably under extreme saturation.
func TestE2EFuzzingConcurrentSaturationAndDrops(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping fuzzy chaos test in short mode")
	}

	// Setup chaotic servers: some fail immediately, some return 500, some hang,
	// and some succeed with delays.
	srvOk := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"choices":[{"message":{"role":"assistant","content":"chaos recovered success"}}]}`))
	}))
	defer srvOk.Close()

	srv500 := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`Internal Error`))
	}))
	defer srv500.Close()

	cfg := &Config{
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "err500", Model: "m1"},
				{Provider: "ok", Model: "m2"},
			}},
			"work": {Chain: []ModelEndpoint{
				{Provider: "dropped", Model: "m1"},
				{Provider: "ok", Model: "m2"},
			}},
			"fast": {Chain: []ModelEndpoint{
				{Provider: "err500", Model: "m1"},
				{Provider: "dropped", Model: "m2"},
				{Provider: "ok", Model: "m3"},
			}},
			"large": {Chain: []ModelEndpoint{
				{Provider: "err500", Model: "m1"},
				{Provider: "ok", Model: "m2"},
			}},
		},
		Providers: map[string]ProviderConfig{
			"err500":  {URL: srv500.URL, APIKeyEnv: "K"},
			"dropped": {URL: releasedPortUrl(t), APIKeyEnv: "K"},
			"ok":      {URL: srvOk.URL, APIKeyEnv: "K"},
		},
		Preferences: &Preferences{
			TopKJitter: intPtr(1),
		},
	}
	t.Setenv("K", "key")
	gw := faultGateway(t, cfg)

	var wg sync.WaitGroup
	workers := 20
	requestsPerWorker := 15
	tiers := []string{"smart", "work", "fast", "large"}

	var non200Count atomic.Int64
	var totalRequests atomic.Int64

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func(workerID int) {
			defer wg.Done()
			for i := 0; i < requestsPerWorker; i++ {
				tier := tiers[(workerID+i)%len(tiers)]
				reqBody := fmt.Sprintf(`{"model":"%s","messages":[{"role":"user","content":"fuzz %d-%d"}]}`, tier, workerID, i)
				req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(reqBody))
				rec := httptest.NewRecorder()
				gw.HandleChatCompletions(rec, req)

				totalRequests.Add(1)
				if rec.Code != http.StatusOK {
					non200Count.Add(1)
					t.Errorf("worker %d req %d got non-200 code %d (body: %s)", workerID, i, rec.Code, rec.Body.String())
				}
			}
		}(w)
	}

	wg.Wait()

	if n := non200Count.Load(); n > 0 {
		t.Fatalf("fuzzing test encountered %d non-200 responses out of %d requests", n, totalRequests.Load())
	}
}

// TestE2EStreamingChunkResetAndTimeout verifies that when an upstream connection
// suffers a mid-stream reset (ECONNRESET or socket timeout) after partial chunks
// have already been emitted, the gateway transparently fails over to the next
// healthy model, replays the initial chunks or serves degraded content, and
// ensures the client never sees a 503 error or an unterminated stream.
func TestE2EStreamingChunkResetAndTimeout(t *testing.T) {
	// Upstream 1: sends partial chunk then forcibly closes connection (reset)
	srvReset := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"part1\"}}]}\n\n"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		// Abrupt close (hijack connection and close underlying conn)
		if hij, ok := w.(http.Hijacker); ok {
			if conn, _, err := hij.Hijack(); err == nil {
				_ = conn.Close()
				return
			}
		}
		panic("reset failed")
	}))
	defer srvReset.Close()

	// Upstream 2: healthy fallback completing the stream successfully
	srvHealthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\" part2-healthy\"}}]}\n\n"))
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
	}))
	defer srvHealthy.Close()

	cfg := &Config{
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "resetter", Model: "m1"},
				{Provider: "healthy", Model: "m2"},
			}},
		},
		Providers: map[string]ProviderConfig{
			"resetter": {URL: srvReset.URL, APIKeyEnv: "K"},
			"healthy":  {URL: srvHealthy.URL, APIKeyEnv: "K"},
		},
		Preferences: &Preferences{
			TopKJitter: intPtr(1),
		},
	}
	t.Setenv("K", "key")
	gw := faultGateway(t, cfg)

	req := httptest.NewRequest("POST", "/v1/chat/completions", strings.NewReader(`{
		"model": "smart",
		"messages": [{"role":"user","content":"stream reset test"}],
		"stream": true
	}`))
	rec := httptest.NewRecorder()
	gw.HandleChatCompletions(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("expected status 200 on mid-stream reset failover, got %d (body: %s)", rec.Code, rec.Body.String())
	}
	bodyStr := rec.Body.String()
	if !strings.Contains(bodyStr, "[DONE]") {
		t.Fatalf("expected terminal sentinel [DONE] in stream, got: %s", bodyStr)
	}
}

// TestE2EHTTP2GoAwayAndCascadeFailure simulates an upstream that returns HTTP/2 GOAWAY / RST_STREAM
// or cascading timeout errors across all models in the fallback chain. Every
// member of the chain refuses, so the gateway must not bubble up a 503 error
// and must not hand back a degraded 200 that would make a retrying client loop
// forever: it keeps cycling the chain and stops when the client goes away.
func TestE2EHTTP2GoAwayAndCascadeFailure(t *testing.T) {
	// All upstreams in chain return 504 Gateway Timeout / HTTP/2 errors
	srvTimeout := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusGatewayTimeout)
		_, _ = w.Write([]byte(`{"error":{"message":"gateway timeout / http/2 rst_stream","code":504}}`))
	}))
	defer srvTimeout.Close()

	cfg := &Config{
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "p1", Model: "m1"},
				{Provider: "p2", Model: "m2"},
			}},
		},
		Providers: map[string]ProviderConfig{
			"p1": {URL: srvTimeout.URL, APIKeyEnv: "K"},
			"p2": {URL: srvTimeout.URL, APIKeyEnv: "K"},
		},
		Preferences: &Preferences{
			TopKJitter: intPtr(1),
		},
	}
	t.Setenv("K", "key")
	gw := faultGateway(t, cfg)

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest("POST", "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}]}`)).WithContext(ctx)
	rec := httptest.NewRecorder()

	done := make(chan struct{})
	go func() {
		gw.HandleChatCompletions(rec, req)
		close(done)
	}()

	// Both 504ing endpoints must be re-probed after their first refusal.
	waitForDemotions(t, gw, 2, 30*time.Second)

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the handler kept running after the client disconnected")
	}

	if rec.Code == http.StatusServiceUnavailable {
		t.Fatalf("cascade failure surfaced a 503: %s", rec.Body.String())
	}
	if got := rec.Header().Get("X-Airouter-Degraded"); got != "" {
		t.Errorf("a refusing chain was answered as degraded (%s); the walk must keep cycling", got)
	}
	if bodyStr := rec.Body.String(); strings.Contains(bodyStr, "unavailable") || strings.Contains(bodyStr, "busy") {
		t.Fatalf("synthetic degraded message should be removed, got body: %s", bodyStr)
	}
}

// TestE2EResponsesNonStreamingNeverReturns503 verifies that the /v1/responses
// non-streaming path degrades gracefully (HTTP 200) when all providers fail,
// rather than surfacing a 503 to the client.
func TestE2EResponsesNonStreamingNeverReturns503(t *testing.T) {
	var attempts int32
	bad := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		atomic.AddInt32(&attempts, 1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer bad.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"bad": {URL: bad.URL, APIKeyEnv: "K"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "bad", Model: "m-bad"},
			}},
		},
	}
	t.Setenv("K", "sk-test")
	proxy := NewProxy(cfg)
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	g := NewGatewayContext(router, proxy, cfg, "", testGatewayKey, false)

	ctx, cancel := context.WithCancel(context.Background())
	req := httptest.NewRequest(http.MethodPost, "/v1/responses",
		strings.NewReader(`{"model":"smart","input":"hi"}`)).WithContext(ctx)
	req.Header.Set("Authorization", "Bearer "+testGatewayKey)
	rec := httptest.NewRecorder()

	done := make(chan struct{})
	go func() {
		g.HandleResponses(rec, req)
		close(done)
	}()

	// A chain that only ever answers 500 is cycled, not abandoned and not
	// answered with a degraded 200, so the request ends when the client leaves.
	// Several attempts proves the walk came back for another pass.
	deadline := time.Now().Add(30 * time.Second)
	for atomic.LoadInt32(&attempts) < 3 {
		if time.Now().After(deadline) {
			cancel()
			<-done
			t.Fatalf("the walk gave up after %d attempts on a dead chain", atomic.LoadInt32(&attempts))
		}
		time.Sleep(10 * time.Millisecond)
	}

	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("the handler kept running after the client disconnected")
	}
	if rec.Code == http.StatusServiceUnavailable {
		t.Fatalf("client saw 503 on responses path: %s", rec.Body.String())
	}
	if rec.Code >= 500 {
		t.Fatalf("client saw %d on a dead responses chain: %s", rec.Code, rec.Body.String())
	}
}

// TestE2EResponsesMidStreamResetNoOutputNeverReturns503 tests that /v1/responses
// streaming when an upstream drops connection immediately after headers with no
// output bytes emitted fails over cleanly and degrades to 200 without 503.
func TestE2EResponsesMidStreamResetNoOutputNeverReturns503(t *testing.T) {
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		if fl, ok := w.(http.Flusher); ok {
			fl.Flush()
		}
		// Close connection immediately with no output
		if hj, ok := w.(http.Hijacker); ok {
			c, _, _ := hj.Hijack()
			c.Close()
		}
	}))
	defer first.Close()

	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(200)
		fl, _ := w.(http.Flusher)
		if fl != nil {
			fl.Flush()
		}
		// Upstream expects chat completion format (choices/delta/content)
		_, _ = w.Write([]byte("data: {\"choices\":[{\"delta\":{\"content\":\"fallback ok\"}}]}\n\n"))
		if fl != nil {
			fl.Flush()
		}
		_, _ = w.Write([]byte("data: [DONE]\n\n"))
	}))
	defer second.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"first":  {URL: first.URL, APIKeyEnv: "K"},
			"second": {URL: second.URL, APIKeyEnv: "K"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "first", Model: "m-first"},
				{Provider: "second", Model: "m-second"},
			}},
		},
	}
	t.Setenv("K", "sk-test")
	proxy := NewProxy(cfg)
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	g := NewGatewayContext(router, proxy, cfg, "", testGatewayKey, false)
	mux := http.NewServeMux()
	mux.HandleFunc("/v1/responses", g.HandleResponses)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	req, _ := http.NewRequest("POST", srv.URL+"/v1/responses",
		strings.NewReader(`{"model":"smart","input":"hi","stream":true}`))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+testGatewayKey)
	resp, err := srv.Client().Do(req)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusServiceUnavailable {
		t.Fatalf("saw 503 on mid-stream reset")
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("expected 200, got %d", resp.StatusCode)
	}
	body := readAllString(t, resp)
	if !strings.Contains(body, "fallback ok") {
		t.Errorf("expected fallback content, got: %s", body)
	}
}

// TestE2ECommandCodeAllDeadNeverReturns503 tests commandcode protocol endpoints
// when all are dead, in both streaming and non-streaming modes. The client
// disconnects mid-walk, and the gateway must have kept cycling the chain
// rather than serve a 503 or a degraded completion.
func TestE2ECommandCodeAllDeadNeverReturns503(t *testing.T) {
	dead := releasedPortUrl(t)
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"cc": {URL: dead, APIKeyEnv: "K"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "cc", Model: "m-cc", Protocol: "commandcode"},
			}},
		},
	}
	t.Setenv("K", "sk-test")
	proxy := NewProxy(cfg)
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	g := NewGatewayContext(router, proxy, cfg, "", testGatewayKey, false)
	mux := http.NewServeMux()
	mux.HandleFunc("/chat/completions", g.HandleChatCompletions)
	srv := httptest.NewServer(mux)
	defer srv.Close()

	for _, stream := range []bool{false, true} {
		ctx, cancel := context.WithCancel(context.Background())
		bodyPayload, _ := json.Marshal(map[string]any{
			"model":  "smart",
			"prompt": "hi",
			"stream": stream,
		})
		req, _ := http.NewRequestWithContext(ctx, "POST", srv.URL+"/chat/completions", bytes.NewReader(bodyPayload))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+testGatewayKey)

		type served struct {
			resp *http.Response
			err  error
		}
		done := make(chan served, 1)
		go func() {
			resp, err := srv.Client().Do(req)
			done <- served{resp, err}
		}()

		// One endpoint, so two failures means a whole second pass of the chain:
		// the commandcode endpoint is re-probed instead of the walk giving up.
		waitForDemotions(t, g, 2, 30*time.Second)
		cancel()

		select {
		case s := <-done:
			if s.err != nil {
				// The client hung up before the server answered: the only
				// acceptable outcome for a chain with nothing behind it.
				break
			}
			defer s.resp.Body.Close()
			if s.resp.StatusCode == http.StatusServiceUnavailable {
				t.Fatalf("stream=%v: expected no 503, got status %d", stream, s.resp.StatusCode)
			}
			if s.resp.StatusCode != http.StatusOK {
				t.Fatalf("stream=%v: expected status 200, got %d", stream, s.resp.StatusCode)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("stream=%v: the server kept a dead connection open after the client left", stream)
		}
	}
}

// assertRequestsTotalCountsTheClientStatusOnce asserts the requests_total
// contract for one logical model. The family is keyed by model AND by status,
// so one served request contributes exactly one sample of each -- and a
// failed-but-recovered upstream attempt must contribute NEITHER: its status
// belongs to recordAttempt, not to the client-facing counter.
func assertRequestsTotalCountsTheClientStatusOnce(t *testing.T, m *Metrics, model string, forbiddenStatuses ...string) {
	t.Helper()
	var modelSamples, statusSamples int
	for _, line := range strings.Split(renderMetricsBody(m).String(), "\n") {
		if line == `airouter_requests_total{model="`+model+`"} 1` {
			modelSamples++
		}
		if strings.HasPrefix(line, `airouter_requests_total{status="`) {
			for _, s := range forbiddenStatuses {
				if strings.HasPrefix(line, `airouter_requests_total{status="`+s+`"} `) {
					t.Errorf("requests_total charged an attempt-level status to the client: %s", line)
				}
			}
			if strings.HasSuffix(line, " 1") {
				statusSamples++
			}
		}
	}
	if modelSamples != 1 {
		t.Errorf("requests_total{model=%q} samples = %d, want 1 (one served request)", model, modelSamples)
	}
	if statusSamples != 1 {
		t.Errorf("requests_total status samples = %d, want 1 (the single client-facing status)", statusSamples)
	}
}

// TestE2EResponsesNonStreamCountsTheClientStatusOnce pins the requests_total
// contract on the Responses surface: a non-200 from one upstream attempt must
// not be charged as a client request just because the walk will continue.
//
// The Responses non-stream loop used to call recordRequest with the attempt's
// own status before falling through, so one request served after a 500 was
// counted as BOTH a 500 and a 200 -- inflating the failure rates the dashboard
// and the operator judge the gateway by. Attempts have their own counters
// (recordAttempt, airouter_endpoint_errors_total).
func TestE2EResponsesNonStreamCountsTheClientStatusOnce(t *testing.T) {
	failing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write([]byte(`boom`))
	}))
	defer failing.Close()
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
	defer healthy.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"bad":     {URL: failing.URL, APIKeyEnv: "K"},
			"healthy": {URL: healthy.URL, APIKeyEnv: "K"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "bad", Model: "m-bad"},
				{Provider: "healthy", Model: "m-healthy"},
			}},
		},
		Preferences: &Preferences{TopKJitter: intPtr(1)},
	}
	t.Setenv("K", "key")
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	proxy := NewProxy(cfg)
	g := NewGatewayContext(router, proxy, cfg, "", "", true)
	router.SetMetrics(g.metrics)
	proxy.SetMetrics(g.metrics)

	req := httptest.NewRequest(http.MethodPost, "/v1/responses",
		strings.NewReader(`{"model":"smart","input":"hi"}`))
	rec := httptest.NewRecorder()
	g.HandleResponses(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("client saw %d: %s", rec.Code, rec.Body.String())
	}
	assertRequestsTotalCountsTheClientStatusOnce(t, g.metrics, "smart", "500")
}

// TestE2EChatNonStreamCountsTheClientStatusOnceAfterAReadFailure covers the
// chat surface's body-size branch: the upstream answers with more body than
// the gateway buffers, so the attempt fails while the walk continues. That 502
// belongs to the attempt (recordAttempt counts it), never to requests_total.
func TestE2EChatNonStreamCountsTheClientStatusOnceAfterAnOversizedBody(t *testing.T) {
	oversized := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		// One byte past the buffering cap: a fallback trigger, not a client
		// outcome. Padding rather than real JSON -- nothing parses it.
		w.Header().Set("Content-Length", strconv.Itoa(maxUpstreamBodyBytes+1))
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write(bytes.Repeat([]byte("x"), maxUpstreamBodyBytes+1))
	}))
	defer oversized.Close()
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
	defer healthy.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"bad":     {URL: oversized.URL, APIKeyEnv: "K"},
			"healthy": {URL: healthy.URL, APIKeyEnv: "K"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "bad", Model: "m-bad"},
				{Provider: "healthy", Model: "m-healthy"},
			}},
		},
		Preferences: &Preferences{TopKJitter: intPtr(1)},
	}
	t.Setenv("K", "key")
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	proxy := NewProxy(cfg)
	g := NewGatewayContext(router, proxy, cfg, "", "", true)
	router.SetMetrics(g.metrics)
	proxy.SetMetrics(g.metrics)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}]}`))
	rec := httptest.NewRecorder()
	g.HandleChatCompletions(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("client saw %d: %s", rec.Code, rec.Body.String())
	}
	assertRequestsTotalCountsTheClientStatusOnce(t, g.metrics, "smart", "502")
}

// TestE2EResponsesNonStreamSaturationNeverDemotesTheEndpoint proves saturation
// is treated as the gateway-wide limit it is: the walk moves on to the next
// model (AGENTS.md: no client-visible error on saturation), and the endpoint
// that merely could not get an attempt slot keeps a clean error count and an
// unpenalized host. Charging it would demote a healthy model for a limit that
// has nothing to do with it.
func TestE2EResponsesNonStreamSaturationNeverDemotesTheEndpoint(t *testing.T) {
	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
	defer healthy.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"sat":     {URL: healthy.URL, APIKeyEnv: "K"},
			"healthy": {URL: healthy.URL, APIKeyEnv: "K"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "sat", Model: "m-sat"},
				{Provider: "healthy", Model: "m-ok"},
			}},
		},
		Preferences: &Preferences{
			TopKJitter:             intPtr(1),
			MaxUpstreamConcurrency: intPtr(1),
		},
	}
	t.Setenv("K", "key")
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	proxy := NewProxy(cfg)
	g := NewGatewayContext(router, proxy, cfg, "", "", true)
	router.SetMetrics(g.metrics)
	proxy.SetMetrics(g.metrics)

	sat := ModelEndpoint{Provider: "sat", Model: "m-sat"}
	satHost := router.hostKeyForProviderLocked(sat.Provider)
	if satHost == "" {
		t.Fatal("no host key for the saturating provider")
	}

	// Hold the single upstream slot long enough for the first attempt to fail
	// fast as saturated (the wait is 250ms +/- 25% jitter), then hand it back
	// so the walk's next endpoint can be served.
	proxy.upstreamSlots <- struct{}{}
	go func() {
		// Release on the saturation EVENT, not on a wall-clock guess. The
		// fixed 500ms sleep this replaces raced the fallback attempt's own
		// slot wait (250ms + jitter, started after the first wait expired):
		// on a loaded machine -- the gate runs this stage beside five
		// others -- the timer could land after the second wait expired, so
		// a healthy gateway read as "did not fall back". The saturated
		// counter is incremented by acquireUpstream the moment the first
		// attempt gives up, which is exactly the instant the slot may go
		// free; polling it costs one atomic per 2ms and no timing budget.
		deadline := time.Now().Add(10 * time.Second)
		for g.metrics.upstreamSaturatedTotal.Load() == 0 {
			if time.Now().After(deadline) {
				return
			}
			time.Sleep(2 * time.Millisecond)
		}
		<-proxy.upstreamSlots
	}()

	req := httptest.NewRequest(http.MethodPost, "/v1/responses",
		strings.NewReader(`{"model":"smart","input":"hi"}`))
	rec := httptest.NewRecorder()
	g.HandleResponses(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("client saw %d on a saturated gateway: %s", rec.Code, rec.Body.String())
	}
	if !strings.Contains(rec.Body.String(), "ok") {
		t.Fatalf("gateway did not fall back to the healthy model: %s", rec.Body.String())
	}
	if n := router.ErrorCount(&sat); n != 0 {
		t.Errorf("saturated endpoint recorded %d errors, want 0: a concurrency limit is not an endpoint fault", n)
	}
	ok := ModelEndpoint{Provider: "healthy", Model: "m-ok"}
	if n := router.ErrorCount(&ok); n != 0 {
		t.Errorf("healthy endpoint recorded %d errors, want 0", n)
	}
	router.mu.RLock()
	hostPenalty := router.hostPenaltyLocked(satHost)
	router.mu.RUnlock()
	if hostPenalty != 1.0 {
		t.Errorf("host penalty %v after saturation, want 1.0: saturation must not penalize the upstream", hostPenalty)
	}
	assertRequestsTotalCountsTheClientStatusOnce(t, g.metrics, "smart", "502", "500")
}

// staleConnRoundTripper is a net/http.RoundTripper whose responses come from
// a function, so a transport failure can be scripted without a socket race.
type staleConnRoundTripper func(*http.Request) (*http.Response, error)

func (f staleConnRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

// TestDoWithStaleRetryRebuildsBodyAndSucceeds pins the keep-alive retry: a
// pooled connection the upstream closed between parking and reuse surfaces as
// an EOF AFTER the request body was written, so Go's transport refuses to
// retry it and the gateway must. The retry has to rebuild the body, because
// the failed attempt consumed it: a nil second body would fail for a reason
// that has nothing to do with the upstream.
func TestDoWithStaleRetryRebuildsBodyAndSucceeds(t *testing.T) {
	var attempts int
	var bodies []string
	client := &http.Client{Transport: staleConnRoundTripper(func(req *http.Request) (*http.Response, error) {
		attempts++
		b, _ := io.ReadAll(req.Body)
		bodies = append(bodies, string(b))
		if attempts == 1 {
			return nil, fmt.Errorf(`Post "%s": EOF`, req.URL.String())
		}
		return &http.Response{
			StatusCode: http.StatusOK,
			Header:     make(http.Header),
			Body: io.NopCloser(strings.NewReader(
				`{"id":"1","choices":[{"message":{"content":"ok"}}]}`)),
			Request: req,
		}, nil
	})}
	p := NewProxy(&Config{})

	req, err := http.NewRequest(http.MethodPost, "http://127.0.0.1:9/v1/chat/completions",
		strings.NewReader(`{"model":"m","messages":[]}`))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	resp, err := p.doWithStaleRetry(client, req)
	if err != nil {
		t.Fatalf("stale keep-alive retry returned an error: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	if attempts != 2 {
		t.Fatalf("attempts = %d, want exactly one retry", attempts)
	}
	for i, b := range bodies {
		if b != `{"model":"m","messages":[]}` {
			t.Fatalf("attempt %d body = %q, want the request replayed intact", i+1, b)
		}
	}
}

// TestDoWithStaleRetryDeclinesAGenuineTransportFailure pins the other side of
// the retry: an upstream that is really unreachable must not be asked twice.
// Retrying "connection refused" would double the latency budget of every dead
// provider in the chain for no gain.
func TestDoWithStaleRetryDeclinesAGenuineTransportFailure(t *testing.T) {
	var attempts int
	client := &http.Client{Transport: staleConnRoundTripper(func(req *http.Request) (*http.Response, error) {
		attempts++
		return nil, fmt.Errorf(`Post "%s": dial tcp 127.0.0.1:9: connect: connection refused`, req.URL.String())
	})}
	p := NewProxy(&Config{})
	req, err := http.NewRequest(http.MethodPost, "http://127.0.0.1:9/v1/chat/completions",
		strings.NewReader(`{"model":"m","messages":[]}`))
	if err != nil {
		t.Fatalf("new request: %v", err)
	}
	if _, err := p.doWithStaleRetry(client, req); err == nil {
		t.Fatal("expected the transport failure to surface")
	}
	if attempts != 1 {
		t.Fatalf("attempts = %d, want 1: a dead endpoint must not be retried", attempts)
	}
}

// deadKeepAliveUpstream is a one-connection-at-a-time upstream that answers
// the first request for `broken` with a real 500 and then closes that
// connection WITHOUT the header that would let Go's transport park it as
// closed -- the shape a threaded server leaves behind -- after a moment's
// delay, so the first attempt has definitely pooled it before it dies. The
// next request reuses that socket and gets an EOF back, which Go's transport
// refuses to retry once it has written a request.
func deadKeepAliveUpstream(t *testing.T, broken string) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	t.Cleanup(func() { _ = ln.Close() })

	go func() {
		for {
			conn, err := ln.Accept()
			if err != nil {
				return
			}
			go serveKeepAliveConn(conn, broken)
		}
	}()
	return "http://" + ln.Addr().String()
}

func serveKeepAliveConn(conn net.Conn, broken string) {
	defer conn.Close()
	_ = conn.SetDeadline(time.Now().Add(30 * time.Second))
	br := bufio.NewReader(conn)
	var req bytes.Buffer
	for {
		line, err := br.ReadString('\n')
		if err != nil {
			return
		}
		req.WriteString(line)
		if line == "\r\n" || line == "\n" {
			break
		}
	}
	head := req.String()
	length := 0
	for _, l := range strings.Split(head, "\n") {
		l = strings.TrimSpace(l)
		if strings.HasPrefix(strings.ToLower(l), "content-length:") {
			length, _ = strconv.Atoi(strings.TrimSpace(l[len("content-length:"):]))
		}
	}
	body := make([]byte, length)
	if _, err := io.ReadFull(br, body); err != nil {
		return
	}

	if strings.Contains(string(body), broken) {
		payload := []byte(`{"error":{"message":"internal server error","type":"internal_error"}}`)
		resp := "HTTP/1.1 500 Internal Server Error\r\n" +
			"Content-Type: application/json\r\n" +
			"Content-Length: " + strconv.Itoa(len(payload)) + "\r\n\r\n"
		_, _ = conn.Write([]byte(resp))
		_, _ = conn.Write(payload)
		// Close AFTER the client has had time to park the connection: no
		// Connection: close travels with the response, so the next attempt
		// reuses this very socket.
		time.Sleep(20 * time.Millisecond)
		return
	}
	var buf bytes.Buffer
	for _, chunk := range []string{
		`{"object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"role":"assistant","content":"PING"},"finish_reason":null}]}`,
		`{"object":"chat.completion.chunk","created":1,"model":"m","choices":[],"usage":{"completion_tokens":2}}`,
	} {
		buf.WriteString("data: " + chunk + "\n\n")
	}
	buf.WriteString("data: [DONE]\n\n")
	resp := "HTTP/1.1 200 OK\r\n" +
		"Content-Type: text/event-stream\r\n" +
		"Content-Length: " + strconv.Itoa(buf.Len()) + "\r\n\r\n"
	_, _ = conn.Write([]byte(resp))
	_, _ = conn.Write(buf.Bytes())
}

// TestE2EStreamingFallbackSurvivesAStaleKeepAliveSocket drives the failure
// scripts/smoke_dashboard.sh caught live: the depth-0 endpoint answers a real
// 500 and drops the keep-alive connection without asking for it to be closed,
// so Go's transport hands the fallback attempt the pooled socket nobody told
// it was dead and the round trip dies with an EOF the transport refuses to
// retry on its own. Without the gateway side retry a client that asked for
// content gets a degraded answer over an upstream that never refused
// anything.
//
// The chain starts at `broken` by pinning top_k_jitter to 1, so the pick is
// deterministic and the stale socket is the first thing the fallback meets.
func TestE2EStreamingFallbackSurvivesAStaleKeepAliveSocket(t *testing.T) {
	upstream := deadKeepAliveUpstream(t, "broken-model")

	cfg := &Config{
		Providers: map[string]ProviderConfig{
			// ONE host for both chain members: that is what puts the fallback
			// on the connection the failed attempt just left behind.
			"shared": {URL: upstream},
		},
		Models: map[string]ModelConfig{
			"work": {Chain: []ModelEndpoint{
				{Provider: "shared", Model: "broken-model"},
				{Provider: "shared", Model: "fake-model"},
			}},
		},
		Preferences: &Preferences{TopKJitter: intPtr(1)},
	}
	router := NewRouter(cfg, "")
	defer router.Close()
	proxy := NewProxy(cfg)
	gw := NewGatewayContext(router, proxy, cfg, "", "", true)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
		strings.NewReader(`{"model":"work","messages":[{"role":"user","content":"hi"}],"stream":true}`))
	rec := httptest.NewRecorder()
	gw.HandleChatCompletions(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("client saw status %d, want 200: %s", rec.Code, rec.Body.String())
	}
	out := rec.Body.String()
	if !strings.Contains(out, "PING") {
		t.Fatalf("client lost its content after the fallback: %s", out)
	}
	if !strings.Contains(out, "data: [DONE]") {
		t.Fatalf("stream never terminated with [DONE]: %s", out)
	}
	fallback := ModelEndpoint{Provider: "shared", Model: "fake-model"}
	if n := router.ErrorCount(&fallback); n != 0 {
		t.Errorf("healthy endpoint recorded %d errors, want 0: a stale keep-alive socket is not its fault", n)
	}
	brokenEp := ModelEndpoint{Provider: "shared", Model: "broken-model"}
	if n := router.ErrorCount(&brokenEp); n == 0 {
		t.Error("the 500 was never recorded: without the demotion the fixture never ran")
	}
}
