package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
)

func wsFaultGateway(t *testing.T, cfg *Config) (*GatewayContext, *httptest.Server) {
	t.Helper()
	gw := faultGateway(t, cfg)
	srv := httptest.NewServer(http.HandlerFunc(gw.HandleResponsesWebSocket))
	t.Cleanup(srv.Close)
	return gw, srv
}

func wsDial(t *testing.T, srv *httptest.Server) *websocket.Conn {
	t.Helper()
	conn, _, err := websocket.DefaultDialer.Dial("ws"+strings.TrimPrefix(srv.URL, "http"), nil)
	if err != nil {
		t.Fatalf("dial: %v", err)
	}
	t.Cleanup(func() { conn.Close() })
	return conn
}

func TestImprovementWebSocketFaultInjectionNo500(t *testing.T) {
	t.Run("midstream-reset-failover", func(t *testing.T) {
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
			_, _ = w.Write([]byte("data: {\"id\":\"2\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"done\"},\"finish_reason\":null}]}\n\n"))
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
		gw, srv := wsFaultGateway(t, cfg)
		conn := wsDial(t, srv)

		msg, _ := json.Marshal(map[string]any{
			"id":   "turn-1",
			"type": "response.create",
			"response": map[string]any{
				"model": "smart",
				"input": "hi",
			},
		})
		if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
			t.Fatalf("write: %v", err)
		}

		conn.SetReadDeadline(time.Now().Add(10 * time.Second))
		var sawDone bool
		var sawError bool
		for i := 0; i < 20; i++ {
			_, data, err := conn.ReadMessage()
			if err != nil {
				break
			}
			var frame map[string]any
			if err := json.Unmarshal(data, &frame); err != nil {
				continue
			}
			if ev, _ := frame["event"].(string); ev == "error" {
				sawError = true
			}
			if done, _ := frame["done"].(bool); done {
				sawDone = true
				break
			}
		}
		if sawError {
			t.Fatalf("websocket turn reported an error")
		}
		if !sawDone {
			t.Fatalf("websocket turn never completed")
		}
		// The mid-stream reset is an endpoint fault: the failed turn must
		// demote the endpoint that dropped it, so the ranking aims the next
		// turn at the healthy one instead of retrying the dead first.
		if n := gw.router.ErrorCount(&ModelEndpoint{Provider: "first", Model: "m-first"}); n == 0 {
			t.Fatal("resolved mid-stream upstream failure recorded no endpoint error")
		}
	})

	t.Run("all-dead", func(t *testing.T) {
		cfg := &Config{
			Providers: map[string]ProviderConfig{
				"dead": {URL: releasedPortUrl(t)},
			},
			Models: map[string]ModelConfig{
				"smart": {Chain: []ModelEndpoint{
					{Provider: "dead", Model: "m-dead"},
				}},
			},
		}
		_, srv := wsFaultGateway(t, cfg)
		conn := wsDial(t, srv)

		msg, _ := json.Marshal(map[string]any{
			"id":   "turn-2",
			"type": "response.create",
			"response": map[string]any{
				"model": "smart",
				"input": "hi",
			},
		})
		if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
			t.Fatalf("write: %v", err)
		}

		conn.SetReadDeadline(time.Now().Add(10 * time.Second))
		var sawError bool
		var sawDone bool
		var sawDegraded bool
		for i := 0; i < 20; i++ {
			_, data, err := conn.ReadMessage()
			if err != nil {
				break
			}
			var frame map[string]any
			if err := json.Unmarshal(data, &frame); err != nil {
				continue
			}
			if ev, _ := frame["event"].(string); ev == "error" {
				sawError = true
			}
			if ev, _ := frame["event"].(string); ev == "response.completed" {
				sawDone = true
			}
			if ev, _ := frame["event"].(string); ev == "response.output_text.delta" {
				if dMap, ok := frame["data"].(map[string]any); ok {
					deltaStr, _ := dMap["delta"].(string)
					if deltaStr == "" {
						sawDegraded = true
					}
					// Ensure synthetic message is not present
					if strings.Contains(deltaStr, "unavailable") || strings.Contains(deltaStr, "busy") {
						t.Fatalf("synthetic degraded message present in websocket delta: %s", deltaStr)
					}
				}
			}
			if done, _ := frame["done"].(bool); done && sawDone {
				break
			}
		}
		if sawError {
			t.Fatalf("websocket turn reported an error instead of degraded content")
		}
		if !sawDone || !sawDegraded {
			t.Fatalf("all-dead websocket turn did not report degraded completed event (sawDone=%v, sawDegraded=%v)", sawDone, sawDegraded)
		}
	})
}

// TestImprovementWebSocketProxyFaultNeverDemotesTheEndpoint is the WebSocket
// counterpart of the chat path's proxy-fault test (see
// TestHandleStream_MandatoryProxyRefusalFallsOverInsteadOfPanicking): a pool
// proxy that REFUSES the tunnel is a proxy failure, not an endpoint failure, so
// the endpoint behind it keeps its full rank.
//
// The WS turn loop charged every non-saturated transport error to the endpoint
// with RecordErrorFromError and no *ProxyError guard, unlike the three sibling
// fallback loops (chat non-stream, chat stream, Responses non-stream). The
// demotion was invisible to clients -- the turn still failed over -- and
// visible to the ranking, which then aimed every subsequent turn at a healthy
// model demoted for a dead proxy.
func TestImprovementWebSocketProxyFaultNeverDemotesTheEndpoint(t *testing.T) {
	dead := deadProxyInfo(t)
	svc := NewProxyService("", time.Minute)
	svc.pool.set([]*ProxyInfo{dead})

	// The endpoint behind the dead proxy must never see a request: the
	// CONNECT is refused before anything is written to it.
	proxied := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		t.Error("the proxied endpoint was reached through a refused tunnel")
	}))
	t.Cleanup(proxied.Close)

	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprintf(w, "data: {\"id\":\"2\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"content\":\"ok\"},\"finish_reason\":null}]}\n\n")
		fmt.Fprint(w, "data: [DONE]\n\n")
	}))
	t.Cleanup(healthy.Close)

	cfg := &Config{
		// k=1 is strictly best-first, so the walk meets the proxied endpoint
		// first and the fixture's refused CONNECT is what it meets.
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"proxied": {URL: proxied.URL, APIKeyEnv: "TEST_KEY", Proxies: ProxyConfig{Retries: 1}},
			"direct":  {URL: healthy.URL, APIKeyEnv: "TEST_KEY"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "proxied", Model: "m1"},
				{Provider: "direct", Model: "m2"},
			}},
		},
	}
	t.Setenv("TEST_KEY", "sk-test")

	proxy := NewProxy(cfg)
	proxy.SetProxyService(svc)
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	gw := NewGatewayContext(router, proxy, cfg, "", "", true)

	srv := httptest.NewServer(http.HandlerFunc(gw.HandleResponsesWebSocket))
	t.Cleanup(srv.Close)
	conn := wsDial(t, srv)

	msg, _ := json.Marshal(map[string]any{
		"id":   "turn-proxy",
		"type": "response.create",
		"response": map[string]any{
			"model": "smart",
			"input": "hi",
		},
	})
	if err := conn.WriteMessage(websocket.TextMessage, msg); err != nil {
		t.Fatalf("write: %v", err)
	}

	conn.SetReadDeadline(time.Now().Add(30 * time.Second))
	var sawError, sawDone bool
	for i := 0; i < 20; i++ {
		_, data, err := conn.ReadMessage()
		if err != nil {
			break
		}
		var frame map[string]any
		if err := json.Unmarshal(data, &frame); err != nil {
			continue
		}
		if ev, _ := frame["event"].(string); ev == "error" {
			sawError = true
		}
		if ev, _ := frame["event"].(string); ev == "response.completed" {
			sawDone = true
		}
		if done, _ := frame["done"].(bool); done && sawDone {
			break
		}
	}
	if sawError {
		t.Fatal("websocket turn reported an error instead of failing over")
	}
	if !sawDone {
		t.Fatal("websocket turn never completed after the proxy refusal")
	}

	// The proxy took the penalty; the endpoint behind it never failed.
	if n := gw.router.ErrorCount(&ModelEndpoint{Provider: "proxied", Model: "m1"}); n != 0 {
		t.Errorf("endpoint error count = %d after a proxy fault, want 0: a dead "+
			"proxy demoted a healthy endpoint out of the ranking", n)
	}
	if !svc.isDown(dead.URL) {
		t.Error("the proxy that refused the tunnel was not marked down")
	}
}
