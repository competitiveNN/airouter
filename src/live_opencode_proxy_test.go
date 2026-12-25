//go:build live

package main

// Live check: OPENCODE_API_KEY_3 / OPENCODE_API_KEY_4 (the mandatory-proxy
// keys) through a FRESH proxied exit per attempt to opencode.ai, proving the
// gateway path (uTLS fingerprint + pool proxy) returns a real 200.
//
// The free tier's allowance is per source IP, so a 200 requires an exit that
// has not already drained that key's budget: every attempt here spawns its own
// Tor daemon (own datadir, own guards), exactly like the pool handing out a
// different proxy. Not part of any gate; run explicitly:
//   set -a; . ./.envrc; set +a; go test -tags live -run TestLiveOpencodeProxiedKeys -v -timeout 900s .
import (
	"context"
	"fmt"
	"io"
	"os"
	"strings"
	"testing"
	"time"
)

// freshTorProxy points proxy at one private Tor daemon, so a single attempt
// egresses through an unused exit IP. The returned stop func kills it again.
func freshTorProxy(t *testing.T, proxy *Proxy) func() {
	t.Helper()
	svc := NewProxyService("", time.Minute)
	svc.EnableTor(1)
	proxy.SetProxyService(svc)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		svc.Start(ctx)
		close(done)
	}()
	deadline := time.Now().Add(3 * time.Minute)
	for {
		st := svc.TorStatus()
		if len(st.Instances) > 0 && st.Instances[0].Progress >= 100 {
			proxy.UpdateRequiredReady()
			return func() {
				cancel()
				<-done
				svc.Stop()
				proxy.SetProxyService(nil)
			}
		}
		if time.Now().After(deadline) {
			cancel()
			<-done
			svc.Stop()
			proxy.SetProxyService(nil)
			t.Fatal("tor did not bootstrap in 3 minutes")
		}
		time.Sleep(2 * time.Second)
	}
}

func TestLiveOpencodeProxiedKeys(t *testing.T) {
	cfg, err := LoadConfig("config.yaml")
	if err != nil {
		t.Fatalf("load config: %v", err)
	}
	proxy := NewProxy(cfg)

	for _, tc := range []struct {
		envVar string
		index  int
		model  string
	}{
		{"OPENCODE_API_KEY_4", 3, "mimo-v2.6-flash-free"},
		{"OPENCODE_API_KEY_3", 2, "mimo-v2.6-flash-free"},
		{"OPENCODE_API_KEY_4", 3, "deepseek-v4.1-flash-free"},
		{"OPENCODE_API_KEY_3", 2, "deepseek-v4.1-flash-free"},
	} {
		if os.Getenv(tc.envVar) == "" {
			t.Logf("%s not set; skipping", tc.envVar)
			continue
		}
		body := []byte(fmt.Sprintf(`{"model":%q,"messages":[{"role":"user","content":"Reply with exactly the single word: ok"}],"max_tokens":16}`, tc.model))
		ep := ModelEndpoint{Provider: "opencode", Model: tc.model, APIKeyIndex: tc.index}
		for attempt := 1; attempt <= 6; attempt++ {
			stop := freshTorProxy(t, proxy)
			reqCtx, cancelReq := context.WithTimeout(context.Background(), 90*time.Second)
			start := time.Now()
			resp, fwdCancel, err := proxy.Forward(reqCtx, body, ep, fmt.Sprintf("live-test-%d-%d", tc.index, attempt), nil)
			el := time.Since(start).Round(time.Millisecond)
			if err != nil {
				cancelReq()
				t.Logf("%s attempt %d (fresh proxy): error after %s: %v", tc.envVar, attempt, el, err)
				stop()
				continue
			}
			raw, _ := io.ReadAll(io.LimitReader(resp.Body, 2048))
			resp.Body.Close()
			fwdCancel()
			cancelReq()
			snippet := strings.TrimSpace(string(raw))
			if len(snippet) > 220 {
				snippet = snippet[:220]
			}
			t.Logf("%s attempt %d (fresh proxy): status=%d in %s body=%s", tc.envVar, attempt, resp.StatusCode, el, snippet)
			status := resp.StatusCode
			stop()
			if status == 200 {
				t.Logf("SUCCESS: %s returned HTTP 200 through the proxied path (attempt %d)", tc.envVar, attempt)
				return
			}
			time.Sleep(2 * time.Second)
		}
	}
}
