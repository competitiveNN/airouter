package main

// live_log_regressions_test.go — regression tests for the defects the live
// daemon's journal exposed on 2026-12-07.
//
// Each test names the symptom that was measured and the invariant it pins:
//
//   - the failover reason was "unknown" for 82% of all fallovers, and the
//     "quota" and "protocol" reasons could never be emitted at all;
//   - a mandatory-proxy provider whose request body is over the proxy limit
//     burned two chain attempts per pass on a failure that could not succeed,
//     and printed the same log line twice;
//   - a walk that ran out of budget answered an empty HTTP 200, which is the
//     invisible failure the cycling policy exists to prevent;
//   - the streaming degraded answers never touched
//     airouter_degraded_fallbacks_total, so the metric read 0 while clients
//     were being served empty completions.

import (
	"errors"
	"fmt"
	"log"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// TestFailoverReasonResolvesStatusFromProviderError proves that the status
// the upstream actually returned survives the trip through the error.
//
// The streaming surfaces have no response to read the status from: they hand
// the classifier a zero status and the error text. The ProviderError wrapper
// carries the upstream's own status, so the classifier has to take it from
// there. Before this fix every HTTP refusal was "unknown".
func TestFailoverReasonResolvesStatusFromProviderError(t *testing.T) {
	cases := []struct {
		name string
		err  error
		want FailoverReason
	}{
		{"429 rate limit", &ProviderError{StatusCode: 429, Body: []byte(`{"error":{"message":"rate limited"}}`)}, FailoverHTTP429},
		{"401 dead key", &ProviderError{StatusCode: 401, Body: []byte(`{"error":{"message":"Invalid API key"}}`)}, FailoverHTTP4xx},
		{"403 forbidden", &ProviderError{StatusCode: 403, Body: []byte(`{"error":"forbidden"}`)}, FailoverHTTP4xx},
		{"500 upstream error", &ProviderError{StatusCode: 500, Body: []byte(`{"error":"boom"}`)}, FailoverHTTP5xx},
		{"400 malformed request", &ProviderError{StatusCode: 400, Body: []byte(`{"error":{"message":"bad request"}}`)}, FailoverHTTP4xx},
		{"transport failure", &ProviderError{Err: fmt.Errorf("dial tcp: connection refused")}, FailoverTransport},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// The streaming call shape: no status of its own.
			if got := failoverReasonOf(tc.err, 0, tc.err.Error()); got != tc.want {
				t.Fatalf("failoverReasonOf = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestFailoverReasonQuotaAndProtocolAreReachable proves the two body-shape
// reasons can actually be emitted.
//
// They used to sit behind a `statusCode == 200` gate while the predicates
// they call only answer for 400/404/422/501, so both were unreachable dead
// constants: airouter_failovers_total_by_reason{reason="quota"} could never
// appear. The distinction an operator acts on is "durable account state" vs
// "momentary rate limit", and it needs both labels to work.
func TestFailoverReasonQuotaAndProtocolAreReachable(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		want   FailoverReason
	}{
		{
			"400 credit exhaustion",
			400,
			`{"error":{"code":"BAD_REQUEST","message":"You have insufficient credits to make this request. Please purchase more credits to continue using the service."}}`,
			FailoverQuota,
		},
		{
			"429 daily free tier cap",
			429,
			`{"error":{"code":429,"message":"You exceeded your current quota. Quota exceeded for metric: generativelanguage.googleapis.com/generate_content_free_tier_requests"}}`,
			FailoverQuota,
		},
		{
			"429 opencode free usage limit",
			429,
			`{"type":"error","error":{"type":"FreeUsageLimitError","message":"Free usage limit reached."}}`,
			FailoverQuota,
		},
		{
			"429 plain rate limit stays a rate limit",
			429,
			`{"error":{"message":"rate limited"}}`,
			FailoverHTTP429,
		},
		{
			"400 protocol refusal",
			400,
			`{"type":"error","error":{"type":"ModelProtocolUnsupported","message":"model does not support this protocol"}}`,
			FailoverProtocol,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := failoverReasonOf(nil, tc.status, tc.body); got != tc.want {
				t.Fatalf("failoverReasonOf = %q, want %q", got, tc.want)
			}
		})
	}
}

// TestFallbackLogLineReportsTheUpstreamStatus proves the [fallback] log line
// names the status the upstream returned.
//
// The line used to print "status=0" for every streamed refusal, because the
// streaming surfaces have no response to read it from. An operator reading
// that line could not tell a 429 quota exhaustion from a 401 dead key from a
// 400 malformed request.
func TestFallbackLogLineReportsTheUpstreamStatus(t *testing.T) {
	var logBuf strings.Builder
	origOut := log.Writer()
	log.SetOutput(&logBuf)
	t.Cleanup(func() { log.SetOutput(origOut) })

	cfg := &Config{
		Providers: map[string]ProviderConfig{"p": {URL: "https://example.com/v1", APIKeyEnv: "K"}},
		Models:    map[string]ModelConfig{"smart": {Chain: []ModelEndpoint{{Provider: "p", Model: "m"}}}},
	}
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	g := NewGatewayContext(router, NewProxy(cfg), cfg, "", "", true)

	ep := &ModelEndpoint{Provider: "p", Model: "m"}
	g.recordFallback(ep, &ProviderError{StatusCode: 429, Body: []byte(`{"error":{"message":"quota"}}`)}, 0, "", false)

	line := logBuf.String()
	if !strings.Contains(line, "status=429") {
		t.Fatalf("fallback log line = %q, want the upstream status 429", line)
	}
	if !strings.Contains(line, "reason=http_429") {
		t.Fatalf("fallback log line = %q, want reason=http_429", line)
	}
}

// TestMandatoryProxyRefusalNamesTheRealCause proves the mandatory-proxy
// refusal says WHY no proxy carried the attempt.
//
// The two causes need opposite operator actions: an empty pool means fix the
// pool, while a body over the proxy limit means this API key can never serve
// a request this large, however healthy the pool is.
func TestMandatoryProxyRefusalNamesTheRealCause(t *testing.T) {
	cfg := &Config{
		Providers: map[string]ProviderConfig{"p": {URL: "https://example.com/v1", APIKeyEnv: "K"}},
	}
	p := NewProxy(cfg)
	ep := &ModelEndpoint{Provider: "p", Model: "m"}

	small := p.mandatoryProxyRefusal(ep, 1024)
	if small.NoProxyPossible {
		t.Error("a small body can be proxied: the refusal must not claim the proxy was impossible")
	}
	if !strings.Contains(small.Error(), "proxy pool has no usable proxy") {
		t.Errorf("small-body refusal = %q, want the empty-pool cause", small.Error())
	}

	big := p.mandatoryProxyRefusal(ep, maxProxiedBodyBytes+1)
	if !big.NoProxyPossible {
		t.Error("a body over the proxy limit can never be proxied: NoProxyPossible must be set")
	}
	if !strings.Contains(big.Error(), "proxy limit") {
		t.Errorf("big-body refusal = %q, want the body-limit cause", big.Error())
	}
	// The wording the existing contract pins must survive.
	if !strings.Contains(big.Error(), "mandatory proxy routing enabled") {
		t.Errorf("big-body refusal = %q, want the mandatory-proxy wording", big.Error())
	}
}

// TestStreamSkipsTheFutileDirectRetry proves a mandatory-proxy attempt whose
// body is over the proxy limit is made ONCE, not twice.
//
// The streaming loop retried the attempt DIRECT after the proxy failure, but
// the direct retry hit the same mandatory-proxy rule and failed identically.
// Measured 2026-12-07: every large request spent two of its nineteen chain
// attempts this way and printed the same "[proxy] body ... exceeds" line
// twice.
func TestStreamSkipsTheFutileDirectRetry(t *testing.T) {
	var logBuf strings.Builder
	origOut := log.Writer()
	log.SetOutput(&logBuf)
	t.Cleanup(func() { log.SetOutput(origOut) })

	t.Setenv("MANDATORY_PROXY_TEST_KEY", "k")

	healthy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "text/event-stream")
		w.WriteHeader(http.StatusOK)
		flusher, _ := w.(http.Flusher)
		fmt.Fprint(w, "data: {\"id\":\"1\",\"object\":\"chat.completion.chunk\",\"created\":1,\"model\":\"m\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"ok\"}}]}\n\n")
		fmt.Fprint(w, "data: [DONE]\n\n")
		if flusher != nil {
			flusher.Flush()
		}
	}))
	defer healthy.Close()

	jitter := 1
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"mand": {
				URL:       "http://127.0.0.1:1/v1",
				APIKeyEnv: "MANDATORY_PROXY_TEST_KEY",
				Proxies:   ProxyConfig{MandatoryIndex: 1, Retries: 2},
			},
			"ok": {URL: healthy.URL, APIKeyEnv: "MANDATORY_PROXY_TEST_KEY"},
		},
		Preferences: &Preferences{TopKJitter: &jitter},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "mand", Model: "m", Intelligence: floatPtr(50), ContextLength: 1048576},
				{Provider: "ok", Model: "m", Intelligence: floatPtr(10), ContextLength: 1048576},
			}},
		},
	}
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	g := NewGatewayContext(router, NewProxy(cfg), cfg, "", "", true)

	// A body over the proxy limit: the attempt cannot use the pool at all.
	big := strings.Repeat("x", maxProxiedBodyBytes+1024)
	body := fmt.Sprintf(`{"model":"smart","stream":true,"messages":[{"role":"user","content":%q}],"max_tokens":10}`, big)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	g.HandleChatCompletions(rec, req)

	out := logBuf.String()
	bodyLines := strings.Count(out, "[proxy] body ")
	fallbackLines := strings.Count(out, "[fallback]")
	if bodyLines == 0 {
		t.Fatalf("expected the body-limit line to be logged, got: %s", out)
	}
	if bodyLines != fallbackLines {
		t.Fatalf("body-limit lines = %d, fallback lines = %d: the attempt must be made once, not retried direct (log: %s)", bodyLines, fallbackLines, out)
	}
	if !strings.Contains(out, "mandatory proxy routing enabled") {
		t.Fatalf("expected the mandatory-proxy refusal in the log, got: %s", out)
	}
}

// TestBudgetExhaustionAnswersAVisibleFailure proves a walk that ran out of
// TIME answers 503 instead of an empty 200.
//
// The empty 200 is the failure the cycling policy exists to prevent: a client
// handed a successful-looking empty message retries the same body forever,
// and the session id is derived from the body, so every retry lands on the
// same exhausted walk. Measured 2026-12-07: 228 clients got an empty
// completion after 8 to 14 minutes of walking.
// TestFailoverReasonTruncationIsReachable proves a cut upstream body is
// classified as truncation rather than as the status class.
//
// The chat surface hands the read failure over as a BARE error with a 502 and
// the read message as the body -- no ProviderError wrapper. The truncation
// check used to sit inside the wrapper's branch and after the status switch,
// so a body the gateway stopped reading was filed under http_5xx and the
// operator could not tell "the upstream broke the limit" from "the upstream
// is down".
func TestFailoverReasonTruncationIsReachable(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
	}{
		{
			"bare read failure, the chat surface's shape",
			502,
			fmt.Sprintf("upstream response body exceeds %d bytes", maxUpstreamBodyBytes),
		},
		{"oversized body on a 200", 200, strings.Repeat("x", maxUpstreamBodyBytes+1)},
		{"oversized body on a 500", 500, strings.Repeat("x", maxUpstreamBodyBytes+1)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// A bare error, exactly as the walk passes it.
			if got := failoverReasonOf(errors.New("boom"), tc.status, tc.body); got != FailoverTruncation {
				t.Fatalf("failoverReasonOf = %q, want %q", got, FailoverTruncation)
			}
		})
	}
}

// TestFailoverReasonStatusClassSurvivesOrdering pins that hoisting the
// truncation check did not swallow the ordinary classifications: an
// exhausted ACCOUNT is still quota, a wire-shape refusal is still protocol,
// a plain rate limit is still http_429, and a 400 that is none of those is
// still http_4xx.
func TestFailoverReasonStatusClassSurvivesOrdering(t *testing.T) {
	cases := []struct {
		name   string
		status int
		body   string
		want   FailoverReason
	}{
		{"429 plain rate limit", 429, `{"error":{"message":"rate limited"}}`, FailoverHTTP429},
		{"429 daily free tier cap", 429, `{"error":{"message":"per day limit exceeded on Free Tier"}}`, FailoverQuota},
		{"400 insufficient credits", 400, `{"error":{"message":"insufficient credits"}}`, FailoverQuota},
		{"400 protocol refusal", 400, `{"error":{"type":"ModelProtocolUnsupported"}}`, FailoverProtocol},
		{"400 malformed request", 400, `{"error":{"message":"bad request"}}`, FailoverHTTP4xx},
		{"401 dead key", 401, `{"error":{"message":"Invalid API key"}}`, FailoverHTTP4xx},
		{"401 kilo auth shape", 401, `{"error":"invalid_token","success":false}`, FailoverAuthShape},
		{"500 upstream error", 500, `{"error":{"message":"boom"}}`, FailoverHTTP5xx},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := failoverReasonOf(nil, tc.status, tc.body); got != tc.want {
				t.Fatalf("failoverReasonOf = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestBudgetExhaustionAnswersAVisibleFailure(t *testing.T) {
	dead := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusTooManyRequests)
		_, _ = w.Write([]byte(`{"error":{"message":"rate limited"}}`))
	}))
	defer dead.Close()

	cfg := &Config{
		Providers: map[string]ProviderConfig{"dead": {URL: dead.URL, APIKeyEnv: "K"}},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "dead", Model: "m", Intelligence: floatPtr(10), ContextLength: 1048576}}},
		},
	}
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	g := NewGatewayContext(router, NewProxy(cfg), cfg, "", "", true)

	// A walk whose every attempt is refused must end visibly. The chain has
	// one member, so the walk reaches its ceiling quickly and answers.
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions",
			strings.NewReader(`{"model":"smart","messages":[{"role":"user","content":"hi"}],"max_tokens":10}`))
		rec := httptest.NewRecorder()
		g.HandleChatCompletions(rec, req)
		if rec.Code == 200 {
			t.Fatalf("a walk with no answering endpoint must not answer 200: %s", rec.Body.String())
		}
		if rec.Code == 503 {
			if got := rec.Header().Get("X-Airouter-Degraded"); got != "cycle-exhausted" {
				t.Fatalf("X-Airouter-Degraded = %q, want cycle-exhausted", got)
			}
			return
		}
		if time.Now().After(deadline) {
			break
		}
	}
	t.Fatal("the walk never answered a visible failure")
}

// TestDegradedMetricIsIncrementedOnTheStreamingPath proves the streaming
// degraded answers reach the counter.
//
// The metric is exposed, so it must be incremented at the real path: the
// streaming surfaces answered 228 clients with an empty completion in 24
// hours while airouter_degraded_fallbacks_total stayed at 0.
func TestDegradedMetricIsIncrementedOnTheStreamingPath(t *testing.T) {
	router := NewRouter(&Config{}, "")
	t.Cleanup(router.Close)
	g := NewGatewayContext(router, NewProxy(&Config{}), &Config{}, "", "", true)
	before := g.metrics.degradedFallbacksTotal.Load()

	rec := httptest.NewRecorder()
	writeDegradedSSE(g, rec, rec, "")

	if got := g.metrics.degradedFallbacksTotal.Load(); got != before+1 {
		t.Fatalf("airouter_degraded_fallbacks_total = %d, want %d: the streaming degraded path must reach the counter", got, before+1)
	}
}

// TestContextEligibleNamesTheSubsetThatFits proves the router can say which
// chain members a request's size leaves eligible.
//
// A 264,743-token request could only reach the four 1M-window members of
// `smart` while the eight NVIDIA members that were answering normally were
// excluded by their 128k/256k windows. Nothing in the fallback log said so,
// because the excluded endpoints were never tried.
func TestContextEligibleNamesTheSubsetThatFits(t *testing.T) {
	cfg := &Config{
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "big", Model: "m", ContextLength: 1048576},
				{Provider: "small", Model: "m", ContextLength: 131072},
			}},
		},
	}
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)

	eligible, total := router.ContextEligible("smart", 264743)
	if total != 2 {
		t.Fatalf("total = %d, want 2", total)
	}
	if len(eligible) != 1 || eligible[0] != "big/m" {
		t.Fatalf("eligible = %v, want [big/m]", eligible)
	}

	eligible, total = router.ContextEligible("smart", 1000)
	if total != 2 || len(eligible) != 2 {
		t.Fatalf("eligible = %v (total %d), want both members", eligible, total)
	}
}
