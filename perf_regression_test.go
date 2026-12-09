package main

import (
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"
)

// TestRecordTPSBoundsSamples pins the throughput-sample bookkeeping.
//
// Every answered request appends a measurement, and the list was rebuilt from
// scratch on each append: a busy endpoint allocated a copy of its whole
// history per request (megabytes per request after a day's traffic) and the
// list itself was never bounded, so it grew without limit. The average is a
// rolling estimate of the CURRENT throughput, so the most recent
// maxTPSamples measurements are enough.
func TestRecordTPSBoundsSamples(t *testing.T) {
	router := NewRouter(&Config{}, "")
	ep := ModelEndpoint{Provider: "openai", Model: "gpt-4"}

	for i := 0; i < maxTPSamples*5; i++ {
		router.RecordTPS(ep, float64(i))
	}
	router.mu.RLock()
	samples := router.tpsSamples[ep.Key()]
	average := router.tps[ep.Key()]
	router.mu.RUnlock()

	if len(samples) > maxTPSamples {
		t.Fatalf("kept %d throughput samples, want at most %d", len(samples), maxTPSamples)
	}
	if len(samples) != maxTPSamples {
		t.Fatalf("kept %d throughput samples, want %d", len(samples), maxTPSamples)
	}
	// The retained window is the most recent one, so its average is the
	// average of the last maxTPSamples measurements.
	want := 0.0
	for i := maxTPSamples*5 - maxTPSamples; i < maxTPSamples*5; i++ {
		want += float64(i)
	}
	want /= float64(maxTPSamples)
	if average != want {
		t.Errorf("average = %v, want %v (the retained window)", average, want)
	}
}

// TestCleanupStaleEntriesDropsTPSSamples: the sample lists are keyed like the
// averages, so an endpoint that left the config must not keep its
// measurements (and their memory) forever.
func TestCleanupStaleEntriesDropsTPSSamples(t *testing.T) {
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"openai": {URL: "https://api.openai.com/v1", APIKeyEnv: "OPENAI_API_KEY"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "openai", Model: "gpt-4"}}},
		},
	}
	router := NewRouter(cfg, "")
	ep := ModelEndpoint{Provider: "openai", Model: "gpt-4"}
	router.RecordTPS(ep, 12.5)
	if len(router.tpsSamples[ep.Key()]) == 0 {
		t.Fatal("the throughput sample was not recorded")
	}

	router.config.Store(&Config{
		Providers: map[string]ProviderConfig{
			"openai": {URL: "https://api.openai.com/v1", APIKeyEnv: "OPENAI_API_KEY"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "openai", Model: "gpt-3.5-turbo"}}},
		},
	})
	router.cleanupStaleEntries()
	if got := len(router.tpsSamples[ep.Key()]); got != 0 {
		t.Errorf("stale endpoint kept %d throughput samples, want 0", got)
	}
}

// TestEvictOverCapTrimsSessionsInBatches: the session map is capped, and the
// LRU trim runs in batches so a new conversation does not pay an O(n log n)
// sort over every live session (under the router's write lock) every time the
// cap is reached.
func TestEvictOverCapTrimsSessionsInBatches(t *testing.T) {
	router := NewRouter(&Config{}, "")
	for i := 0; i < maxSessionEntries+10; i++ {
		router.mu.Lock()
		router.sessions[fmt.Sprintf("s-%d", i)] = sessionEntry{lastUsed: time.Now()}
		router.mu.Unlock()
	}
	router.mu.Lock()
	router.evictOverCapLocked()
	remaining := len(router.sessions)
	router.mu.Unlock()
	if remaining > maxSessionEntries {
		t.Fatalf("session map holds %d entries after the trim, want at most %d", remaining, maxSessionEntries)
	}
	if remaining >= maxSessionEntries {
		t.Fatalf("session map holds %d entries after the trim: the trim did not free the headroom it is supposed to", remaining)
	}
}

// TestAppendEndpointKeyMatchesKey: the ranking builds the endpoint key into a
// reusable buffer instead of allocating a string per endpoint.
func TestAppendEndpointKeyMatchesKey(t *testing.T) {
	cases := []ModelEndpoint{
		{Provider: "openai", Model: "gpt-4"},
		{Provider: "nvidia", Model: "moonshotai/kimi", APIKeyIndex: 2},
		{Provider: "gemini", Model: "gemini-2.5-pro", APIKeyIndex: 1},
	}
	for _, ep := range cases {
		got := string(appendEndpointKey(nil, &ep))
		if got != ep.Key() {
			t.Errorf("appendEndpointKey = %q, want %q", got, ep.Key())
		}
	}
}

// TestScanKeyNeedlesFindsTheSuspiciousKeys: the streaming path scans for the
// keys that change what it does with an event, in ONE pass. hasTokens is a
// pre-filter only (key presence); whether the value carries output is
// sseEventCarriesModelOutput's job.
func TestScanKeyNeedlesFindsTheSuspiciousKeys(t *testing.T) {
	cases := []struct {
		raw                        string
		err, usage, toolCalls, tok bool
	}{
		{raw: `data: {"id":"x","choices":[]}`},
		{raw: `data: {"error":{"message":"boom"}}`, err: true},
		{raw: `data: {"usage":{"completion_tokens":7}}`, usage: true},
		{raw: `data: {"choices":[{"delta":{"tool_calls":[]}}]}`, toolCalls: true},
		{raw: `data: {"id":"\"error\" is quoted text"}`, err: true},
		{raw: `data: {"id":"error"}`},
		{raw: `data: {"id":"usage"}`},
		{raw: `data: {"id":"tool_calls"}`},
		// The token fields: the ones that tell the watchdog the model is
		// producing even when the client cannot see the event yet. Key
		// PRESENCE is all this scan reports: what the value holds (an empty
		// string, a null) is sseEventCarriesModelOutput's decision, so an
		// empty value is still a hit here.
		{raw: `data: {"choices":[{"delta":{"content":"hi"}}]}`, tok: true},
		{raw: `data: {"choices":[{"delta":{"content":""}}]}`, tok: true},
		{raw: `data: {"choices":[{"delta":{"reasoning":"hmm"}}]}`, tok: true},
		{raw: `data: {"choices":[{"delta":{"reasoning_content":"hmm"}}]}`, tok: true},
		{raw: `data: {"choices":[{"delta":{"reasoning_text":"hmm"}}]}`, tok: true},
		{raw: `data: {"choices":[{"delta":{"reasoning":null}}]}`, tok: true},
		{raw: `data: {"choices":[{"delta":{"role":"assistant"}}]}`},
		{raw: `data: {"id":"reasoning is not a field here"}`},
	}
	for _, tc := range cases {
		gotErr, gotUsage, gotToolCalls, gotTokens := scanKeyNeedles([]byte(tc.raw))
		if gotErr != tc.err || gotUsage != tc.usage || gotToolCalls != tc.toolCalls || gotTokens != tc.tok {
			t.Errorf("scanKeyNeedles(%q) = (%v,%v,%v,%v), want (%v,%v,%v,%v)",
				tc.raw, gotErr, gotUsage, gotToolCalls, gotTokens, tc.err, tc.usage, tc.toolCalls, tc.tok)
		}
	}
}

// TestSSEEventCarriesModelOutput: the needle scan's hit is confirmed here
// against the parsed delta. A role-only preamble ("content":"", a null
// reasoning field) is chatty traffic with no model output in it, and it must
// NOT be reported as output: those bytes are what a stalled upstream sends
// while the client gets nothing.
func TestSSEEventCarriesModelOutput(t *testing.T) {
	cases := []struct {
		raw string
		out bool
	}{
		{raw: `data: {"choices":[{"delta":{"content":"hi"}}]}`, out: true},
		{raw: `data: {"choices":[{"delta":{"content":""}}]}`},
		{raw: `data: {"choices":[{"delta":{"reasoning":null}}]}`},
		{raw: `data: {"choices":[{"delta":{"reasoning":"hmm"}}]}`, out: true},
		{raw: `data: {"choices":[{"delta":{"reasoning_content":"hmm"}}]}`, out: true},
		{raw: `data: {"choices":[{"delta":{"role":"assistant"}}]}`},
		{raw: `data: {"choices":[{"delta":{"role":"assistant","content":""}}]}`},
		{raw: `data: {"choices":[{"delta":{"tool_calls":[]}}]}`},
		{raw: `data: {"choices":[{"delta":{},"finish_reason":"stop"}]}`},
		{raw: `data: {"choices":[]}`},
		{raw: `data: not json`},
		{raw: `data: {"usage":{"completion_tokens":7}}`},
	}
	for _, tc := range cases {
		if got := sseEventCarriesModelOutput([]byte(tc.raw)); got != tc.out {
			t.Errorf("sseEventCarriesModelOutput(%q) = %v, want %v", tc.raw, got, tc.out)
		}
	}
}

// TestStreamSSEAllocationCeiling: the replay accumulator and the event writer
// are on the hottest path of a streaming request. The accumulator used to
// split the event buffer into a fresh slice per event and the writer allocated
// a byte slice per newline, so a stream allocated hundreds of times.
func TestStreamSSEAllocationCeiling(t *testing.T) {
	input := buildChunkStream(200)
	p := &Proxy{}
	fl := benchFlusher{}

	for i := 0; i < 3; i++ {
		if _, _, _, err := p.streamSSE(fl, fl, strings.NewReader(input), "m", nil); err != nil {
			t.Fatalf("streamSSE: %v", err)
		}
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	const runs = 5
	for i := 0; i < runs; i++ {
		if _, _, _, err := p.streamSSE(fl, fl, strings.NewReader(input), "m", nil); err != nil {
			t.Fatalf("streamSSE: %v", err)
		}
	}
	runtime.ReadMemStats(&after)
	perRun := (after.TotalAlloc - before.TotalAlloc) / runs
	// 200 events, each ~150 bytes: the stream itself is ~30 KB. The ceiling is
	// generous on purpose -- it only has to catch a return to per-event
	// allocation.
	if limit := uint64(len(input)) * 8; perRun > limit {
		t.Errorf("streamSSE allocated %d bytes for a %d-byte stream (limit %d): the per-event allocations are back", perRun, len(input), limit)
	}
}

// TestSelectEndpointAllocationCeiling: the selection runs under the router's
// global lock on every attempt of every request. It used to allocate the
// expanded chain, the ranking buffers and a key string per endpoint on every
// call.
func TestSelectEndpointAllocationCeiling(t *testing.T) {
	chain := make([]ModelEndpoint, 0, 48)
	for i := 0; i < 48; i++ {
		chain = append(chain, ModelEndpoint{Provider: fmt.Sprintf("p%d", i), Model: fmt.Sprintf("m%d", i)})
	}
	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers:   map[string]ProviderConfig{},
		Models:      map[string]ModelConfig{"smart": {Chain: chain}},
	}
	for i := range chain {
		cfg.Providers[chain[i].Provider] = ProviderConfig{URL: "https://example.invalid"}
	}
	router := NewRouter(cfg, "")

	for i := 0; i < 3; i++ {
		router.SelectEndpoint("smart", fmt.Sprintf("warm-%d", i), false, nil)
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	const runs = 20
	for i := 0; i < runs; i++ {
		router.SelectEndpoint("smart", fmt.Sprintf("s-%d", i), false, nil)
	}
	runtime.ReadMemStats(&after)
	perRun := (after.TotalAlloc - before.TotalAlloc) / runs
	if limit := uint64(32 << 10); perRun > limit {
		t.Errorf("SelectEndpoint allocated %d bytes per call over a 48-endpoint chain (limit %d): the selection is allocating per endpoint again", perRun, limit)
	}
}

// TestGatewayMemoryLimitCoversWorstCase pins the soft heap ceiling: it must
// sit above the worst-case live heap (every in-flight attempt holding its
// largest request body), because a ceiling below the live heap makes the GC
// cycle continuously and spike CPU across all cores. The old fixed 20MB cap
// was below the 32MiB `large`-profile body cap, so a single large request
// already thrashed it.
func TestGatewayMemoryLimitCoversWorstCase(t *testing.T) {
	cfg := &Config{Preferences: &Preferences{TopKJitter: intPtr(1)}}
	limit := gatewayMemoryLimit(cfg)
	if want := int64(memLimitBase + defaultMaxUpstreamConcurrency*memLimitPerSlot); limit != min64(want, memLimitMax) {
		t.Fatalf("default limit = %d, want %d", limit, min64(want, memLimitMax))
	}
	// One large-profile body plus streaming slack must fit under the floor.
	if memLimitMin < maxLargeRequestBytes+16<<20 {
		t.Fatalf("memLimitMin %d is below one large request's live footprint", memLimitMin)
	}
	// A small configured concurrency scales the ceiling down, but never below the floor.
	small := 4
	cfg.Preferences.MaxUpstreamConcurrency = &small
	want := int64(memLimitBase) + int64(4)*memLimitPerSlot
	if got := gatewayMemoryLimit(cfg); got != want {
		t.Fatalf("limit with concurrency 4 = %d, want %d", got, want)
	}
	zero := 0
	cfg.Preferences.MaxUpstreamConcurrency = &zero // disabled: falls back to the default 128
	wantDefault := int64(memLimitBase) + int64(defaultMaxUpstreamConcurrency)*memLimitPerSlot
	if got := gatewayMemoryLimit(cfg); got != min64(wantDefault, memLimitMax) {
		t.Fatalf("limit with concurrency 0 = %d, want %d", got, min64(wantDefault, memLimitMax))
	}
	// The env override wins when parseable.
	t.Setenv(memLimitEnv, "512MiB")
	if got := gatewayMemoryLimit(cfg); got != 512<<20 {
		t.Fatalf("limit with %s=512MiB = %d, want %d", memLimitEnv, got, 512<<20)
	}
}

func min64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

func TestParseByteSize(t *testing.T) {
	cases := map[string]int64{
		"1024":    1024,
		"1KiB":    1 << 10,
		"1kb":     1 << 10,
		"32MiB":   32 << 20,
		"1.5GiB":  1610612736,
		"2GIB":    2 << 30,
		" 64 mb ": 64 << 20,
	}
	for in, want := range cases {
		got, err := parseByteSize(in)
		if err != nil || got != want {
			t.Errorf("parseByteSize(%q) = %d, %v; want %d", in, got, err, want)
		}
	}
	for _, bad := range []string{"", "abc", "-5", "1XiB"} {
		if _, err := parseByteSize(bad); err == nil {
			t.Errorf("parseByteSize(%q) accepted a bad value", bad)
		}
	}
}
