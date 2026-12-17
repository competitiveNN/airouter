package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"runtime/debug"
	"sort"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestSSEEventCarriesModelOutputMatchesJSON pins the byte-level rewrite of
// sseEventCarriesModelOutput against the original JSON-based implementation,
// so the watchdog-reset decision (which affects stall detection) cannot
// silently drift from the decoder's notion of "has a non-empty token".
func TestSSEEventCarriesModelOutputMatchesJSON(t *testing.T) {
	cases := []string{
		`data: {"id":"x","choices":[{"index":0,"delta":{"role":"assistant"}}]}` + "\n\n",
		`data: {"id":"x","choices":[{"index":0,"delta":{"content":""}}]}` + "\n\n",
		`data: {"id":"x","choices":[{"index":0,"delta":{"content":"hi"}}]}` + "\n\n",
		`data: {"id":"x","choices":[{"index":0,"delta":{"reasoning":"thinking"}}]}` + "\n\n",
		`data: {"id":"x","choices":[{"index":0,"delta":{"reasoning_content":"r"}}]}` + "\n\n",
		`data: {"id":"x","choices":[{"index":0,"delta":{"reasoning_text":"t"}}]}` + "\n\n",
		`data: {"id":"x","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"c","type":"function","function":{"name":"f","arguments":"{}"}}]}}]}` + "\n\n",
		`data: {"id":"x","choices":[{"index":0,"delta":{"tool_calls":[]}}]}` + "\n\n",
		`data: {"id":"x","choices":[],"usage":{"prompt_tokens":1,"completion_tokens":2}}` + "\n\n",
		`data: [DONE]` + "\n\n",
		`data: {"id":"x","choices":[{"index":0,"delta":{"content":"a\"b"}}]}` + "\n\n",
		`data: {"id":"x","choices":[{"index":0,"delta":{"content":null}}]}` + "\n\n",
		// whitespace variants
		"data: { \"choices\" : [ { \"delta\" : { \"content\" : \"x\" } } ] }\n\n",
		"data: {\"choices\":[{\"delta\":{\"content\":\"\"}}]}\n\n",
	}
	for _, c := range cases {
		got := sseEventCarriesModelOutput([]byte(c))
		// oracle: original JSON-based logic
		payload := sseDataPayload([]byte(c))
		var obj struct {
			Choices []struct {
				Delta struct {
					Content          string `json:"content"`
					Reasoning        string `json:"reasoning"`
					ReasoningContent string `json:"reasoning_content"`
					ReasoningText    string `json:"reasoning_text"`
					ToolCalls        []struct {
						Index int `json:"index"`
					} `json:"tool_calls"`
				} `json:"delta"`
			} `json:"choices"`
		}
		oracle := false
		if err := json.Unmarshal(payload, &obj); err == nil && len(obj.Choices) > 0 {
			d := obj.Choices[0].Delta
			oracle = d.Content != "" || d.Reasoning != "" || d.ReasoningContent != "" ||
				d.ReasoningText != "" || len(d.ToolCalls) > 0
		}
		if got != oracle {
			t.Fatalf("mismatch for %q: fast=%v json=%v", c, got, oracle)
		}
	}
}

// TestSSEEventIsReleaseMatchesJSON pins the byte-level rewrite of
// sseEventIsRelease. The release gate decides when the held buffer is flushed
// to the client, so its answer must match the JSON decoder's on every shape a
// provider can emit -- including the "fail open" case (an unparseable payload
// releases rather than stalling the stream).
func TestSSEEventIsReleaseMatchesJSON(t *testing.T) {
	cases := []string{
		`data: [DONE]` + "\n\n",
		`data: {"choices":[{"index":0,"delta":{"role":"assistant"}}]}` + "\n\n",
		`data: {"choices":[{"index":0,"delta":{"content":""}}]}` + "\n\n",
		`data: {"choices":[{"index":0,"delta":{"content":"hi"}}]}` + "\n\n",
		`data: {"choices":[{"index":0,"delta":{"reasoning":"thinking"}}]}` + "\n\n",
		`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0}]}}]}` + "\n\n",
		`data: {"choices":[{"index":0,"delta":{"tool_calls":[]}}]}` + "\n\n",
		`data: {"choices":[],"usage":{"completion_tokens":2}}` + "\n\n",
		`data: {"choices":[{"delta":{"content":"a\"b"}}]}` + "\n\n",
		// No choices key at all: the decoder fails (nothing to fill) and the
		// gate fails open. The byte check must agree.
		`data: {"id":"x","object":"chat.completion.chunk"}` + "\n\n",
		`data: not json at all` + "\n\n",
		`data: {"choices":[{"delta":{"content"` + "\n\n",
		// whitespace variants
		"data: { \"choices\" : [ { \"delta\" : { \"content\" : \"x\" } } ] }\n\n",
		"data:{\"choices\":[{\"delta\":{\"content\":\"\"}}]}\n\n",
	}
	for _, c := range cases {
		got := sseEventIsRelease([]byte(c))
		payload := sseDataPayload([]byte(c))
		oracle := false
		if bytes.Equal(payload, []byte("[DONE]")) {
			oracle = true
		} else {
			var obj struct {
				Choices []struct {
					Delta struct {
						Content   string `json:"content"`
						ToolCalls []struct {
							Index int `json:"index"`
						} `json:"tool_calls"`
					} `json:"delta"`
				} `json:"choices"`
			}
			if err := json.Unmarshal(payload, &obj); err != nil {
				oracle = true // unparseable: fail open
			} else if len(obj.Choices) > 0 {
				oracle = obj.Choices[0].Delta.Content != "" || len(obj.Choices[0].Delta.ToolCalls) > 0
			}
		}
		if got != oracle {
			t.Fatalf("mismatch for %q: fast=%v json=%v", c, got, oracle)
		}
	}
}

// TestRecordTPSBoundsSamples pins the throughput-sample bookkeeping.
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
	router.tpsMu.Lock()
	samples := router.tpsSamples[ep.Key()]
	average := router.tps[ep.Key()]
	router.tpsMu.Unlock()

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
	router.tpsMu.Lock()
	n := len(router.tpsSamples[ep.Key()])
	router.tpsMu.Unlock()
	if n == 0 {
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
	router.tpsMu.Lock()
	got := len(router.tpsSamples[ep.Key()])
	router.tpsMu.Unlock()
	if got != 0 {
		t.Errorf("stale endpoint kept %d throughput samples, want 0", got)
	}
}

// TestTPSSamplesDriveSelection pins the throughput-to-selection path: with
// deterministic jitter (top_k_jitter=1) the first pick is strictly the
// best-ranked endpoint, so an endpoint carrying observed tokens-per-second
// must be picked over an identical one that was never measured. The two
// differ only in their TPS samples, so this fails if the ranking pass ever
// stops reading them (or starts reading them under the wrong lock).
func TestTPSSamplesDriveSelection(t *testing.T) {
	intel := 5.0
	router := NewRouter(&Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers: map[string]ProviderConfig{
			"p": {URL: "https://example.invalid"},
		},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{
				{Provider: "p", Model: "unmeasured", Intelligence: floatPtr(intel)},
				{Provider: "p", Model: "measured", Intelligence: floatPtr(intel)},
			}},
		},
	}, "")
	router.RecordTPS(ModelEndpoint{Provider: "p", Model: "measured", Intelligence: floatPtr(intel)}, 100.0)

	ep, _ := router.SelectEndpoint("smart", "sess-tps", false, nil)
	if ep == nil {
		t.Fatal("no endpoint selected")
	}
	if ep.Model != "measured" {
		t.Errorf("selected %q, want the TPS-measured endpoint ranked first", ep.Model)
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
		msg                        bool
	}{
		{raw: `data: {"id":"x","choices":[]}`},
		{raw: `data: {"error":{"message":"boom"}}`, err: true, msg: true},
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
		// The flat-error family's key (Round 51): a "message" KEY hits, a
		// "message" VALUE does not.
		{raw: `data: {"message":"flat failure"}`, msg: true},
		{raw: `data: {"error":{"message":"boom"}}`, err: true, msg: true},
		{raw: `data: {"id":"message"}`},
		{raw: `data: {"choices":[{"delta":{"content":"say \"message\" loudly"}}]}`, tok: true},
	}
	for _, tc := range cases {
		gotErr, gotUsage, gotToolCalls, gotTokens, gotMsg := scanKeyNeedles([]byte(tc.raw))
		if gotErr != tc.err || gotUsage != tc.usage || gotToolCalls != tc.toolCalls || gotTokens != tc.tok || gotMsg != tc.msg {
			t.Errorf("scanKeyNeedles(%q) = (%v,%v,%v,%v,%v), want (%v,%v,%v,%v,%v)",
				tc.raw, gotErr, gotUsage, gotToolCalls, gotTokens, gotMsg, tc.err, tc.usage, tc.toolCalls, tc.tok, tc.msg)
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

// TestStreamSSELongStreamAllocCeiling pins the replay-accumulator growth
// ladder on a ~1MiB reply: the Builder's smooth growslice ladder allocated
// ~5x the content (round-66 memprofile), growAccumulator's doubling
// ladder ~2x. A ceiling at 3x content catches a return to either smooth
// growth or per-event allocation on long streams.
func TestStreamSSELongStreamAllocCeiling(t *testing.T) {
	input := buildChunkStream(20000)
	p := &Proxy{}
	fl := benchFlusher{}
	for i := 0; i < 2; i++ {
		if _, _, _, err := p.streamSSE(fl, fl, strings.NewReader(input), "m", nil); err != nil {
			t.Fatalf("streamSSE: %v", err)
		}
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	const runs = 3
	for i := 0; i < runs; i++ {
		if _, _, _, err := p.streamSSE(fl, fl, strings.NewReader(input), "m", nil); err != nil {
			t.Fatalf("streamSSE: %v", err)
		}
	}
	runtime.ReadMemStats(&after)
	perRun := (after.TotalAlloc - before.TotalAlloc) / runs
	content := uint64(len(input))
	if perRun > content*3 {
		t.Errorf("long streamSSE allocated %d bytes for a %d-byte stream (limit %d): the accumulator ladder is back", perRun, content, content*3)
	}
}

// TestMergeToolDeltasMatchesTheTwoDecoders pins the merged one-decode fold
// against the two json.Unmarshal calls it replaced: one that folded the
// deltas into the pending map and one that answered "is this event a
// tool-delta only event". If the shared decode drifts from either, a stream
// either leaks a partial tool-call delta to the client or loses the
// coalesced call at [DONE].
func TestMergeToolDeltasMatchesTheTwoDecoders(t *testing.T) {
	cases := []string{
		`data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"f","arguments":""}}]}}]}`,
		`data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"a"}}]}}]}`,
		`data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"b"}}]}}]}`,
		// No-argument call: the function field with an empty arguments string
		// is still an arguments chunk, so the call completes.
		`data: {"choices":[{"delta":{"tool_calls":[{"index":1,"id":"c2","function":{"name":"g","arguments":""}}]}}]}`,
		// Content plus a tool call: not tool-delta-only.
		`data: {"choices":[{"delta":{"role":"assistant","content":"text","tool_calls":[{"index":0,"id":"c","function":{"name":"f"}}]}}]}`,
		// Usage alongside the tool call: still forwarded.
		`data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c"}]}}],"usage":{"completion_tokens":5}}`,
		// Usage null is no usage (decoder Usage == nil).
		`data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c"}]}}],"usage":null}`,
		// Empty tool_calls array is no tool call (len(ToolCalls) == 0).
		`data: {"choices":[{"delta":{"tool_calls":[]}}]}`,
		`data: {"choices":[{"delta":{"tool_calls":[{"index":0}]}}]}`,
		`data: {"choices":[{"delta":{"content":""}}]}`,
		`data: [DONE]`,
		`data: {"choices":[]}`,
		`data: not json`,
		// Whitespace between key and value.
		"data: { \"choices\" : [ { \"delta\" : { \"tool_calls\" : [ { \"index\" : 2 } ] } } ] }",
	}
	var obj toolDecode
	for _, c := range cases {
		payload := sseDataPayload([]byte(c))
		gotPending := map[int]*pendingTC{}
		gotOnly := mergeToolDeltas(payload, gotPending, &obj)

		wantPending := map[int]*pendingTC{}
		foldToolCallDeltasOracle(t, payload, wantPending)
		wantOnly := sseEventIsToolDeltaOnlyOracle(payload)
		if gotOnly != wantOnly {
			t.Errorf("%q: toolDeltaOnly = %v, want %v", c, gotOnly, wantOnly)
		}
		if !samePendingToolCalls(gotPending, wantPending) {
			t.Errorf("%q: folded state = %s, want %s", c, dumpPendingToolCalls(gotPending), dumpPendingToolCalls(wantPending))
		}
	}
}

// foldToolCallDeltasOracle is the standalone fold the merged decode replaced.
func foldToolCallDeltasOracle(t *testing.T, payload []byte, pending map[int]*pendingTC) {
	t.Helper()
	var obj struct {
		Choices []struct {
			Delta struct {
				ToolCalls []struct {
					Index    int    `json:"index"`
					ID       string `json:"id"`
					Type     string `json:"type"`
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"delta"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(payload, &obj); err != nil {
		return
	}
	for _, tc := range obj.Choices {
		for _, d := range tc.Delta.ToolCalls {
			ptc, ok := pending[d.Index]
			if !ok {
				ptc = &pendingTC{}
				pending[d.Index] = ptc
			}
			if d.ID != "" {
				ptc.idB = []byte(d.ID)
			}
			if d.Function.Name != "" {
				ptc.nameB = []byte(d.Function.Name)
			}
			if d.Function.Name != "" || d.Function.Arguments != "" {
				ptc.argsReceived = true
			}
			ptc.argsB = append(ptc.argsB, d.Function.Arguments...)
			if len(ptc.nameB) > 0 && ptc.argsReceived {
				ptc.complete = true
			}
		}
	}
}

// sseEventIsToolDeltaOnlyOracle is the documented contract of the second
// decode the merged function replaced: an event is tool-delta-only when it
// carries no content, no usage, and nothing but a tool-call delta.
//
// It deliberately differs from the shipped implementation on the usage
// clause: the old function declared a Usage field and never read it, so an
// event that combined a tool-call delta with a usage payload was suppressed
// and a client running with include_usage never received that usage. The
// documented behavior (forward the event, strip only the tool call) is what
// the merged decode implements, and this oracle pins THAT.
func sseEventIsToolDeltaOnlyOracle(payload []byte) bool {
	var obj struct {
		Choices []struct {
			Delta struct {
				Content   string `json:"content"`
				ToolCalls []struct {
					Index int `json:"index"`
				} `json:"tool_calls"`
			} `json:"delta"`
		} `json:"choices"`
		Usage *struct{} `json:"usage"`
	}
	if err := json.Unmarshal(payload, &obj); err != nil {
		return false
	}
	if len(obj.Choices) == 0 {
		return false
	}
	delta := obj.Choices[0].Delta
	if delta.Content != "" {
		return false
	}
	if len(delta.ToolCalls) > 0 {
		return obj.Usage == nil
	}
	return false
}

func sameStreamToolCall(a, b streamToolCall) bool {
	return a.Index == b.Index && bytes.Equal(a.idB, b.idB) && bytes.Equal(a.typB, b.typB) && bytes.Equal(a.nameB, b.nameB) &&
		bytes.Equal(a.argsB, b.argsB)
}

func samePendingToolCalls(a, b map[int]*pendingTC) bool {
	if len(a) != len(b) {
		return false
	}
	for k, va := range a {
		vb, ok := b[k]
		if !ok || !bytes.Equal(va.idB, vb.idB) || !bytes.Equal(va.nameB, vb.nameB) ||
			!bytes.Equal(va.argsB, vb.argsB) ||
			va.argsReceived != vb.argsReceived || va.complete != vb.complete {
			return false
		}
	}
	return true
}

func dumpPendingToolCalls(m map[int]*pendingTC) string {
	idx := make([]int, 0, len(m))
	for k := range m {
		idx = append(idx, k)
	}
	sort.Ints(idx)
	var b strings.Builder
	for _, k := range idx {
		p := m[k]
		fmt.Fprintf(&b, "[%d id=%s name=%q args=%q received=%v complete=%v] ", k, p.idB, p.nameB, p.argsB, p.argsReceived, p.complete)
	}
	return b.String()
}

// TestStreamSSEToolCallsAllocationCeiling pins the per-event cost of the
// tool-call coalescing stream. The coalescing path used to decode every
// event three times (fold, tool-only answer, and a map round-trip to strip
// the partial deltas it suppresses) and walked the event's bytes once per
// needle: a 200-event stream cost ~1400 allocations where the plain path
// costs two dozen. A content-only event carries no tool_call key, and the
// needle scan has already proved that, so it must not pay either decode.
func TestStreamSSEToolCallsAllocationCeiling(t *testing.T) {
	input := buildChunkStream(200)
	p := &Proxy{}
	p.toolCalls.Store(true)
	fl := benchFlusher{}

	run := func(p *Proxy) error {
		_, _, _, err := p.streamSSE(fl, fl, strings.NewReader(input), "m", nil)
		return err
	}
	for i := 0; i < 3; i++ {
		if err := run(p); err != nil {
			t.Fatalf("streamSSE: %v", err)
		}
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	const runs = 5
	for i := 0; i < runs; i++ {
		if err := run(p); err != nil {
			t.Fatalf("streamSSE: %v", err)
		}
	}
	runtime.ReadMemStats(&after)
	perRun := (after.Mallocs - before.Mallocs) / runs
	// The plain path costs 24 for the same stream (see TestStreamSSEAllocationCeiling);
	// the coalescing path pays the fold only when the needle hits, on events
	// that can never arrive in this stream, so the two agree.
	if limit := uint64(64); perRun > limit {
		t.Errorf("the tool-call stream allocated %d times for a %d-byte stream (limit %d): a per-event decode is back", perRun, len(input), limit)
	}
}

// TestStreamSSEToolCallsStillCoalesces: the needle gates above must not
// change the coalescing behavior. A stream of real tool-call deltas must
// still fold, suppress the partial deltas, and emit one complete call before
// the single [DONE].
func TestStreamSSEToolCallsStillCoalesces(t *testing.T) {
	input := `data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant"}}]}` + "\n\n" +
		`data: {"choices":[{"index":0,"delta":{"content":"checking","tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"read","arguments":""}}]}}]}` + "\n\n" +
		`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"p\":1}"}}]}}]}` + "\n\n" +
		`data: {"choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{\"q\":2}"}}]}}]}` + "\n\n" +
		"data: [DONE]\n\n"
	p := &Proxy{}
	p.toolCalls.Store(true)
	w := &captureWriter{}
	_, tcs, _, err := p.streamSSE(w, w, strings.NewReader(input), "m", nil)
	if err != nil {
		t.Fatalf("streamSSE: %v", err)
	}
	if len(tcs) != 1 || tcs[0].Name() != "read" {
		t.Fatalf("accumulator = %+v, want the folded read call", tcs)
	}
	if want := `{"p":1}{"q":2}`; tcs[0].Arguments() != want {
		t.Errorf("folded arguments = %q, want %q", tcs[0].Arguments(), want)
	}
	stream := w.String()
	if strings.Count(stream, "[DONE]") != 1 {
		t.Errorf("client stream carried %d [DONE] sentinels, want exactly 1:\n%s", strings.Count(stream, "[DONE]"), stream)
	}
	if strings.Count(stream, `"name":"read"`) != 1 {
		t.Errorf("client stream emitted the coalesced call %d times, want exactly 1:\n%s", strings.Count(stream, `"name":"read"`), stream)
	}
	if strings.Contains(stream, `"arguments":""`) {
		t.Errorf("a partial tool-call delta leaked to the client:\n%s", stream)
	}
}

// captureWriter captures a streamSSE pass into a buffer while still flushes:
// the streaming path requires an http.Flusher, and a plain bytes.Buffer is
// not one.
type captureWriter struct {
	bytes.Buffer
}

func (c *captureWriter) Flush() {}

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

// TestBodyHasAnyKeyMatchesTheFullWalk pins the early-exit key search against
// the walk that collects every hit.
//
// The request path asks "does this body carry a tool call" once per attempt,
// on a body that can be half a megabyte, and the answer only needs the first
// hit. The walk that stops there has to agree with the full one, including on
// the documents neither can parse.
func TestBodyHasAnyKeyMatchesTheFullWalk(t *testing.T) {
	fields := map[string]bool{"tool_calls": true}
	cases := []string{
		`{"model":"x","messages":[{"role":"assistant","tool_calls":[{"id":"a"}]}]}`,
		`{"model":"x","messages":[{"role":"user","content":"no tools here"}]}`,
		`{"tool_calls":[]}`,
		`{"a":{"b":[{"tool_calls":[{"id":"a"}]}]}}`,
		`{"id":"\"tool_calls\" is quoted text"}`,
		`{"tool_calls"`,
		`{"a":1,}`,
		`not json at all`,
		``,
	}
	for _, body := range cases {
		fast := bodyHasAnyKey([]byte(body), fields)
		hits, ok := findJSONKeys([]byte(body), fields)
		slow := ok && len(hits) > 0
		if !ok {
			// The full walk gave up: the answer is the substring search.
			slow = bytes.Contains([]byte(body), []byte(`"tool_calls"`))
		}
		if fast != slow {
			t.Errorf("bodyHasAnyKey(%q) = %v, the full walk says %v", body, fast, slow)
		}
	}
}

// TestGeminiSignatureInjectionMatchesTheDecoder pins the span walker against
// the decoder it replaced: both must produce the same document, whatever the
// shape of the extra_content the client sent.
//
// The decoder was the expensive one (it read the whole conversation into
// map[string]any and re-encoded it, on every Gemini attempt), so the walker
// has to agree with it on every edge, not just on the happy path.
func TestGeminiSignatureInjectionMatchesTheDecoder(t *testing.T) {
	cases := []string{
		toolCallBody(""),
		toolCallBody(`,"extra_content":{"google":{"thought_signature":"real-sig"}}`),
		toolCallBody(`,"extra_content":{"vertex":{"thought_signature":"vertex-sig"}}`),
		toolCallBody(`,"extra_content":{"google":{}}`),
		toolCallBody(`,"extra_content":{"google":{"thought_signature":""}}`),
		toolCallBody(`,"extra_content":{"google":{"thought_signature":"  "}}`),
		toolCallBody(`,"extra_content":{"google":"not-an-object"}`),
		toolCallBody(`,"extra_content":"not-an-object"`),
		toolCallBody(`,"extra_content":null`),
		toolCallBody(`,"extra_content":{"other":{"x":1}}`),
		// Two calls in one assistant message: both need the sentinel.
		`{"model":"x","messages":[{"role":"assistant","tool_calls":[` +
			`{"id":"a","type":"function","function":{"name":"bash","arguments":"{}"}},` +
			`{"id":"b","type":"function","function":{"name":"ls","arguments":"{}"}}]}]}`,
		// A user message with tool calls is not a replayed assistant call.
		`{"model":"x","messages":[{"role":"user","tool_calls":[{"id":"a"}]}]}`,
		// No messages at all.
		`{"model":"x"}`,
	}
	for i, body := range cases {
		fast, changed, ok := injectGeminiThoughtSignaturesFast([]byte(body))
		if !ok {
			t.Fatalf("case %d: the walker refused a body it should read: %s", i, body)
		}
		slow := injectGeminiThoughtSignaturesSlow([]byte(body), "gemini")
		if changed != (string(fast) != body) {
			t.Errorf("case %d: changed=%v for %s", i, changed, body)
		}
		if !sameJSON(t, fast, slow) {
			t.Errorf("case %d: walker and decoder disagree:\n walker %s\n decoder %s", i, fast, slow)
		}
	}
}

// sameJSON reports whether two documents carry the same content, ignoring
// member order and formatting.
func sameJSON(t *testing.T, a, b []byte) bool {
	t.Helper()
	var av, bv any
	if err := json.Unmarshal(a, &av); err != nil {
		t.Errorf("walker output is not JSON: %v\n%s", err, a)
		return false
	}
	if err := json.Unmarshal(b, &bv); err != nil {
		t.Errorf("decoder output is not JSON: %v\n%s", err, b)
		return false
	}
	ab, _ := json.Marshal(av)
	bb, _ := json.Marshal(bv)
	return bytes.Equal(ab, bb)
}

// TestGeminiSignatureInjectionAllocationCeiling pins the cost of the
// injection on a body the size of a real conversation.
//
// The decoder read the whole document into map[string]any: on this body that
// is hundreds of thousands of allocations and megabytes of garbage per Gemini
// attempt, and the walk pays it once per Gemini key it tries. The walker
// edits the bytes in place, so the only allocation is the copy of the edited
// body.
func TestGeminiSignatureInjectionAllocationCeiling(t *testing.T) {
	body := largeToolCallBody(400)
	fast, changed, ok := injectGeminiThoughtSignaturesFast(body)
	if !ok || !changed {
		t.Fatalf("the walker did not edit the body (ok=%v changed=%v)", ok, changed)
	}
	if len(fast) <= len(body) {
		t.Fatalf("the edited body did not grow: %d bytes for %d", len(fast), len(body))
	}
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	const runs = 5
	for i := 0; i < runs; i++ {
		if _, _, ok := injectGeminiThoughtSignaturesFast(body); !ok {
			t.Fatal("the walker refused the body")
		}
	}
	runtime.ReadMemStats(&after)
	perRun := (after.TotalAlloc - before.TotalAlloc) / runs
	// The body is copied once when it is edited; nothing else may scale with
	// the number of messages.
	if limit := uint64(len(body)) * 3; perRun > limit {
		t.Errorf("the signature injection allocated %d bytes for a %d-byte body (limit %d): the whole-document decode is back", perRun, len(body), limit)
	}
}

// largeToolCallBody builds a conversation of the size a coding agent sends:
// many messages, each with the tool calls an assistant turn replays.
func largeToolCallBody(messages int) []byte {
	var b strings.Builder
	b.WriteString(`{"model":"x","messages":[`)
	for i := 0; i < messages; i++ {
		if i > 0 {
			b.WriteString(",")
		}
		b.WriteString(`{"role":"user","content":"please run the command"}`)
		b.WriteString(`,{"role":"assistant","tool_calls":[{"id":"call_`)
		b.WriteString(fmt.Sprint(i))
		b.WriteString(`","type":"function","function":{"name":"bash","arguments":"{\"command\":\"ls -la /var/home\"}"}}]}`)
	}
	b.WriteString(`]}`)
	return []byte(b.String())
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

// payloadHoistCorpus is the event shapes streamSSE's per-event pipeline must
// read identically whether it walks the framing each time (the raw helpers)
// or threads one precomputed payload through (the payload helpers).
var payloadHoistCorpus = []string{
	`data: {"id":"x","choices":[{"index":0,"delta":{"role":"assistant"}}]}` + "\n\n",
	`data: {"id":"x","choices":[{"index":0,"delta":{"content":"hi"}}]}` + "\n\n",
	`data: {"id":"x","choices":[{"index":0,"delta":{"content":""}}]}` + "\n\n",
	`data: {"id":"x","choices":[{"index":0,"delta":{"reasoning":"thinking"}}]}` + "\n\n",
	`data: {"id":"x","choices":[{"index":0,"delta":{"tool_calls":[{"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}]}}]}` + "\n\n",
	`data: {"id":"x","choices":[{"index":0,"delta":{"tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}]}}]}` + "\n\n",
	`data: {"id":"x","choices":[],"usage":{"prompt_tokens":1,"completion_tokens":9,"total_tokens":10}}` + "\n\n",
	`data: [DONE]` + "\n\n",
	`: keepalive` + "\n\n",
	`event: message` + "\n" + `data: {"id":"x","choices":[{"index":0,"delta":{"content":"a\nb"}}]}` + "\n\n",
	`data:  {"id":"x","choices":[{"index":0,"delta":{"content":" "}}]}` + "\n\n",
	`data: {"error":{"message":"boom","code":500}}` + "\n\n",
	`data: {"truncated":` + "\n\n",
	`` + "\n\n",
	`data: {"id":"x","choices":[{"index":0,"delta":{"content":null}}]}` + "\n\n",
}

// TestPayloadHelpersMatchTheFramingWalk pins the payload-threaded helpers
// streamSSE uses per event against the helpers that re-derive the payload
// from the framed event: the hoist must not change any decision. It also pins
// accumulateDeltaPayload against accumulateDelta, whose framing walk it
// replaces on the hot path.
// TestEventFoldOutputFactsMatchNeedleOracle pins the round-62 fold facts
// against the byte-scan oracle on the hoist corpus plus shapes where the two
// readings can disagree: content/tool_calls outside a delta, a second
// choice carrying the output, reasoning in a choice-level (non-delta)
// member, and non-string reasoning values.
func TestEventFoldOutputFactsMatchNeedleOracle(t *testing.T) {
	cases := append([]string{}, payloadHoistCorpus...)
	cases = append(cases,
		`data: {"choices":[{"delta":{"content":"hi"},"text":"x"}]}`+"\n\n",
		`data: {"choices":[{"delta":{}},{"delta":{"content":"second"}}]}`+"\n\n",
		`data: {"choices":[{"delta":{"reasoning":[1,2]}}]}`+"\n\n",
		`data: {"choices":[{"delta":{"reasoning":123}}]}`+"\n\n",
		`data: {"choices":[{"delta":{"tool_calls":null}}]}`+"\n\n",
		`data: {"choices":[{"delta":{"tool_calls":[{"index":0}]}}]}`+"\n\n",
		`data: {"choices":[{"delta":{"content":[1]}}]}`+"\n\n",
	)
	for _, c := range cases {
		raw := []byte(c)
		payload := sseDataPayload(raw)
		var fold eventFold
		fold.reset()
		ok := scanEventFold(payload, &fold, true, true)
		wantOut := sseEventCarriesModelOutputPayload(payload)
		gotOut := ok && (fold.outputNonEmpty || fold.reasoningNonEmpty || fold.outerTokens)
		if ok && gotOut != wantOut {
			t.Errorf("fold output=%v (out=%v reason=%v) want %v for %q", gotOut, fold.outputNonEmpty, fold.reasoningNonEmpty, wantOut, c)
		}
		// Release verdict: fold (output|outer) must equal the oracle's
		// content/tool_calls-only reading on every folded shape.
		if ok {
			wantRel := sseValueNonEmptyForKeyBytes(payload, needleContent) ||
				sseValueNonEmptyForKeyBytes(payload, needleToolCalls)
			gotRel := fold.outputNonEmpty || fold.outerTokens
			if gotRel != wantRel {
				t.Errorf("fold release=%v want %v for %q", gotRel, wantRel, c)
			}
		}
		if ok && fold.reasoningNonEmpty {
			// Reasoning output must also register as model output.
			if !wantOut {
				t.Errorf("reasoningNonEmpty but oracle says no output for %q", c)
			}
		}
	}
}

func TestPayloadHelpersMatchTheFramingWalk(t *testing.T) {
	for _, c := range payloadHoistCorpus {
		raw := []byte(c)
		payload := sseDataPayload(raw)
		if got, want := sseEventIsReleasePayload(payload), sseEventIsRelease(raw); got != want {
			t.Errorf("sseEventIsReleasePayload(%q) = %v, want %v", c, got, want)
		}
		if got, want := sseEventCarriesModelOutputPayload(payload), sseEventCarriesModelOutput(raw); got != want {
			t.Errorf("sseEventCarriesModelOutputPayload(%q) = %v, want %v", c, got, want)
		}
		// Oracle: the payload's own usage member. (The pre-hoist form
		// unmarshaled the framed event and answered 0 for every framed
		// event; the payload form above is the intended behavior.)
		wantUsage := func() int {
			var out struct {
				Usage *struct {
					CompletionTokens int `json:"completion_tokens"`
				} `json:"usage"`
			}
			if err := json.Unmarshal(payload, &out); err != nil || out.Usage == nil {
				return 0
			}
			return out.Usage.CompletionTokens
		}()
		if got := extractStreamUsage(payload, true); got != wantUsage {
			t.Errorf("extractStreamUsage(%q) = %d, want %d", c, got, wantUsage)
		}

		var accF, accP strings.Builder
		var tcsF, tcsP []streamToolCall
		var scratchF, scratchP chunkDecode
		var foldF, foldP fastChunkFold
		accumulateDelta(&accF, &tcsF, raw, nil, &scratchF, &foldF, nil, nil)
		accumulateDeltaPayload(&accP, &tcsP, payload, nil, &scratchP, &foldP, nil, nil)
		if accF.String() != accP.String() {
			t.Errorf("accumulate mismatch for %q: %q vs %q", c, accF.String(), accP.String())
		}
		if len(tcsF) != len(tcsP) {
			t.Fatalf("toolcall count mismatch for %q: %d vs %d", c, len(tcsF), len(tcsP))
		}
		for i := range tcsF {
			if !sameStreamToolCall(tcsF[i], tcsP[i]) {
				t.Errorf("toolcall[%d] mismatch for %q: %+v vs %+v", i, c, tcsF[i], tcsP[i])
			}
		}

		if got, want := normalizeToolCallIndicesPayload(raw, payload), normalizeToolCallIndicesNeedle(raw, true); !bytes.Equal(got, want) {
			t.Errorf("normalize mismatch for %q:\n got %q\nwant %q", c, got, want)
		}
	}
}

// TestStickySelectionAllocationCeiling pins the steady-state selection path:
// a sticky hit must not allocate more than a handful of objects. Before the
// raw-chain fast path it rebuilt the expanded chain and re-sorted the full
// ranking under the router lock on every attempt, which dominated CPU on
// long chains.
func TestStickySelectionAllocationCeiling(t *testing.T) {
	chain := make([]ModelEndpoint, 0, 48)
	for i := 0; i < 48; i++ {
		chain = append(chain, ModelEndpoint{Provider: fmt.Sprintf("p%d", i), Model: fmt.Sprintf("m%d", i)})
	}
	cfg := &Config{
		Providers: map[string]ProviderConfig{},
		Models: map[string]ModelConfig{
			"smart": {Chain: chain},
		},
	}
	for i := range chain {
		cfg.Providers[chain[i].Provider] = ProviderConfig{URL: "https://example.invalid"}
	}
	router := NewRouter(cfg, "")
	defer router.Close()

	// Pin the session to the LAST chain member: membership must still be
	// found by the raw scan, and the pick must be that member.
	pinned := chain[len(chain)-1]
	router.mu.Lock()
	router.sessions["sess-sticky"] = sessionEntry{ep: pinned, model: "smart", chain: "smart", lastUsed: time.Now()}
	router.mu.Unlock()

	ep, _ := router.SelectEndpoint("smart", "sess-sticky", false, nil)
	if ep == nil || ep.Key() != pinned.Key() {
		t.Fatalf("sticky pick = %v, want %s", ep, pinned.Key())
	}

	allocs := testing.AllocsPerRun(100, func() {
		if ep, _ := router.SelectEndpoint("smart", "sess-sticky", false, nil); ep == nil {
			t.Fatal("no endpoint")
		}
	})
	if allocs > 8 {
		t.Fatalf("sticky selection allocated %.0f objects/run, want <= 8", allocs)
	}
}

// TestTruncateErrBytesMatchesStringForm pins the zero-copy truncation used
// by the upstream-error log sites against truncateErr on a corpus including
// multi-byte runes and invalid UTF-8.
func TestTruncateErrBytesMatchesStringForm(t *testing.T) {
	cases := [][]byte{
		[]byte(""),
		[]byte("short"),
		[]byte(strings.Repeat("a", 601)),
		[]byte(strings.Repeat("é", 700)), // 2-byte runes
		[]byte(strings.Repeat("界", 700)), // 3-byte runes
		[]byte("prefix \xff\xfe invalid then " + strings.Repeat("b", 700)),
		[]byte(strings.Repeat("x", 599) + "é" + strings.Repeat("y", 10)),
	}
	for _, c := range cases {
		for _, max := range []int{0, 1, 10, 600} {
			got := truncateErrBytes(c, max)
			want := truncateErr(string(c), max)
			if got != want {
				t.Errorf("truncateErrBytes(len=%d, max=%d) = %q..., want %q...", len(c), max, got[:min(len(got), 20)], want[:min(len(want), 20)])
			}
		}
	}
}

func min(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// TestPreviewLongContentWindow pins the last-30 window of a single message
// whose content alone exceeds the ring: collectPreviewWordsInMessage's
// trim must keep the message's last 30 words (chronological), exactly the
// forward feed's ring contents, including when earlier messages already
// filled the caller buffer.
func TestPreviewLongContentWindow(t *testing.T) {
	last := func(n int) string {
		var sb strings.Builder
		for i := 0; i < n; i++ {
			fmt.Fprintf(&sb, "word%02d ", i)
		}
		return sb.String()
	}
	cases := map[string][]byte{
		"one long":  []byte(`{"messages":[{"role":"user","content":"` + last(120) + `"}]}`),
		"two long":  []byte(`{"messages":[{"role":"user","content":"` + last(35) + `"},{"role":"assistant","content":"` + last(120) + `"}]}`),
		"parts":     []byte(`{"messages":[{"role":"user","content":[{"type":"text","text":"` + last(80) + `"},{"type":"text","text":"` + last(80) + `"}]}]}`),
		"under cap": []byte(`{"messages":[{"role":"user","content":"` + last(20) + `"}]}`),
	}
	for name, body := range cases {
		bs := scanRequestBody(body)
		if !bs.ok || !bs.hasMsgs {
			t.Fatalf("%s: scan failed", name)
		}
		_, last30, _ := previewSnippetsScanned(body, bs)
		// Oracle: feed every message forward into a previewAcc, then read
		// its last ring in chronological order.
		var acc previewAcc
		var scratch []jsonSpan
		jsonArrayElementSpans(body, bs.messages, func(start, end int) bool {
			acc.scratch = scratch
			feedPreviewMessage(body, jsonSpan{Start: start, End: end}, &acc)
			scratch = acc.scratch
			return true
		})
		wantN := acc.total
		if wantN > 30 {
			wantN = 30
		}
		start := 0
		if acc.total > 30 {
			start = acc.lastPos
		}
		var sb []byte
		for i := 0; i < wantN; i++ {
			if i > 0 {
				sb = append(sb, ' ')
			}
			sb = append(sb, acc.last[(start+i)%30]...)
		}
		if last30 != string(sb) {
			t.Errorf("%s: last window = %q, want %q", name, last30, string(sb))
		}
	}
}

// TestPreviewTailWindowEquivalence pins the newest-first tail collection
// (collectPreviewWordsInMessage / lastPreviewWords / countPreviewWordsIn-
// Message) against the forward-feed semantics it replaced: the last-30
// window, first/last snippets and tags must be identical on long
// conversations, multimodal content, escaped words, system tails and
// short conversations (where the walked-all total is exact).
func TestPreviewTailWindowEquivalence(t *testing.T) {
	cases := map[string][]byte{
		"long": []byte(`{"model":"smart","messages":[` +
			`{"role":"system","content":"be concise"},` +
			`{"role":"user","content":"` + strings.Repeat("alpha beta gamma delta ", 100) + `"},` +
			`{"role":"assistant","content":"` + strings.Repeat("omega kappa lambda sigma ", 100) + `"}]}`),
		"multimodal": []byte(`{"model":"work","messages":[
			{"role":"system","content":"be concise"},
			{"role":"user","content":[
				{"type":"text","text":"opening words of the user turn"},
				{"type":"image_url","image_url":{"url":"data:image/png;base64,AAAA"}},
				{"type":"text","text":"closing words of user turn"}
			]},
			{"role":"assistant","content":"final assistant answer"}
		]}`),
		"escaped": []byte(`{"model":"smart","messages":[` +
			`{"role":"user","content":"first \\\"quoted\\\" words here and there"},` +
			`{"role":"assistant","content":"trailing\\tescaped\\nwords plus plain tail words"}]}`),
		"system tail": []byte(`{"model":"smart","messages":[` +
			`{"role":"user","content":"` + strings.Repeat("word ", 80) + `"},` +
			`{"role":"system","content":"trailing system words must not appear"}]}`),
		"short":         []byte(`{"model":"smart","messages":[{"role":"user","content":"hello gateway world"},{"role":"assistant","content":"sure thing routing"}]}`),
		"empty content": []byte(`{"model":"smart","messages":[{"role":"user","content":""},{"role":"assistant","content":"only these words"}]}`),
	}
	for name, body := range cases {
		bs := scanRequestBody(body)
		gf, gl, gt := previewSnippetsScanned(body, bs)
		wf, wl, wt := previewSnippets(body)
		if gf != wf || gl != wl || fmt.Sprint(gt) != fmt.Sprint(wt) {
			t.Errorf("%s: scanned (%q,%q,%v) != forward (%q,%q,%v)", name, gf, gl, gt, wf, wl, wt)
		}
	}
	// The counted word total must match the fed word total on every
	// message shape: countPreviewWordsInMessage mirrors feedPreviewMessage.
	for name, body := range cases {
		bs := scanRequestBody(body)
		if !bs.ok || !bs.hasMsgs {
			continue
		}
		var scratch []jsonSpan
		var want int
		jsonArrayElementSpans(body, bs.messages, func(start, end int) bool {
			var acc previewAcc
			acc.scratch = scratch
			feedPreviewMessage(body, jsonSpan{Start: start, End: end}, &acc)
			scratch = acc.scratch
			want += acc.total
			return true
		})
		got := 0
		scratch = nil
		jsonArrayElementSpans(body, bs.messages, func(start, end int) bool {
			c, scr := countPreviewWordsInMessage(body, jsonSpan{Start: start, End: end}, scratch)
			scratch = scr
			got += c
			return true
		})
		if got != want {
			t.Errorf("%s: counted %d words, fed %d", name, got, want)
		}
	}
}

// TestJSONArrayTailSpansEquivalence pins the backward tail walk against the
// forward last-element walk: same spans in array order on plain, nested,
// escaped, literal and whitespace-heavy arrays, and walkedAll agrees.
func TestJSONArrayTailSpansEquivalence(t *testing.T) {
	cases := map[string][]byte{
		"objects":    []byte(`{"messages":[{"role":"user","content":"a b"},{"role":"assistant","content":"c d e"}]}`),
		"nested":     []byte(`{"messages":[[1,[2,3]],{"k":[true,null,"x]y",{"z":"w"}]},42]}`),
		"escaped":    []byte(`{"messages":["a\"b","c\\d","e\\\"f","g"]}`),
		"literals":   []byte(`{"messages":[1,true,null,-2.5,"s"]}`),
		"whitespace": []byte(`{"messages": [ 1 , { "a" : 1 } , "x" ] }`),
		"empty":      []byte(`{"messages":[]}`),
		"spacesonly": []byte(`{"messages":[   ]}`),
		"one":        []byte(`{"messages":[{"role":"user","content":"only"}]}`),
	}
	for name, body := range cases {
		bs := scanRequestBody(body)
		if !bs.ok || !bs.hasMsgs {
			t.Fatalf("%s: scan failed", name)
		}
		var fwd, back []jsonSpan
		fwdAll := jsonArrayLastElementSpans(body, bs.messages, 2, func(s, e int) bool {
			fwd = append(fwd, jsonSpan{Start: s, End: e})
			return true
		})
		backAll := jsonArrayTailSpans(body, bs.messages, 2, func(s, e int) bool {
			back = append(back, jsonSpan{Start: s, End: e})
			return true
		})
		if fmt.Sprint(fwd) != fmt.Sprint(back) {
			t.Errorf("%s: tail spans %v != forward %v", name, back, fwd)
		}
		if fwdAll != backAll {
			t.Errorf("%s: walkedAll tail=%v forward=%v", name, backAll, fwdAll)
		}
		// Full walk (bound above element count) must reach the start.
		fwd, back = nil, nil
		fwdAll = jsonArrayLastElementSpans(body, bs.messages, 100, func(s, e int) bool {
			fwd = append(fwd, jsonSpan{Start: s, End: e})
			return true
		})
		backAll = jsonArrayTailSpans(body, bs.messages, 100, func(s, e int) bool {
			back = append(back, jsonSpan{Start: s, End: e})
			return true
		})
		if fmt.Sprint(fwd) != fmt.Sprint(back) || fwdAll != backAll {
			t.Errorf("%s(full): tail spans %v (all=%v) != forward %v (all=%v)", name, back, backAll, fwd, fwdAll)
		}
	}
	// Long array: the tail walk must not need the front of the body.
	var sb strings.Builder
	sb.WriteString(`{"messages":[`)
	for i := 0; i < 160; i++ {
		if i > 0 {
			sb.WriteString(",")
		}
		fmt.Fprintf(&sb, `{"role":"user","content":%q}`, strings.Repeat("word ", 30))
	}
	sb.WriteString(`]}`)
	body := []byte(sb.String())
	bs := scanRequestBody(body)
	var fwd, back []jsonSpan
	jsonArrayLastElementSpans(body, bs.messages, 30, func(s, e int) bool {
		fwd = append(fwd, jsonSpan{Start: s, End: e})
		return true
	})
	if jsonArrayTailSpans(body, bs.messages, 30, func(s, e int) bool {
		back = append(back, jsonSpan{Start: s, End: e})
		return true
	}) {
		t.Errorf("long: tail walk reported walkedAll on a 160-element array")
	}
	if fmt.Sprint(fwd) != fmt.Sprint(back) || len(fwd) != 30 {
		t.Errorf("long: tail spans diverge (fwd %d back %d)", len(fwd), len(back))
	}
}

// TestRequestHasVisionScannedMemo pins the memoized verdict: identical to
// the plain probe, computed once per scan, and a stale/second scan of the
// same bytes agrees.
func TestRequestHasVisionScannedMemo(t *testing.T) {
	cases := map[string][]byte{
		"plain":     []byte(`{"model":"work","messages":[{"role":"user","content":"hello image_url plain text"}]}`),
		"vision":    []byte(`{"model":"smart","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,AAAA"}}]}]}`),
		"toolcall":  []byte(`{"model":"work","messages":[{"role":"assistant","content":[{"type":"text","text":"x"}]}]}`),
		"mentioned": []byte(`{"model":"work","messages":[{"role":"user","content":"the type image_url appears in prose"}]}`),
		"empty":     []byte(`{"model":"work","messages":[]}`),
	}
	for name, body := range cases {
		want := requestHasVision(body)
		bs := scanRequestBody(body)
		if got := requestHasVisionScanned(body, bs); got != want {
			t.Errorf("%s: scanned vision = %v, want %v", name, got, want)
		}
		if !bs.visDone {
			t.Errorf("%s: verdict not memoized on the scan", name)
		}
		bs2 := scanRequestBody(body)
		if got := requestHasVisionScanned(body, bs2); got != want {
			t.Errorf("%s: second scan vision = %v, want %v", name, got, want)
		}
		if got := requestHasVisionScanned(body, nil); got != want {
			t.Errorf("%s: nil-scan vision = %v, want %v", name, got, want)
		}
	}
}

// TestPreviewSnippetsBoundedTags pins the tag table's memory contract: the
// 512-word cap is a bound, not a per-call preallocation. A long
// conversation must still be capped at maxPreviewTagWords distinct words,
// and the bytes allocated per call must stay flat as the conversation grows
// (a make(map, 512) eager hint would leak the cap into every request).
func TestPreviewSnippetsBoundedTags(t *testing.T) {
	small := []byte(`{"model":"smart","messages":[{"role":"user","content":"hello gateway world this is a small conversation about routing models and fallbacks"},{"role":"assistant","content":"sure thing routing is handled by priority score"}]}`)
	long := []byte(`{"model":"smart","messages":[{"role":"user","content":"` +
		strings.Repeat("alpha beta gamma delta epsilon zeta unique word here ", 400) +
		`"}]}`)

	previewSnippets(small)
	previewSnippets(long)

	// The tag list stays within the published cap.
	_, _, tags := previewSnippets(long)
	if len(tags) > maxPreviewTags {
		t.Fatalf("tag list = %d, want <= %d", len(tags), maxPreviewTags)
	}

	smallAllocs := testing.AllocsPerRun(50, func() { previewSnippets(small) })
	longAllocs := testing.AllocsPerRun(50, func() { previewSnippets(long) })
	// A bounded table means the long conversation does not allocate a
	// per-word dictionary: the word count grows 20x while the allocations
	// stay within 3x.
	if longAllocs > smallAllocs*3+8 {
		t.Fatalf("previewSnippets allocations grew with content: %.0f vs %.0f", longAllocs, smallAllocs)
	}

	// The tag map must not eagerly allocate its cap: the quota-dead
	// benchmark showed a 64-bucket hint costing 3KB per call on every
	// tracked request. Measured floor today is ~4.5KB for the whole call;
	// a hint back at the 512 cap costs ~1.6x that.
	before := new(runtime.MemStats)
	runtime.ReadMemStats(before)
	previewSnippets(small)
	after := new(runtime.MemStats)
	runtime.ReadMemStats(after)
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 6144 {
		t.Fatalf("previewSnippets allocated %d bytes for a small conversation, want <= 6144", grew)
	}

	// The same ceiling must hold for a long conversation: the bounded
	// table means bytes, not words, drive cost.
	before2 := new(runtime.MemStats)
	runtime.ReadMemStats(before2)
	previewSnippets(long)
	after2 := new(runtime.MemStats)
	runtime.ReadMemStats(after2)
	if grew := after2.TotalAlloc - before2.TotalAlloc; grew > 6144 {
		t.Fatalf("previewSnippets allocated %d bytes for a long conversation, want <= 6144", grew)
	}
}

// TestSelectOldestSessionsPicksTheOldestK pins the quickselect used by the
// session-map trim: it must return exactly the k oldest entries, in any
// order, for every k in [0, len].
func TestSelectOldestSessionsPicksTheOldestK(t *testing.T) {
	base := time.Now()
	mk := func(seed int) []sessionEvictItem {
		items := make([]sessionEvictItem, 0, 64)
		// Deterministic pseudo-random order without importing math/rand.
		s := uint64(seed)*2862933555777941757 + 3037000493
		for i := 0; i < 64; i++ {
			s = s*6364136223846793005 + 1442695040888963407
			items = append(items, sessionEvictItem{id: fmt.Sprintf("s%d", i), lastUsed: base.Add(time.Duration(s>>33) * time.Millisecond)})
		}
		return items
	}
	for _, seed := range []int{1, 2, 3} {
		for _, k := range []int{0, 1, 5, 17, 63, 64} {
			items := mk(seed)
			sorted := append([]sessionEvictItem(nil), items...)
			sort.Slice(sorted, func(i, j int) bool { return sorted[i].lastUsed.Before(sorted[j].lastUsed) })
			selectOldestSessions(items, k)
			got := append([]sessionEvictItem(nil), items[:k]...)
			sort.Slice(got, func(i, j int) bool { return got[i].lastUsed.Before(got[j].lastUsed) })
			for i := 0; i < k; i++ {
				if got[i].id != sorted[i].id {
					t.Fatalf("seed %d k %d index %d: got %s, want %s", seed, k, i, got[i].id, sorted[i].id)
				}
			}
		}
	}
}

// TestExpandedChainLockedHandsOutIndependentCopies pins the contract of the
// per-config expansion memo: the cached expansion is never aliased to a
// caller's slice, even after the caller sorts and truncates it in place
// (ranking does both), so a later selection cannot observe a corrupted
// "pristine" cache.
func TestExpandedChainLockedHandsOutIndependentCopies(t *testing.T) {
	cfg := &Config{
		Providers: map[string]ProviderConfig{
			"p": {URL: "https://p.example.com", APIKeyEnv: "K"},
		},
		Models: map[string]ModelConfig{
			"m": {Chain: []ModelEndpoint{
				{Provider: "p", Model: "a"},
				{Provider: "p", Model: "b"},
				{Provider: "p", Model: "c"},
			}},
		},
	}
	r := &Router{}
	chain := cfg.Models["m"].Chain

	scratch := r.expandedChainLocked(cfg, "m", chain, nil)
	// Rank-style mutation: reverse in place and truncate, mimicking the
	// sort + eligibility filtering the selection path applies to its copy.
	for i, j := 0, len(scratch)-1; i < j; i, j = i+1, j-1 {
		scratch[i], scratch[j] = scratch[j], scratch[i]
	}
	scratch = scratch[:1]

	fresh := r.expandedChainLocked(cfg, "m", chain, nil)
	if len(fresh) != 3 {
		t.Fatalf("cached expansion corrupted: len %d, want 3", len(fresh))
	}
	for i, want := range []string{"a", "b", "c"} {
		if fresh[i].Model != want {
			t.Fatalf("cached expansion corrupted at %d: got %q, want %q", i, fresh[i].Model, want)
		}
	}
}

func TestScannedBodyHelpersMatchLegacy(t *testing.T) {
	bodies := [][]byte{
		largeChatBody(),
		[]byte(`{"model":"smart","messages":[{"role":"system","content":"be terse"},{"role":"user","content":"hello world"}]}`),
		[]byte(`{"model":"work","stream":true,"max_tokens":17,"messages":[{"role":"user","content":[{"type":"text","text":"hi"}]}]}`),
		[]byte(`not json at all`),
		[]byte(`{"model":"fast","messages":[]}`),
		[]byte(`{"messages":[{"role":"user","content":"no model here"}]}`),
	}
	for i, body := range bodies {
		bs := scanRequestBody(body)
		if got, want := bodySessionIDScanned(body, bs), bodySessionID(body); got != want {
			t.Fatalf("body %d: session scanned=%q legacy=%q", i, got, want)
		}
		if got, want := estimateTokensScanned(body, bs), estimateTokensFromBody(body); got != want {
			t.Fatalf("body %d: tokens scanned=%d legacy=%d", i, got, want)
		}
		gf, gl, gt := previewSnippetsScanned(body, bs)
		wf, wl, wt := previewSnippets(body)
		if gf != wf || gl != wl || strings.Join(gt, "\x00") != strings.Join(wt, "\x00") {
			t.Fatalf("body %d: preview scanned=(%q,%q,%v) legacy=(%q,%q,%v)", i, gf, gl, gt, wf, wl, wt)
		}
		gh, gok := chatHeadFromScan(body, bs)
		wh, wok := scanChatHead(body)
		if gok != wok || gh.Model != wh.Model || gh.Stream != wh.Stream || (gh.MaxTokens == nil) != (wh.MaxTokens == nil) {
			t.Fatalf("body %d: head scanned=(%+v,%v) legacy=(%+v,%v)", i, gh, gok, wh, wok)
		}
		if gok && wok && gh.MaxTokens != nil && *gh.MaxTokens != *wh.MaxTokens {
			t.Fatalf("body %d: head max_tokens scanned=%d legacy=%d", i, *gh.MaxTokens, *wh.MaxTokens)
		}
		// Injection against the cached scan must byte-match legacy injection,
		// and the scan must stay valid for the injected body (the insert is
		// at the end of the top-level object; existing spans do not move).
		// Independent copies: the reusing insert mutates the buffer in its
		// headroom, so the two calls must not share a backing array.
		gi, gs := injectMaxTokensScanned(bytes.Clone(body), scanRequestBody(bytes.Clone(body)), 512)
		wi := injectMaxTokens(bytes.Clone(body), 512)
		if !bytes.Equal(gi, wi) {
			t.Fatalf("body %d: injected scanned=%q legacy=%q", i, gi, wi)
		}
		if got, want := bodySessionIDScanned(gi, gs), bodySessionID(wi); got != want {
			t.Fatalf("body %d: session after injection scanned=%q legacy=%q", i, got, want)
		}
		if got, want := estimateTokensScanned(gi, gs), estimateTokensFromBody(wi); got != want {
			t.Fatalf("body %d: tokens after injection scanned=%d legacy=%d", i, got, want)
		}
	}
}

// The request pre-route must not rescan: with a cached scan the helpers
// below do materially less work than the legacy five-scan sequence. This
// is the allocation-shape guard paired with BenchmarkLargeBodyPreprocess
// (allocs stay ~flat, so the win is CPU; these tests pin equivalence, the
// benchmark pins speed).
func TestScannedHelpersEquivalenceOnLargeBody(t *testing.T) {
	body := largeChatBody()
	bs := scanRequestBody(body)
	if bodySessionIDScanned(body, bs) != bodySessionID(body) {
		t.Fatal("session mismatch on large body")
	}
	if estimateTokensScanned(body, bs) != estimateTokensFromBody(body) {
		t.Fatal("token mismatch on large body")
	}
}

// scanJSONString's SWAR pre-check must agree with the escape-aware walk on
// every shape: plain long strings, escapes near the 8-byte chunk boundary,
// escaped quotes, control bytes (invalid JSON -> not ok), and unterminated
// strings.
func TestScanJSONStringSWAR(t *testing.T) {
	cases := []struct {
		in   string
		end  int
		want bool
	}{
		{`"abc"`, 5, true},
		{`"abcdefghijklmnop"`, 18, true},
		{`"abcdefg\h"`, 11, true},
		{`"abcdef\gh"`, 11, true},
		{`"abc\"def"`, 10, true},
		// Escaped control byte: the escape-aware walk consumes it as the
		// escaped char (the legacy byte loop did the same), so ok with the
		// quote after it as the end.
		{`"abc\` + "\n" + `"`, 7, true},
		{"\"a\x01b\"", 0, false},
		{`"unterminated`, 0, false},
		{`""`, 2, true},
		{`"\\\\"`, 6, true},
	}
	for _, c := range cases {
		got, ok := scanJSONString([]byte(c.in), 0)
		if ok != c.want || (ok && got != c.end) {
			t.Errorf("scanJSONString(%q) = (%d,%v), want (%d,%v)", c.in, got, ok, c.end, c.want)
		}
	}
	// Property sweep: random-ish plain strings of every length 0..64 scan
	// to exactly len+2, exercising every SWAR tail remainder.
	for n := 0; n <= 64; n++ {
		s := `"` + strings.Repeat("x", n) + `"`
		got, ok := scanJSONString([]byte(s), 0)
		if !ok || got != len(s) {
			t.Fatalf("len %d: got (%d,%v), want (%d,true)", n, got, ok, len(s))
		}
	}
	// The <=32B fused check (hasEscapeOrControl) must agree with the pair
	// it replaced on every byte position: backslash and control bytes in
	// every lane, plus the 0x20 boundary (space is not control).
	for pos := 0; pos < 40; pos++ {
		for _, bad := range []byte{'\\', 0x1f, 0x01, 0x00} {
			s := []byte(strings.Repeat("abcdefgh", 5))
			s[pos] = bad
			want := bytes.IndexByte(s, '\\') >= 0 || hasControlByte(s)
			if got := hasEscapeOrControl(s); got != want {
				t.Fatalf("pos %d byte %#x: hasEscapeOrControl=%v, want %v", pos, bad, got, want)
			}
		}
		s := []byte(strings.Repeat("abcdefgh", 5))
		s[pos] = 0x20
		if hasEscapeOrControl(s) {
			t.Fatalf("pos %d: space flagged as escape/control", pos)
		}
	}
}

// TestChunkMemoRecordLookupCursor pins the chunk-boundary memo's own
// contract: record/lookup round-trips, the monotonic cursor (an
// out-of-order lookup misses and falls through to the re-walk -- a miss
// never trades correctness for speed), the table cap (recording stops,
// recorded offsets still hit), and the nil memo as a never-panicking
// no-op.
func TestChunkMemoRecordLookupCursor(t *testing.T) {
	var m chunkMemo
	m.record(10, 13)
	m.record(20, 27)
	m.record(30, 31)
	if e, hit := m.lookup(10); !hit || e != 13 {
		t.Fatalf("lookup(10) = (%d,%v), want (13,true)", e, hit)
	}
	if e, hit := m.lookup(20); !hit || e != 27 {
		t.Fatalf("lookup(20) = (%d,%v), want (27,true)", e, hit)
	}
	if _, hit := m.lookup(99); hit {
		t.Fatal("lookup(99) hit on an unrecorded offset")
	}
	if _, hit := m.lookup(10); hit {
		t.Fatal("lookup(10) hit behind the cursor")
	}
	var big chunkMemo
	for i := 0; i < len(big.starts)+50; i++ {
		big.record(i*2, i*2+1)
	}
	if big.n != len(big.starts) {
		t.Fatalf("n = %d, want cap %d", big.n, len(big.starts))
	}
	if e, hit := big.lookup(0); !hit || e != 1 {
		t.Fatalf("lookup(0) = (%d,%v), want (1,true)", e, hit)
	}
	if _, hit := big.lookup((len(big.starts) + 1) * 2); hit {
		t.Fatal("overflowed offset recorded")
	}
	var nilMemo *chunkMemo
	nilMemo.record(1, 2)
	if _, hit := nilMemo.lookup(1); hit {
		t.Fatal("nil memo lookup hit")
	}
}

// TestScanJSONValueMemoParity pins scanJSONValueMemo's contract: with or
// without the memo the verdict and end offset are byte-identical to
// scanJSONValue, a successful walk records its top-level boundary plus
// only real sub-spans of the value it validated, and a failed walk
// records nothing that is not a validated sub-span (the record-on-failure
// mutant's garbage entries -- e <= s -- are out of shape).
func TestScanJSONValueMemoParity(t *testing.T) {
	cases := []string{
		`"plain"`,
		`"esc\"aped"`,
		`42`,
		`true`,
		`null`,
		`{"a":"b","c":[1,2,{"d":"e"}]}`,
		`{ "a" : "b" }`,
		`[[[]]]`,
		`{"x":{"y":{"z":{"w":"deep"}}}}`,
		strings.Repeat(`{"a":`, 20) + `1` + strings.Repeat(`}`, 20),
		`{"ctrl":"a` + "\x01" + `b"}`,
		`{"unterminated":"x"`,
		`[1,]`,
		`{]}`,
	}
	for _, raw := range cases {
		body := []byte(raw)
		wantEnd, wantOK := scanJSONValue(body, 0)
		var m chunkMemo
		gotEnd, gotOK := scanJSONValueMemo(body, 0, &m)
		if gotEnd != wantEnd || gotOK != wantOK {
			t.Errorf("%q: memo=(%d,%v) plain=(%d,%v)", raw, gotEnd, gotOK, wantEnd, wantOK)
			continue
		}
		for k := 0; k < m.n; k++ {
			s, e := int(m.starts[k]), int(m.ends[k])
			if s < 0 || e <= s || e > len(body) {
				t.Errorf("%q: recorded (%d,%d) outside the value", raw, s, e)
			}
		}
		if !wantOK {
			continue
		}
		// Strings and containers record their top-level boundary; scalars
		// are deliberately never recorded (a lookup for one could only
		// miss, and a re-walk costs a few structural bytes).
		switch body[0] {
		case '"', '{', '[':
			found := false
			for k := 0; k < m.n; k++ {
				if int(m.starts[k]) == 0 && int(m.ends[k]) == wantEnd {
					found = true
				}
			}
			if !found {
				t.Errorf("%q: top-level boundary (0,%d) not recorded (n=%d)", raw, wantEnd, m.n)
			}
		default:
			if m.n != 0 {
				t.Errorf("%q: scalar walk recorded %d boundaries", raw, m.n)
			}
		}
	}
}

// TestScanJSONStringFactWindowBoundaries pins the fused pass's verdicts at
// the window edges the general oracle does not reach: a backslash at every
// offset past the fused window (defer -> long path), a quote exactly at
// the window's last interior byte (closes in-window), control bytes
// straddling the window, and plain strings long enough to exhaust it
// (escaped must stay false on the window-exhaustion arm).
func TestScanJSONStringFactWindowBoundaries(t *testing.T) {
	base := strings.Repeat("abcdefgh", 16) // 128 interior bytes
	for pos := 0; pos < 64; pos++ {
		s := []byte(`"` + base + `"`)
		s[1+pos] = '\\'
		end, esc, ok := scanJSONStringFact(s, 0)
		if !ok || end != len(s) || !esc {
			t.Fatalf("backslash pos %d: got (%d,%v,%v), want (%d,true,true)", pos, end, esc, ok, len(s))
		}
	}
	for pos := 0; pos < 64; pos++ {
		s := []byte(`"` + base[:pos] + "\x01" + base[pos:] + `"`)
		if end, esc, ok := scanJSONStringFact(s, 0); ok {
			t.Fatalf("control pos %d: got (%d,%v,true), want failure", pos, end, esc)
		}
	}
	// Quote closing exactly at the window edge (48 interior bytes) and
	// one past it (49, closed by the long path) both scan plain.
	for _, n := range []int{47, 48, 49, 50} {
		s := []byte(`"` + strings.Repeat("x", n) + `"`)
		end, esc, ok := scanJSONStringFact(s, 0)
		if !ok || end != len(s) || esc {
			t.Fatalf("window edge len %d: got (%d,%v,%v), want (%d,false,true)", n, end, esc, ok, len(s))
		}
	}
	// Object walks read the same verdicts: a key whose escape sits past
	// the first word still decodes to its member name.
	obj, ok := scanJSONObject([]byte(`{"abcdefgh\u0069jk":1,"b":2}`))
	if !ok || len(obj.Spans) != 2 {
		t.Fatalf("escaped-key object: ok=%v spans=%d", ok, len(obj.Spans))
	}
	if _, found := findJSONMember(obj, "abcdefghijk"); !found {
		t.Fatal("escaped key past first word did not decode to member name")
	}
	// And the object helper's other callers must not see a phantom decode
	// gate: a plain long string value scans escaped=false.
	if _, esc, ok := scanJSONStringFact([]byte(`"`+strings.Repeat("y", 80)+`"`), 0); !ok || esc {
		t.Fatalf("long plain string: esc=%v ok=%v, want (false,true)", esc, ok)
	}
}

// scanJSONValueOracle is the pre-SWAR byte walk, kept as the test oracle
// for scanJSONContainer: identical verdicts are the contract.
func scanJSONValueOracle(body []byte, i int) (int, bool) {
	if i >= len(body) {
		return 0, false
	}
	switch body[i] {
	case '"':
		return scanJSONString(body, i)
	case '{', '[':
		depth := 0
		for j := i; j < len(body); {
			switch body[j] {
			case '"':
				end, ok := scanJSONString(body, j)
				if !ok {
					return 0, false
				}
				j = end
				continue
			case '{', '[':
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					return j + 1, true
				}
			}
			j++
		}
		return 0, false
	default:
		if c := body[i]; c != '-' && (c < '0' || c > '9') && c != 't' && c != 'f' && c != 'n' {
			return 0, false
		}
		j := i
		for j < len(body) {
			switch body[j] {
			case ',', '}', ']', ' ', '\t', '\n', '\r':
				return j, true
			}
			j++
		}
		return j, true
	}
}

// TestScanJSONContainerMatchesOracle pins the SWAR container walk to the
// byte walk it replaced: well-formed nesting of every shape, strings
// carrying structural bytes and escapes, mismatched brackets the old
// walk accepted via depth counting, and every failing shape (unterminated
// container, bad string, control byte) on both sides.
func TestScanJSONContainerMatchesOracle(t *testing.T) {
	cases := []string{
		`{}`, `[]`, `{"a":1}`, `[1,2,3]`, `{"a":{"b":[{}]},"c":[]}`,
		`{"s":"{}[]\"x","n":-1.5e3,"t":true,"f":false,"z":null}`,
		`[[[[[[[[[[1]]]]]]]]]]`,
		`{"deep":` + strings.Repeat("[", 40) + `"]}]"{}"}` + strings.Repeat("]", 40) + `}`,
		`{"pad":"` + strings.Repeat("p", 100) + `","k":"v"}`,
		`{"a":1`, `[`, `{"a":"unterminated}`, `{"a":}`, `]`, `{]`, `[}`,
		`{"a":"bad` + "\x01" + `ctrl"}`,
		`{"a":"esc\\","b":2}`,
		``,
	}
	for _, s := range cases {
		body := []byte(s)
		for i := 0; i <= len(body); i++ {
			gotEnd, gotOK := scanJSONValue(body, i)
			wantEnd, wantOK := scanJSONValueOracle(body, i)
			if gotEnd != wantEnd || gotOK != wantOK {
				t.Fatalf("scanJSONValue(%q, %d) = (%d,%v), oracle (%d,%v)", s, i, gotEnd, gotOK, wantEnd, wantOK)
			}
		}
	}
	// Deterministic sweep: structural bytes at every offset of a padded
	// container, so the word path and the scalar tail both decide.
	pad := strings.Repeat("abcdefgh", 10)
	for pos := 0; pos < 72; pos++ {
		for _, bad := range []byte{'{', '}', '[', ']', '"', '\\', 0x01} {
			s := []byte(`{"k":"` + pad + `"}`)
			s[7+pos] = bad
			gotEnd, gotOK := scanJSONValue(s, 0)
			wantEnd, wantOK := scanJSONValueOracle(s, 0)
			if gotEnd != wantEnd || gotOK != wantOK {
				t.Fatalf("pos %d byte %#x: got (%d,%v), oracle (%d,%v)", pos, bad, gotEnd, gotOK, wantEnd, wantOK)
			}
		}
	}
}

// jsonStringValue's plain fast path must decode exactly what
// json.Unmarshal decoded: plain ASCII and valid UTF-8 pass through raw;
// escapes, raw control bytes, invalid UTF-8, and over-length values take
// the decoder unchanged.
func TestJSONStringValueMatchesUnmarshal(t *testing.T) {
	cases := [][]byte{
		[]byte(`"messages"`),
		[]byte(`"user"`),
		[]byte(`""`),
		[]byte(`"gpt-5.2-chat-latest"`),
		[]byte(`"naver/nemotron-3-nano-omni-30b-a3b-reasoning"`),
		[]byte(`"has \"escape\" and \\ slash"`),
		[]byte("\"café ☕\""),
		append([]byte(`"bad`), 0x01, '"'),            // raw control byte
		{'"', 0xff, 0xfe, '"'},                       // invalid UTF-8
		[]byte(`"` + strings.Repeat("x", 100) + `"`), // >64B inner: decoder path
		[]byte(`"tab\there"`),
	}
	for _, raw := range cases {
		var want string
		werr := json.Unmarshal(raw, &want)
		got, ok := jsonStringValue(raw, jsonSpan{Start: 0, End: len(raw)}, true)
		if werr != nil {
			if ok {
				t.Errorf("%q: decode error expected, got (%q,true)", raw, got)
			}
			continue
		}
		if !ok || got != want {
			t.Errorf("%q: got (%q,%v), want (%q,true)", raw, got, ok, want)
		}
	}
	// Malformed spans fail closed instead of slicing out of range.
	body := []byte(`"ok"`)
	for _, sp := range []jsonSpan{
		{Start: -1, End: 4}, {Start: 0, End: 99}, {Start: 2, End: 2}, {Start: 3, End: 2},
	} {
		if s, ok := jsonStringValue(body, sp, true); ok {
			t.Errorf("span %+v: got (%q,true), want failure", sp, s)
		}
	}
	if s, ok := jsonStringValue(body, jsonSpan{Start: 0, End: 4}, false); ok {
		t.Errorf("found=false: got (%q,true), want failure", s)
	}
}

// translateLine used to decode each Responses payload twice (a type-only
// struct, then the full event). consumePayload decodes once; its output
// must be byte-identical to the legacy pair on the captured fixtures.
func TestConsumePayloadMatchesLegacyPair(t *testing.T) {
	events := []string{fxCreated, fxReasoningDelta, fxReasoningDelta2, fxTextDelta, fxToolItemAdded, fxToolArgsDelta, fxCompleted, `{"garbage":true}`, `not json`, ``}
	for _, e := range events {
		tr1 := newResponsesStreamTranslator()
		tr2 := newResponsesStreamTranslator()
		got := tr1.consumePayload([]byte(e))
		want := tr2.consume(responsesEventType([]byte(e)), []byte(e))
		if !bytes.Equal(got, want) {
			t.Fatalf("event %q:\n consumePayload=%q\n legacy      =%q", e, got, want)
		}
	}
}

// scanKeyNeedlesOracle is the pre-optimization per-quote walk, kept as the
// test oracle: it tests every quote in the event. The production walk skips
// string interiors; it must agree on every shape the oracle sees.
func scanKeyNeedlesOracle(raw []byte) (hasError, hasUsage, hasToolCalls, hasTokens, hasMessage bool) {
	for i := 0; i < len(raw); {
		j := bytes.IndexByte(raw[i:], '"')
		if j < 0 {
			return
		}
		i += j
		if i+1 < len(raw) {
			switch raw[i+1] {
			case 'e':
				if !hasError {
					if bytes.HasPrefix(raw[i:], needleError) {
						if needleIsJSONKey(raw[i+len(needleError):]) {
							hasError = true
						}
					} else if escapedNeedle(raw, i) && bytes.HasPrefix(raw[i+1:], needleErrorEsc) {
						hasError = true
					}
				}
			case 'u':
				if !hasUsage {
					if bytes.HasPrefix(raw[i:], needleUsage) {
						if needleIsJSONKey(raw[i+len(needleUsage):]) {
							hasUsage = true
						}
					} else if escapedNeedle(raw, i) && bytes.HasPrefix(raw[i+1:], needleUsageEsc) {
						hasUsage = true
					}
				}
			case 't':
				if !hasToolCalls {
					if bytes.HasPrefix(raw[i:], needleToolCalls) {
						if needleIsJSONKey(raw[i+len(needleToolCalls):]) {
							hasToolCalls = true
						}
					} else if escapedNeedle(raw, i) && bytes.HasPrefix(raw[i+1:], needleToolCallsEsc) {
						hasToolCalls = true
					}
				}
			case 'c':
				if !hasTokens {
					if bytes.HasPrefix(raw[i:], needleContent) {
						if needleIsJSONKey(raw[i+len(needleContent):]) {
							hasTokens = true
						}
					}
				}
			case 'm':
				if !hasMessage {
					if bytes.HasPrefix(raw[i:], needleMessage) {
						if needleIsJSONKey(raw[i+len(needleMessage):]) {
							hasMessage = true
						}
					}
				}
			case 'r':
				if !hasTokens {
					switch {
					case bytes.HasPrefix(raw[i:], needleReasoning):
						if needleIsJSONKey(raw[i+len(needleReasoning):]) {
							hasTokens = true
						}
					case bytes.HasPrefix(raw[i:], needleReasoningContent):
						if needleIsJSONKey(raw[i+len(needleReasoningContent):]) {
							hasTokens = true
						}
					case bytes.HasPrefix(raw[i:], needleReasoningText):
						if needleIsJSONKey(raw[i+len(needleReasoningText):]) {
							hasTokens = true
						}
					}
				}
			}
		}
		if hasError && hasUsage && hasToolCalls && hasTokens && hasMessage {
			return
		}
		i++
	}
	return
}

func TestScanKeyNeedlesMatchesPerQuoteOracle(t *testing.T) {
	cases := []string{
		`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"content":"The quick brown fox"}}]}`,
		`data: {"id":"\"error\" is quoted text"}`,
		`data: {"id":"error"}`,
		`data: {"a": "error", "b": "usage"}`, // whitespace before keys
		`data: {"choices":[{"delta":{"content":"he said \"usage\" loudly"}}]}`,
		`data: {"choices":[{"delta":{"tool_calls":[{"index":0}]}}]}`,
		`data: {"choices":[{"delta":{"reasoning_content":"thinking \"tool_calls\" hard"}}]}`,
		`data: {"id":"x","choices":[]}`,
		`data: {"error":{"message":"boom \"usage\" now"}}`,
		`data: {"choices":[{"delta":{"role":"assistant","content":""}}]}`,
		`data: {"strings":["alpha","beta","error","usage"]}`,
		`data: {"nested":{"deep":{"content":"word "}},"usage":{}}`,
		``,
		`data: [DONE]`,
		`{"error":null}`,
		`data: {"content": " spaced value "}`,
		`data: {"id":"a\"b","usage":{"x":1}}`, // escaped quote mid-string, then a real key
		`data: {"message":"flat failure"}`,
		`data: {"id":"message"}`,
		`data: {"choices":[{"delta":{"content":"say \"message\" loudly"}}]}`,
		`{"mess\u0061ge":"x"}`,
	}
	for _, raw := range cases {
		gotE, gotU, gotT, gotTok, gotM := scanKeyNeedles([]byte(raw))
		wantE, wantU, wantT, wantTok, wantM := scanKeyNeedlesOracle([]byte(raw))
		if gotE != wantE || gotU != wantU || gotT != wantT || gotTok != wantTok || gotM != wantM {
			t.Errorf("scanKeyNeedles(%q) = (%v,%v,%v,%v,%v), oracle (%v,%v,%v,%v,%v)",
				raw, gotE, gotU, gotT, gotTok, gotM, wantE, wantU, wantT, wantTok, wantM)
		}
		// The lite walk (wantMessage=false) drops "message" from the early
		// exit only: the four flags the chat callers consume are identical.
		lE, lU, lT, lTok, _ := scanKeyNeedlesWant([]byte(raw), false)
		if lE != wantE || lU != wantU || lT != wantT || lTok != wantTok {
			t.Errorf("scanKeyNeedlesWant(%q,false) = (%v,%v,%v,%v), oracle (%v,%v,%v,%v)",
				raw, lE, lU, lT, lTok, wantE, wantU, wantT, wantTok)
		}
	}
}

// TestIndexQuoteSWARMatchesIndexByte pins the word finder (and its
// TrailingZeros lane resolution) to bytes.IndexByte at every quote
// offset, including multi-hit words and quote-free inputs.
func TestIndexQuoteSWARMatchesIndexByte(t *testing.T) {
	for n := 0; n < 40; n++ {
		for pos := -1; pos < n; pos++ {
			b := []byte(strings.Repeat("abcdefgh", 5))
			if pos >= 0 {
				b[pos] = '"'
			}
			if got, want := indexQuoteSWAR(b), bytes.IndexByte(b, '"'); got != want {
				t.Fatalf("len=%d pos=%d: got %d, want %d", len(b), pos, got, want)
			}
		}
	}
	b := []byte(`abcdefgh"ijk"lmnop"`)
	if got, want := indexQuoteSWAR(b), bytes.IndexByte(b, '"'); got != want {
		t.Fatalf("multi-hit: got %d, want %d", got, want)
	}
}

// dribbleReader returns (0, nil) a fixed number of times before delivering
// its byte, then EOF. firstByteReader must neither release early nor spawn
// a goroutine per attempt.
type dribbleReader struct {
	empty int
	done  bool
}

func (d *dribbleReader) Read(p []byte) (int, error) {
	if d.empty > 0 {
		d.empty--
		return 0, nil
	}
	if !d.done {
		d.done = true
		if len(p) > 0 {
			p[0] = 'x'
			return 1, nil
		}
		return 0, nil
	}
	return 0, io.EOF
}

func (d *dribbleReader) Close() error { return nil }

func TestFirstByteReaderDribbleNoPerReadGoroutine(t *testing.T) {
	before := runtime.NumGoroutine()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := &firstByteReader{r: &dribbleReader{empty: 50}, firstCtx: ctx}
	buf := make([]byte, 4)
	for i := 0; i < 50; i++ {
		n, err := f.Read(buf)
		if n != 0 || err != nil {
			t.Fatalf("read %d = (%d,%v), want (0,nil) dribble-passthrough", i, n, err)
		}
	}
	n, err := f.Read(buf)
	if n != 1 || err != nil {
		t.Fatalf("first-byte read = (%d,%v), want (1,nil)", n, err)
	}
	// Released now: further reads go straight through, goroutine exited.
	n, err = f.Read(buf)
	if n != 0 || err != io.EOF {
		t.Fatalf("post-release read = (%d,%v), want (0,EOF)", n, err)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && runtime.NumGoroutine() > before+1 {
		time.Sleep(10 * time.Millisecond)
	}
	if after := runtime.NumGoroutine(); after > before+1 {
		t.Errorf("firstByteReader goroutines leaked: before=%d after=%d", before, after)
	}
}

// scanTopLevelMember skipped full string validation for values to keep
// per-attempt ReplaceModelName off the triple-pass scan. It must still agree
// with scanJSONObject + findJSONMember on every well-formed body (including
// duplicates and escapes) and on every structural error.
func TestScanTopLevelMemberMatchesFullScanOracle(t *testing.T) {
	corpus := []string{
		`{"model":"smart","messages":[{"role":"user","content":"hi \"}\" ] \\\" \\\\\""}]}`,
		`{"messages":[{"role":"user","content":"a"}],"model":"fast"}`,
		`{"model":"a","other":1,"model":"b"}`,
		`{"m\u006fdel":"escaped-key","messages":[]}`,
		`{"messages":[{"role":"user","content":"no model"}]}`,
		`{}`,
		`{"model":123,"stream":true}`,
		`{"model":"smart"} trailing`,
		`{"model":"smart",}`,
		`{"model":}`,
		`{"model":"unterminated}`,
		`[]`,
		`not json`,
	}
	for _, s := range corpus {
		b := []byte(s)
		obj, wantOK := scanJSONObject(b)
		var wantSpan jsonSpan
		var wantFound bool
		if wantOK {
			wantSpan, wantFound = findJSONMember(obj, "model")
		}
		gotSpan, gotEnd, gotFound, gotOK := scanTopLevelMember(b, "model")
		if gotOK != wantOK {
			t.Errorf("%q: ok=%v, want %v", s, gotOK, wantOK)
			continue
		}
		if !wantOK {
			continue
		}
		if gotEnd != obj.End || gotFound != wantFound {
			t.Errorf("%q: (end=%d,found=%v), want (%d,%v)", s, gotEnd, gotFound, obj.End, wantFound)
			continue
		}
		if wantFound && (gotSpan.Start != wantSpan.Start || gotSpan.End != wantSpan.End) {
			t.Errorf("%q: span=[%d:%d], want [%d:%d]", s, gotSpan.Start, gotSpan.End, wantSpan.Start, wantSpan.End)
		}
	}
}

// doWithStaleRetry pins the pooled body across the retry window because the
// Transport closes it inside writeLoop, possibly before client.Do returns:
// recycling then would let a concurrent request overwrite the bytes before
// GetBody replays them. The pin must hold the buffer out of the pool until
// unpin, GetBody must replay the original bytes while pinned, and an
// unpinned double Close must recycle exactly once.
func TestPooledRequestBodyLifecycleAndRetrySnapshot(t *testing.T) {
	orig := []byte(`{"model":"m1","messages":[]}`)
	buf := append([]byte(nil), orig...)
	body := newPooledRequestBody(buf)
	getBody := pooledGetBody(buf)

	// Retry window open: Transport.Close fires, buffer must stay out of pool.
	body.pin()
	got, err := io.ReadAll(body)
	if err != nil || !bytes.Equal(got, orig) {
		t.Fatalf("primary read = (%q,%v), want %q", got, err, orig)
	}
	if err := body.Close(); err != nil {
		t.Fatalf("close while pinned: %v", err)
	}
	replay, err := getBody()
	if err != nil {
		t.Fatalf("GetBody: %v", err)
	}
	replayed, err := io.ReadAll(replay)
	if err != nil || !bytes.Equal(replayed, orig) {
		t.Fatalf("replay = (%q,%v), want %q", replayed, err, orig)
	}
	// Window closes: buffer returns to the pool exactly once.
	body.unpin()
	body.unpin()
	got2 := requestBodyBufPool.Get().(*[]byte)
	if cap(*got2) < len(orig) {
		t.Fatalf("pooled buffer capacity = %d, want >= %d (recycled buffer lost)", cap(*got2), len(orig))
	}
	requestBodyBufPool.Put(got2)

	// Unpinned path: Close recycles immediately; a second Close is a no-op.
	b2 := newPooledRequestBody(append([]byte(nil), orig...))
	if err := b2.Close(); err != nil {
		t.Fatalf("close: %v", err)
	}
	if err := b2.Close(); err != nil {
		t.Fatalf("second close: %v", err)
	}
}

// RecordLatency / AvgLatency / MaxLatency were split onto their own mutex so
// per-attempt bookkeeping stops serialising router selections; concurrent
// readers, writers, and config sweeps must stay race-free.
type failingReader struct{}

// httptest.NewRequest needs an io.Reader; failingReader also serves as the
// error-path body.
func (failingReader) Read(p []byte) (int, error) { return 0, io.ErrUnexpectedEOF }
func (failingReader) Close() error               { return nil }

// resetReader serves the same bytes on every pass with zero allocation, so
// the pooled-read test measures the pool, not its harness.
type resetReader struct {
	data []byte
	off  int
}

func (r *resetReader) Read(p []byte) (int, error) {
	if r.off >= len(r.data) {
		return 0, io.EOF
	}
	n := copy(p, r.data[r.off:])
	r.off += n
	return n, nil
}
func (r *resetReader) Close() error { return nil }
func (r *resetReader) reset()       { r.off = 0 }

// TestReadRequestBodyPooledReusesBuffer pins the pooled read path: after the
// release, repeated reads of the same body allocate ~nothing (the buffer is
// recycled, not re-malloced), and a read error still returns the buffer to
// the pool instead of losing it. sync.Pool may drop entries at any GC, so
// reuse is asserted by allocation delta with the GC held still, never by
// pointer identity.
func TestReadRequestBodyPooledReusesBuffer(t *testing.T) {
	// Allocation accounting needs a self-calibration: under -race the
	// instrumented sync.Pool Get/Put alone allocates more than one body
	// per round trip, which would drown the reuse signal. Measure the
	// bare pool overhead first; if it exceeds a body, skip the alloc
	// assertions (content, idempotence and the error path still run).
	runtime.LockOSThread()
	defer runtime.UnlockOSThread()
	payload := []byte(strings.Repeat("p", 5000))
	oldGC := debug.SetGCPercent(-1)
	defer debug.SetGCPercent(oldGC)

	rr := &resetReader{data: payload}
	req := &http.Request{Body: rr, ContentLength: int64(len(payload))}
	const runs = 20
	readOnce := func() {
		rr.reset()
		b, rel, err := readRequestBodyPooled(req)
		if err != nil {
			t.Fatalf("readRequestBodyPooled: %v", err)
		}
		if !bytes.Equal(b, payload) {
			t.Fatalf("read %d bytes, want %d", len(b), len(payload))
		}
		rel()
		rel() // idempotent: a double release must not double-put the buffer
	}
	// Warm the pool, then measure: steady-state reads must not reallocate
	// the body. The unpooled readRequestBody on the same bytes is the
	// control: pooled must allocate strictly less than unpooled (a ratio,
	// not an absolute, because -race instrumentation inflates both).
	for i := 0; i < 5; i++ {
		readOnce()
	}
	measure := func(fn func()) uint64 {
		var before runtime.MemStats
		runtime.ReadMemStats(&before)
		for i := 0; i < runs; i++ {
			fn()
		}
		var after runtime.MemStats
		runtime.ReadMemStats(&after)
		return after.TotalAlloc - before.TotalAlloc
	}
	// Self-calibration: bare pool Get/Put per round trip. If that alone
	// exceeds one body per read (the -race signature), the comparison
	// below cannot see reuse; skip it rather than fail spuriously.
	poolOverhead := measure(func() {
		bp := requestBodyBufPool.Get().(*[]byte)
		requestBodyBufPool.Put(bp)
	})
	pooledDelta := measure(readOnce)
	unpooledDelta := measure(func() {
		rr.reset()
		b, err := readRequestBody(req)
		if err != nil {
			t.Fatalf("readRequestBody: %v", err)
		}
		if !bytes.Equal(b, payload) {
			t.Fatalf("read %d bytes, want %d", len(b), len(payload))
		}
	})
	allocMeaningful := poolOverhead < unpooledDelta
	if allocMeaningful && pooledDelta >= unpooledDelta {
		t.Errorf("pooled reads allocated %d bytes vs unpooled %d: buffer not recycled", pooledDelta, unpooledDelta)
	}

	// Read error: pool must not lose the buffer to the error path.
	failReq := &http.Request{Body: failingReader{}, ContentLength: 100}
	b, rel, err := readRequestBodyPooled(failReq)
	if err == nil || b != nil {
		t.Fatalf("failing read: got (%v, %v), want (nil, error)", b, err)
	}
	rel() // no-op on the error path; must not panic
	if allocMeaningful {
		if pooledDelta2 := measure(readOnce); pooledDelta2 >= unpooledDelta {
			t.Errorf("reads after error allocated %d bytes (control %d): pool lost the buffer", pooledDelta2, unpooledDelta)
		}
	}
}

// TestReadRequestBodyPooledChunked covers the unknown-length path: io.ReadAll
// semantics with a no-op release.
func TestReadRequestBodyPooledChunked(t *testing.T) {
	payload := "chunked body, no declared length"
	req := httptest.NewRequest(http.MethodPost, "/", io.NopCloser(strings.NewReader(payload)))
	req.ContentLength = -1
	b, rel, err := readRequestBodyPooled(req)
	if err != nil {
		t.Fatalf("readRequestBodyPooled: %v", err)
	}
	if string(b) != payload {
		t.Fatalf("read %q, want %q", b, payload)
	}
	rel()
}

func TestRouterLatencyLockRaceFree(t *testing.T) {
	cfg := &Config{
		Providers: map[string]ProviderConfig{"a": {URL: "https://example.invalid"}},
		Models:    map[string]ModelConfig{"work": {Chain: []ModelEndpoint{{Provider: "a", Model: "m1"}}}},
	}
	r := NewRouter(cfg, "")
	defer r.Close()
	ep := ModelEndpoint{Provider: "a", Model: "m1"}

	var wg sync.WaitGroup
	for g := 0; g < 6; g++ {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			for i := 0; i < 200; i++ {
				r.RecordLatency(ep, time.Duration(i+1)*time.Millisecond)
				_ = r.AvgLatency(ep)
				_ = r.MaxLatency(ep)
				if i%40 == 0 && id == 0 {
					r.cleanupStaleEntries()
				}
			}
		}(g)
	}
	wg.Wait()
	// Post-condition (the suite checker requires a reportable path): the
	// lock split must not lose or corrupt samples -- a final known sample
	// is visible to both readers.
	r.RecordLatency(ep, 42*time.Millisecond)
	if avg := r.AvgLatency(ep); avg <= 0 {
		t.Errorf("AvgLatency after concurrent records = %v, want > 0", avg)
	}
	if max := r.MaxLatency(ep); max < 42*time.Millisecond {
		t.Errorf("MaxLatency = %v, want >= the 42ms sample just recorded", max)
	}
}

// TestParseToolSchemasScannedEquivalence pins the span-scoped schema parse
// against the whole-body parse it replaces: identical sets on tools
// arrays (typed, untyped, multi, anyOf), nil on absent tools, a prose
// mention of the field, a null array, and a member after a long
// conversation. The one deliberate divergence is a JSON-escaped key
// ("tool\u0073"): the scan decodes member names, which is the correct
// reading of the same bytes.
func TestParseToolSchemasScannedEquivalence(t *testing.T) {
	longMsg := strings.Repeat("word ", 200)
	cases := map[string][]byte{
		"typed": []byte(`{"model":"work","messages":[{"role":"user","content":"hi"}],` +
			`"tools":[{"type":"function","function":{"name":"f","parameters":{"properties":{"a":{"type":"integer"},"b":{"type":["string","null"]}}}}}]}`),
		"untyped": []byte(`{"model":"work","messages":[{"role":"user","content":"hi"}],` +
			`"tools":[{"type":"function","function":{"name":"f","parameters":{"properties":{"a":{"type":"string"}}}}}]}`),
		"no props": []byte(`{"model":"work","messages":[{"role":"user","content":"hi"}],` +
			`"tools":[{"type":"function","function":{"name":"f"}}]}`),
		"multi": []byte(`{"model":"work","messages":[{"role":"user","content":"hi"}],` +
			`"tools":[{"type":"function","function":{"name":"f1","parameters":{"properties":{"a":{"type":"boolean"}}}}},` +
			`{"type":"function","function":{"name":"f2","parameters":{"properties":{"b":{"type":"number"}}}}}]}`),
		"anyof": []byte(`{"model":"work","messages":[{"role":"user","content":"hi"}],` +
			`"tools":[{"type":"function","function":{"name":"f","parameters":{"properties":{"a":{"anyOf":[{"type":"null"},{"type":"integer"}]}}}}}]}`),
		"null tools":  []byte(`{"model":"work","messages":[{"role":"user","content":"hi"}],"tools":null}`),
		"empty tools": []byte(`{"model":"work","messages":[{"role":"user","content":"hi"}],"tools":[]}`),
		"prose mention": []byte(`{"model":"work","messages":[{"role":"user","content":` +
			`"the tools array and "tools" appear in prose only"}]}`),
		"absent": []byte(`{"model":"work","messages":[{"role":"user","content":"` + longMsg + `"}]}`),
		"after long": []byte(`{"model":"work","messages":[{"role":"user","content":"` + longMsg + `"}],` +
			`"tools":[{"type":"function","function":{"name":"f","parameters":{"properties":{"a":{"type":"integer"}}}}}]}`),
		"no messages": []byte(`{"model":"work",` +
			`"tools":[{"type":"function","function":{"name":"f","parameters":{"properties":{"a":{"type":"integer"}}}}}]}`),
	}
	for name, body := range cases {
		bs := scanRequestBody(body)
		want := parseToolSchemas(body)
		got := parseToolSchemasScanned(body, bs)
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("%s: scanned %v != whole-body %v", name, got, want)
		}
		// A nil/unusable scan falls back to the whole-body parse.
		if loose := parseToolSchemasScanned(body, nil); fmt.Sprint(loose) != fmt.Sprint(want) {
			t.Errorf("%s: nil-scan %v != whole-body %v", name, loose, want)
		}
		if bs2 := scanRequestBody(body); fmt.Sprint(parseToolSchemasScanned(body, bs2)) != fmt.Sprint(want) {
			t.Errorf("%s: second scan disagrees", name)
		}
	}
}

// TestParseToolSchemasScannedBodyVersion pins scan discipline: the span is
// only valid for the bytes it was built from, so a scan of another body
// answers through the span guard, never garbage.
func TestParseToolSchemasScannedBodyVersion(t *testing.T) {
	withTools := []byte(`{"model":"work","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"f","parameters":{"properties":{"a":{"type":"integer"}}}}}]}`)
	noTools := []byte(`{"model":"work","messages":[{"role":"user","content":"hi"}]}`)
	bs := scanRequestBody(noTools)
	if got := parseToolSchemasScanned(withTools, bs); got != nil {
		t.Errorf("stale scan (built from a tools-free body) returned %v, want nil", got)
	}
	bs2 := scanRequestBody(withTools)
	if got := parseToolSchemasScanned(noTools, bs2); got != nil {
		t.Errorf("stale scan (built from a tools body) returned %v on a tools-free body, want nil", got)
	}
}

// TestToolSchemaSetFromSpanParity pins the span resolution against the
// decoder oracle (parseToolSchemas) over the shapes the decoder accepted:
// bare-string and array types, uppercase/whitespace normalization,
// anyOf/oneOf/allOf nesting, $ref, null-only declarations, duplicate
// members at every level, escaped member names, and the decline shapes
// that must fall back to the decoder and still agree.
func TestToolSchemaSetFromSpanParity(t *testing.T) {
	wrap := func(tools string) []byte {
		return []byte(`{"model":"work","messages":[{"role":"user","content":"hi"}],"tools":` + tools + `}`)
	}
	tool := func(fn string) string {
		return `[{"type":"function","function":` + fn + `}]`
	}
	fn := func(name, props string) string {
		return `{"name":"` + name + `","parameters":{"type":"object","properties":{` + props + `}}}`
	}
	cases := map[string][]byte{
		"bare string type":     wrap(tool(fn("f", `"a":"integer"`))),
		"type object":          wrap(tool(fn("f", `"a":{"type":"integer"}`))),
		"uppercase type":       wrap(tool(fn("f", `"a":{"type":"INTEGER"}`))),
		"padded type":          wrap(tool(fn("f", `"a":{"type":" Integer "}`))),
		"type array first":     wrap(tool(fn("f", `"a":{"type":["integer","null"]}`))),
		"type array nulls":     wrap(tool(fn("f", `"a":{"type":["null","number"]}`))),
		"type array only null": wrap(tool(fn("f", `"a":{"type":["null"]}`))),
		"null type":            wrap(tool(fn("f", `"a":{"type":"null"}`))),
		"empty type":           wrap(tool(fn("f", `"a":{"type":""}`))),
		"anyof null first":     wrap(tool(fn("f", `"a":{"anyOf":[{"type":"null"},{"type":"integer"}]}`))),
		"oneof":                wrap(tool(fn("f", `"a":{"oneOf":[{"type":"boolean"}]}`))),
		"allof":                wrap(tool(fn("f", `"a":{"allOf":[{"anyOf":[{"type":"number"}]}]}`))),
		"anyof empty":          wrap(tool(fn("f", `"a":{"anyOf":[]}`))),
		"ref":                  wrap(tool(fn("f", `"a":{"$ref":"#/defs/Thing"}`))),
		"ref empty":            wrap(tool(fn("f", `"a":{"$ref":""}`))),
		"no type no ref":       wrap(tool(fn("f", `"a":{"description":"x"}`))),
		"numeric schema":       wrap(tool(fn("f", `"a":42`))),
		"bool schema":          wrap(tool(fn("f", `"a":true`))),
		"null schema":          wrap(tool(fn("f", `"a":null`))),
		"array schema strings": wrap(tool(fn("f", `"a":["integer","null"]`))),
		"dup type last":        wrap(tool(fn("f", `"a":{"type":"string","type":"integer"}`))),
		"dup prop last":        wrap(tool(fn("f", `"a":{"type":"string"},"a":{"type":"integer"}`))),
		"dup tool name": wrap(`[{"type":"function","function":{"name":"f","parameters":{"properties":{"a":{"type":"string"}}}}},` +
			`{"type":"function","function":{"name":"f","parameters":{"properties":{"a":{"type":"integer"}}}}}]`),
		"escaped keys":               []byte(`{"model":"work","messages":[],"tools":[{"type":"function","function":{"name":"f","parameters":{"properties":{"a":{"ty\u0070e":"integer"}}}}}]}`),
		"escaped name":               wrap(`[{"type":"function","function":{"name":"get\u005fweather","parameters":{"properties":{"a":{"type":"integer"}}}}}]`),
		"no function":                wrap(`[{"type":"function"}]`),
		"empty name":                 wrap(`[{"type":"function","function":{"name":"","parameters":{"properties":{"a":{"type":"integer"}}}}}]`),
		"params not object":          wrap(`[{"type":"function","function":{"name":"f","parameters":[]}}]`),
		"props not object":           wrap(`[{"type":"function","function":{"name":"f","parameters":{"properties":[]}}}]`),
		"decline non-array tools":    wrap(`{"name":"f"}`),
		"decline string tools":       wrap(`"tools"`),
		"decline numeric tools":      wrap(`42`),
		"decline non-object element": wrap(`[42,{"type":"function","function":{"name":"f","parameters":{"properties":{"a":{"type":"integer"}}}}}]`),
		"decline non-string name":    wrap(`[{"type":"function","function":{"name":42,"parameters":{"properties":{"a":{"type":"integer"}}}}}]`),
		"decline dup function":       wrap(`[{"type":"function","function":{"name":"g","parameters":{"properties":{"a":{"type":"string"}}}}},{"type":"function","function":{"name":"f","parameters":{"properties":{"a":{"type":"integer"}}}}}]`),
		"decline array non-string":   wrap(tool(fn("f", `"a":{"type":[42,"integer"]}`))),
		"decline ref non-string":     wrap(tool(fn("f", `"a":{"$ref":42}`))),
		"decline anyof non-array":    wrap(tool(fn("f", `"a":{"anyOf":{"type":"integer"}}`))),
		"decline anyof bad member":   wrap(tool(fn("f", `"a":{"anyOf":[{"type":42}]}`))),
		"decline escaped bad key":    []byte("{\"model\":\"work\",\"messages\":[],\"tools\":[{\"type\":\"function\",\"function\":{\"name\":\"f\",\"parameters\":{\"properties\":{\"a\":{\"type\":\"integer\",\"\\z\":1}}}}}]"),
	}
	for name, body := range cases {
		bs := scanRequestBody(body)
		var want *toolSchemaSet
		if bs != nil && bs.ok {
			if span, found := findJSONMember(bs.obj, "tools"); found {
				if set, ok := toolSchemaSetFromSpan(body, span); ok {
					want = set
				}
			}
		}
		if want == nil && bs != nil && bs.ok {
			// Span resolution declined or found no types: the scanned
			// entry point must agree with the whole-body oracle either way.
			want = parseToolSchemas(body)
		}
		got := parseToolSchemasScanned(body, bs)
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("%s: scanned %v != oracle %v (body %s)", name, got, want, body)
		}
		if got2 := parseToolSchemasScanned(body, scanRequestBody(body)); fmt.Sprint(got2) != fmt.Sprint(got) {
			t.Errorf("%s: rescanned %v != scanned %v", name, got2, got)
		}
	}
}

// TestPayloadMarkupPossibleGate pins the scrubber fast-gate: ordinary HTML/
// generics code must not force a decode, while complete vocabulary markers
// and cross-chunk fragments must.
func TestPayloadMarkupPossibleGate(t *testing.T) {
	cases := []struct {
		name string
		body string
		want bool
	}{
		{"plain prose", "hello world", false},
		{"html tags", "<div>hello</div>", false},
		{"generics", "vec<Vec<T>>::new()", false},
		{"comparison", "if a < b && c > d {}", false},
		{"tool_call open", "x<tool_call>y", true},
		{"function open", "<function=read>", true},
		{"invoke bare", "<invoke>", true},
		{"parameter closer", "</parameter>", true},
		{"tool_call closer", "</tool_call>", true},
		{"fragment only", "<tool_", true},
	}
	for _, c := range cases {
		if got := payloadMarkupPossible([]byte(c.body), false); got != c.want {
			t.Errorf("%s: payloadMarkupPossible(%q) = %v, want %v", c.name, c.body, got, c.want)
		}
	}
	if !payloadMarkupPossible([]byte("call>y"), true) {
		t.Error("held fragment continuation must be possible")
	}
}

// TestScrubMarkupBodySkipsPlainAngleBrackets pins the completion gate: a
// body with '<' but no vocabulary marker is returned untouched (same slice),
// and a body with a marker still rescues its call.
func TestScrubMarkupBodySkipsPlainAngleBrackets(t *testing.T) {
	plain := []byte(`{"choices":[{"message":{"content":"<div>if (a < b) { x = a >> 2; }</div>"}}]}`)
	got, calls := ScrubMarkupBody(plain)
	if len(calls) != 0 || !bytes.Equal(got, plain) {
		t.Errorf("plain body changed: calls=%d equal=%v", len(calls), bytes.Equal(got, plain))
	}

	marked := []byte(`{"choices":[{"message":{"content":"<tool_call><function=read><parameter=path>/etc/hostname</parameter></function></tool_call>"}}]}`)
	got, calls = ScrubMarkupBody(marked)
	if len(calls) != 1 || calls[0].Name != "read" {
		t.Fatalf("marker body: calls=%+v", calls)
	}
	if bytes.Contains(got, []byte("<tool_call>")) {
		t.Errorf("marker body still leaks markup: %s", got)
	}
}

// TestScrubMarkupChunkHeldFragment pins the chunk gate: a marker split
// across chunks still decodes through the held-fragment override.
func TestScrubMarkupChunkHeldFragment(t *testing.T) {
	st := newMarkupStreamState()
	first := []byte(`{"choices":[{"delta":{"content":"pre <tool_"}}]}`)
	if _, calls := scrubMarkupChunk(st, first); len(calls) != 0 {
		t.Fatalf("first chunk calls=%+v", calls)
	}
	if !st.holdsFragment() {
		t.Fatal("fragment was not held after first chunk")
	}
	second := []byte(`{"choices":[{"delta":{"content":"call><function=read><parameter=path>/etc/hostname</parameter></function></tool_call>post"}}]}`)
	cleaned, calls := scrubMarkupChunk(st, second)
	if len(calls) != 1 || calls[0].Name != "read" {
		t.Fatalf("second chunk calls=%+v cleaned=%s", calls, cleaned)
	}
	if bytes.Contains(cleaned, []byte("<tool_call>")) || bytes.Contains(cleaned, []byte("<tool_")) {
		t.Errorf("second chunk still leaks markup: %s", cleaned)
	}
}

// TestStep5PayloadPossibleGate pins the step5 fast-gate.
func TestStep5PayloadPossibleGate(t *testing.T) {
	cases := []struct {
		name string
		body string
		want bool
	}{
		{"plain", "hello <b>world</b>", false},
		{"think", "<think>reasoning</think>", true},
		{"tool_call", "<tool_call>", true},
		{"function attr", "<function=read>", true},
		{"parameter attr", "<parameter=path>", true},
		{"closer only", "</tool_call>", true},
	}
	for _, c := range cases {
		if got := step5PayloadPossible([]byte(c.body), false); got != c.want {
			t.Errorf("%s: step5PayloadPossible(%q) = %v, want %v", c.name, c.body, got, c.want)
		}
	}
	if !step5PayloadPossible(nil, true) {
		t.Error("held step5 state must be possible")
	}
}

// TestCCBodyModelSpanRead pins the span-scoped model read against the
// whole-body decode it replaced, on the shapes a long conversation and an
// escaped key actually produce.
func TestCCBodyModelSpanRead(t *testing.T) {
	long := strings.Repeat("the quick brown fox jumps over the lazy dog ", 400)
	cases := map[string]string{
		"plain":      `{"model":"m","messages":[]}`,
		"escaped":    `{"mod\u0065l":"m2","messages":[]}`,
		"absent":     `{"messages":[]}`,
		"empty":      `{"model":"","messages":[]}`,
		"nonstring":  `{"model":5,"messages":[]}`,
		"null":       `{"model":null,"messages":[]}`,
		"after long": `{"messages":[{"role":"user","content":"` + long + `"}],"model":"late"}`,
		"unicode":    `{"model":"a\"b\\c","messages":[]}`,
		"space":      "\r\n\t { \"model\" : \"spaced\" } ",
		"broken":     `{"model":"x","messages":[`,
	}
	for name, body := range cases {
		want := func() string {
			var partial struct {
				Model string `json:"model"`
			}
			if err := json.Unmarshal([]byte(body), &partial); err == nil && partial.Model != "" {
				return partial.Model
			}
			return "fallback"
		}()
		if got := ccBodyModel([]byte(body), "fallback"); got != want {
			t.Errorf("%s: ccBodyModel = %q, want %q", name, got, want)
		}
	}
}

// TestOpencodeGateMessagesFastPath pins that needSystem is decided by the
// first message alone, so the common gate-satisfied body pays one walk
// instead of materializing every message span of a long conversation.
func TestOpencodeGateMessagesFastPath(t *testing.T) {
	// The toolset is required for the gate's own fast path to be reachable;
	// opencodeCLIToolsBytes is populated by opencodeCLIToolset's sync.Once.
	if len(opencodeCLIToolset()) == 0 || len(opencodeCLIToolsBytes) == 0 {
		t.Fatal("official toolset unavailable")
	}
	filler := strings.Repeat(`{"role":"user","content":"`+strings.Repeat("x", 900)+`"},`, 300)
	satisfied := []byte(`{"model":"m","stream":true,"stream_options":{"include_usage":true},` +
		`"tools":` + string(opencodeCLIToolsBytes) +
		`,"messages":[` + string(opencodeCLISystemMessage()) + `,` + filler +
		`{"role":"user","content":"tail"}]}`)
	if got := opencodeGateBody(satisfied); !bytes.Equal(got, satisfied) {
		t.Fatalf("a gate-satisfied body was rewritten:\ngot:  %s\nwant: %s", got, satisfied)
	}

	// The same body without the official system message must still be
	// rewritten, and every client message must survive.
	prose := bytes.Replace(satisfied, opencodeCLISystemMessage(),
		[]byte(`{"role":"system","content":"be terse"}`), 1)
	got := opencodeGateBody(prose)
	if bytes.Equal(got, prose) {
		t.Fatal("a body missing the official system message was not rewritten")
	}
	if want := strings.Count(string(prose), `"role"`); strings.Count(string(got), `"role"`) != want+1 {
		t.Errorf("rewrite changed the message count: got %d roles, want %d",
			strings.Count(string(got), `"role"`), want+1)
	}
	if want := strings.Count(string(prose), `"content"`); strings.Count(string(got), `"content"`) != want+1 {
		t.Errorf("rewrite dropped content fields: got %d, want %d",
			strings.Count(string(got), `"content"`), want+1)
	}
}

// TestCCEnvelopePreparedEquivalence pins the Round 19 split: assembling
// an envelope from parts prepared once (ccPrepareEnvelope +
// ccAssembleEnvelope) must produce byte-identical output to the
// one-shot ccBuildEnvelope for every attempt shape -- different
// endpoint models, different API keys (the session id derives from
// params + apiKey), the model-less fallback, and the tool_choice
// variants that mutate the tools array. The assembled date/config
// fields come from ccNewDeviceProfile + the wall clock, which are
// stable within a test run but could in principle straddle midnight;
// the comparison therefore normalizes only the date value, since
// everything else the split touches is deterministic.
func TestCCEnvelopePreparedEquivalence(t *testing.T) {
	bodies := map[string][]byte{
		"tools+toolchoice": []byte(`{"model":"work","messages":[` +
			`{"role":"system","content":"You are terse."},` +
			`{"role":"user","content":"weather in Oslo?"},` +
			`{"role":"assistant","content":"checking"},` +
			`{"role":"tool","tool_call_id":"c1","content":"sunny"}` +
			`],"max_tokens":64,"temperature":0.5,"tool_choice":"auto",` +
			`"tools":[{"type":"function","function":{"name":"get_weather","description":"w","parameters":{"type":"object","properties":{"city":{"type":"string"}}}}}]}`),
		"toolchoice-none": []byte(`{"model":"work","messages":[{"role":"user","content":"hi"}],` +
			`"tool_choice":"none","tools":[{"name":"f","input_schema":{"type":"object"}}]}`),
		"no-model":           []byte(`{"messages":[{"role":"user","content":"hi"}]}`),
		"large-conversation": largeChatBody(),
	}
	type attempt struct{ model, key string }
	attempts := []attempt{
		{"deepseek/deepseek-v4-flash", ccTestAPIKey},
		{"deepseek/deepseek-v4-flash", "another-key-67890"},
		{"qwen/qwen3-coder", ccTestAPIKey},
		{"", ccTestAPIKey}, // model-less: falls back to req.Model/default
	}
	normalize := func(env []byte) string {
		// Only the date is wall-clock dependent; mask its value so a
		// midnight straddle between the two builds cannot flake.
		return ccDateRe.ReplaceAllString(string(env), `"date":"<date>"`)
	}
	for name, body := range bodies {
		parts, err := ccPrepareEnvelope(body)
		if err != nil {
			t.Fatalf("%s: prepare: %v", name, err)
		}
		for _, a := range attempts {
			want, wantSID, err := ccBuildEnvelope(body, a.model, a.key, nil)
			if err != nil {
				t.Fatalf("%s model=%q key=%q: build: %v", name, a.model, a.key, err)
			}
			got, gotSID, gotModel := ccAssembleEnvelope(parts, a.model, a.key, nil)
			if normalize(got) != normalize(want) {
				t.Errorf("%s model=%q key=%q: prepared envelope differs from one-shot:\ngot:  %s\nwant: %s",
					name, a.model, a.key, normalize(got), normalize(want))
			}
			if gotSID != wantSID {
				t.Errorf("%s model=%q key=%q: session id = %q, want %q", name, a.model, a.key, gotSID, wantSID)
			}
			// The result model must match the one-shot params.model.
			if a.model != "" && gotModel != a.model {
				t.Errorf("%s model=%q: result model = %q, want %q", name, a.model, gotModel, a.model)
			}
			if a.model != "" && !strings.Contains(string(want), `"model":"`+a.model+`"`) {
				t.Errorf("%s model=%q: one-shot envelope lost params.model", name, a.model)
			}
		}
		// Reuse across attempts must not have mutated the parts: a
		// fresh assembly for the first attempt still matches a fresh
		// one-shot build.
		again, againSID, _ := ccAssembleEnvelope(parts, attempts[0].model, attempts[0].key, nil)
		want, wantSID, _ := ccBuildEnvelope(body, attempts[0].model, attempts[0].key, nil)
		if normalize(again) != normalize(want) || againSID != wantSID {
			t.Errorf("%s: parts mutated by assembly (reuse diverged)", name)
		}
	}

	// The parts cache on the scan: first call prepares, later calls
	// return the same pointer, and a nil scan prepares uncached.
	bs := scanRequestBody(bodies["tools+toolchoice"])
	p1, err := ccPartsForBody(bodies["tools+toolchoice"], bs)
	if err != nil {
		t.Fatalf("ccPartsForBody: %v", err)
	}
	p2, err := ccPartsForBody(bodies["tools+toolchoice"], bs)
	if err != nil {
		t.Fatalf("ccPartsForBody (cached): %v", err)
	}
	if p1 != p2 {
		t.Error("ccPartsForBody did not reuse the scan-cached parts")
	}
	if _, err := ccPartsForBody(bodies["tools+toolchoice"], nil); err != nil {
		t.Errorf("ccPartsForBody with nil scan: %v", err)
	}
}

// TestCCPartsForBodyScanInvalidation pins the body-version discipline
// both stream walks rely on: parts cached on a scan describe the exact
// bytes they were prepared from, so a mid-stream replay that grows the
// body must drop the scan (bs = nil) before the next attempt. The chat
// stream walk drops it at its growth site (api.go); the Responses
// stream walk now does too (responses_api.go). With a stale scan,
// ccPartsForBody returns the ORIGINAL parts and the partial assistant
// message appended by appendAssistantMessage never reaches the next
// Command Code envelope, so the resumed answer loses the already-
// streamed prefix. The test pins both halves: the trap (stale scan
// serves pre-replay parts) and the live path (dropped scan re-prepares
// from the grown body, partial included).
func TestCCPartsForBodyScanInvalidation(t *testing.T) {
	original := []byte(`{"model":"work","messages":[{"role":"user","content":"hello"}]}`)
	bs := scanRequestBody(original)
	if bs == nil || !bs.ok {
		t.Fatal("fixture body did not scan")
	}
	parts, err := ccPartsForBody(original, bs)
	if err != nil {
		t.Fatalf("ccPartsForBody: %v", err)
	}
	if bs.ccParts != parts {
		t.Fatal("parts were not cached on the scan")
	}

	// The replay appends the partial assistant turn, exactly as the
	// stream walks do mid-failover.
	grown := appendAssistantMessage(original, "PARTIAL_PREFIX", nil, "")

	// The trap: a stale scan still describes the original bytes, so it
	// serves the pre-replay parts -- the partial is dropped. This is
	// why the walks must drop the scan at the growth site.
	got, err := ccPartsForBody(grown, bs)
	if err != nil {
		t.Fatalf("ccPartsForBody(grown, stale scan): %v", err)
	}
	if got != parts {
		t.Error("ccPartsForBody with a stale scan no longer serves the cached parts; the invalidation contract changed -- re-check the walk growth sites")
	}
	envStale, _, _ := ccAssembleEnvelope(got, "m", ccTestAPIKey, nil)
	if strings.Contains(string(envStale), "PARTIAL_PREFIX") {
		t.Error("stale-scan envelope unexpectedly carries the partial; appendAssistantMessage or the fixture changed")
	}

	// The live path: scan dropped, the next attempt re-prepares from
	// the grown body and the envelope carries the partial.
	fresh, err := ccPartsForBody(grown, nil)
	if err != nil {
		t.Fatalf("ccPartsForBody(grown, nil): %v", err)
	}
	env, _, _ := ccAssembleEnvelope(fresh, "m", ccTestAPIKey, nil)
	if !strings.Contains(string(env), "PARTIAL_PREFIX") {
		t.Errorf("re-prepared envelope lost the partial assistant message:\n%s", env)
	}
}

// TestStreamSSEContentBeforeToolCallsNotDuplicated pins the fix for a
// latent duplication on the -tool-calls path: fastChunkDelta writes the
// delta's content as it walks, then bails to the json.Unmarshal fallback
// on seeing tool_calls -- and the fallback wrote the same content again.
// A chunk whose content member precedes its tool_calls member therefore
// replayed HELLOHELLO into the fallback accumulator (and the resumed
// answer's prefix). Both memorders must accumulate exactly once.
func TestStreamSSEContentBeforeToolCallsNotDuplicated(t *testing.T) {
	for name, delta := range map[string]string{
		"content-first":   `{"role":"assistant","content":"HELLO","tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}]}`,
		"toolcalls-first": `{"role":"assistant","tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}],"content":"HELLO"}`,
	} {
		input := `data: {"id":"x","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":` + delta + `,"finish_reason":null}]}` + "\n\n" +
			`data: {"id":"x","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{},"finish_reason":"tool_calls"}]}` + "\n\n" +
			"data: [DONE]\n\n"
		p := &Proxy{}
		p.toolCalls.Store(true)
		fl := benchFlusher{}
		acc, tcs, _, err := p.streamSSE(fl, fl, strings.NewReader(input), "m", nil)
		if err != nil {
			t.Fatalf("%s: streamSSE: %v", name, err)
		}
		if acc != "HELLO" {
			t.Errorf("%s: acc = %q, want exactly %q (duplicated content)", name, acc, "HELLO")
		}
		if len(tcs) != 1 || tcs[0].Name() != "f" || tcs[0].Arguments() != "{}" {
			t.Errorf("%s: tcs = %+v, want one f/{} call", name, tcs)
		}
	}
	// And with tool-calls off the verbatim path must not duplicate either.
	input := `data: {"id":"x","object":"chat.completion.chunk","created":1,"model":"m","choices":[{"index":0,"delta":{"role":"assistant","content":"HELLO","tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}]},"finish_reason":null}]}` + "\n\n" +
		"data: [DONE]\n\n"
	p := &Proxy{}
	fl := benchFlusher{}
	acc, _, _, err := p.streamSSE(fl, fl, strings.NewReader(input), "m", nil)
	if err != nil {
		t.Fatalf("off: streamSSE: %v", err)
	}
	if acc != "HELLO" {
		t.Errorf("off: acc = %q, want exactly %q", acc, "HELLO")
	}
}

// TestStreamTCIndexSlotEquivalence pins the Round 60 slot map:
// with a map and with nil (the linear scan), the fold must land
// every delta in the same slot, in the same insertion order, with
// the same field sets -- including the rescue path for a slot
// appended directly (the patch/scrub tails) that the map never
// observed. The scan stays authoritative; the map only answers
// faster.
func TestStreamTCIndexSlotEquivalence(t *testing.T) {
	payloadFor := func(idx int, args string) []byte {
		return []byte(`{"id":"x","choices":[{"delta":{"tool_calls":[{"index":` +
			itob(idx) + `,"id":"c` + itob(idx) + `","type":"function","function":{"name":"f` +
			itob(idx) + `","arguments":"` + args + `"}}]}}]}`)
	}
	foldOne := func(m streamTCIndex) []streamToolCall {
		var acc strings.Builder
		var tcs []streamToolCall
		var fold fastChunkFold
		for c := 0; c < 8; c++ {
			for d := 0; d < 3; d++ {
				accumulateChunkPayloadIdx(&acc, &tcs, payloadFor(c, itob(d)), nil, &chunkDecode{}, &fold, nil, m)
			}
		}
		return tcs
	}
	withMap := foldOne(make(streamTCIndex, 8))
	without := foldOne(nil)
	if len(withMap) != len(without) || len(withMap) != 8 {
		t.Fatalf("slots with map=%d without=%d, want 8/8", len(withMap), len(without))
	}
	for i := range withMap {
		if !sameStreamToolCall(withMap[i], without[i]) {
			t.Errorf("slot[%d] with map=%+v without=%+v", i, withMap[i], without[i])
		}
		if withMap[i].Index != i {
			t.Errorf("slot[%d].Index = %d, want insertion order %d", i, withMap[i].Index, i)
		}
	}
	// Rescue: a slot appended directly (no observe) must still be
	// found by slotFor through the scan, and recorded.
	var tcs []streamToolCall
	m := make(streamTCIndex, 4)
	tcs = append(tcs, streamToolCall{Index: 7})
	tcs[len(tcs)-1].appendArgs([]byte("x"))
	pos, fresh := m.slotFor(&tcs, 7)
	if fresh || pos != 0 {
		t.Fatalf("slotFor(rescue) = (%d,%v), want (0,false)", pos, fresh)
	}
	if got, ok := m.lookup(7); !ok || got != 0 {
		t.Fatalf("lookup(7) after rescue = (%d,%v), want (0,true)", got, ok)
	}
	pos, fresh = m.slotFor(&tcs, 9)
	if !fresh || pos != 1 || tcs[1].Index != 9 {
		t.Fatalf("slotFor(new) = (%d,%v) slot=%+v, want (1,true) index 9", pos, fresh, tcs[1])
	}
	// observe registers a direct append; a second observe must not
	// move the recorded slot.
	m2 := make(streamTCIndex, 4)
	m2.observe(3, 5)
	m2.observe(3, 6)
	if got, ok := m2.lookup(3); !ok || got != 5 {
		t.Fatalf("observe twice = (%d,%v), want (5,true)", got, ok)
	}
}

func itob(n int) string {
	if n == 0 {
		return "0"
	}
	neg := n < 0
	if neg {
		n = -n
	}
	var buf [12]byte
	i := len(buf)
	for n > 0 {
		i--
		buf[i] = byte('0' + n%10)
		n /= 10
	}
	if neg {
		i--
		buf[i] = '-'
	}
	return string(buf[i:])
}

// TestAccumulateChunkPayloadSpanEquivalence pins the Round 21 span fold
// against the json.Unmarshal fallback it replaces: for every chunk
// TestArgsInitCapFloor pins the fresh-slot capacity floor (Round 59):
// the first tool call on a stream (peak still 0) starts with a
// minArgsInitCap buffer instead of paying the append ladder from
// empty, the accumulated arguments are byte-identical, and the peak
// tracker still records the final length for later slots.
func TestArgsInitCapFloor(t *testing.T) {
	if got := argsInitCap(nil); got != minArgsInitCap {
		t.Fatalf("argsInitCap(nil) = %d, want %d", got, minArgsInitCap)
	}
	zero := 0
	if got := argsInitCap(&zero); got != minArgsInitCap {
		t.Fatalf("argsInitCap(0) = %d, want floor %d", got, minArgsInitCap)
	}
	big := 4096
	if got := argsInitCap(&big); got != 4096 {
		t.Fatalf("argsInitCap(4096) = %d, want peak", got)
	}
	small := 16
	if got := argsInitCap(&small); got != minArgsObservedFloor {
		t.Fatalf("argsInitCap(16) = %d, want observed floor %d", got, minArgsObservedFloor)
	}
	mid := 100
	if got := argsInitCap(&mid); got != 100 {
		t.Fatalf("argsInitCap(100) = %d, want observed peak", got)
	}
	cur := 1024
	if got := argsAppendInit(&small, cur); got != cur {
		t.Fatalf("argsAppendInit(small, 1024) = %d, want incoming chunk", got)
	}
	// First slot on a stream: capacity floored, contents exact.
	var acc strings.Builder
	var tcs []streamToolCall
	var fold fastChunkFold
	peak := 0
	payload := []byte(`{"id":"x","choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}]}}]}`)
	accumulateChunkPayload(&acc, &tcs, payload, nil, &chunkDecode{}, &fold, &peak)
	if len(tcs) != 1 {
		t.Fatalf("slots = %d, want 1", len(tcs))
	}
	if cap(tcs[0].argsB) < minArgsInitCap {
		t.Errorf("first slot cap = %d, want >= floor %d", cap(tcs[0].argsB), minArgsInitCap)
	}
	if tcs[0].Arguments() != "{}" {
		t.Errorf("args = %q, want {}", tcs[0].Arguments())
	}
	if peak != 2 {
		t.Errorf("peak = %d, want final length 2", peak)
	}
	// Pending fold path: fresh slot floored the same way.
	f := &eventFold{}
	pending := map[int]*pendingTC{}
	f.tools = []toolDeltaFold{{index: 0, nameB: []byte("f"), argsB: []byte("{}")}}
	p0 := 0
	f.commitPending(pending, &p0)
	ptc := pending[0]
	if ptc == nil || cap(ptc.argsB) < minArgsInitCap || ptc.args() != "{}" {
		t.Errorf("pending slot = %+v, want floored cap and args {}", ptc)
	}
}

// TestLazyArgsPrealloc pins the lazy pre-grow: a first delta that carries no
// arguments (name-only or empty arguments) must not pay the argsInitCap
// allocation, while the first delta that does carry arguments still gets the
// floor even when it arrives later, and an empty-arguments-only stream keeps
// argsB empty.
func TestLazyArgsPrealloc(t *testing.T) {
	var acc strings.Builder
	var tcs []streamToolCall
	var fold fastChunkFold
	peak := 0
	// Name-only first delta: no args allocation.
	nameOnly := []byte(`{"id":"x","choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"f"}}]}}]}`)
	accumulateChunkPayload(&acc, &tcs, nameOnly, nil, &chunkDecode{}, &fold, &peak)
	if len(tcs) != 1 {
		t.Fatalf("slots = %d, want 1", len(tcs))
	}
	if cap(tcs[0].argsB) >= minArgsInitCap {
		t.Errorf("name-only first slot cap = %d, want < floor %d", cap(tcs[0].argsB), minArgsInitCap)
	}
	if tcs[0].Arguments() != "" {
		t.Errorf("args = %q, want empty", tcs[0].Arguments())
	}
	// Later args delta still gets the floor.
	argsLater := []byte(`{"id":"x","choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"{}"}}]}}]}`)
	accumulateChunkPayload(&acc, &tcs, argsLater, nil, &chunkDecode{}, &fold, &peak)
	if cap(tcs[0].argsB) < minArgsInitCap {
		t.Errorf("late-args slot cap = %d, want >= floor %d", cap(tcs[0].argsB), minArgsInitCap)
	}
	if tcs[0].Arguments() != "{}" {
		t.Errorf("args = %q, want {}", tcs[0].Arguments())
	}
	// Empty-arguments-only stream leaves argsB empty.
	var acc2 strings.Builder
	var tcs2 []streamToolCall
	var fold2 fastChunkFold
	peak2 := 0
	emptyArgs := []byte(`{"id":"x","choices":[{"delta":{"tool_calls":[{"index":0,"id":"c2","type":"function","function":{"name":"g","arguments":""}}]}}]}`)
	accumulateChunkPayload(&acc2, &tcs2, emptyArgs, nil, &chunkDecode{}, &fold2, &peak2)
	if len(tcs2) != 1 {
		t.Fatalf("slots = %d, want 1", len(tcs2))
	}
	if tcs2[0].Arguments() != "" {
		t.Errorf("args = %q, want empty", tcs2[0].Arguments())
	}
}

// TestScanFunctionForMergeDecodesEscapesDirect pins the direct-decode
// read of a tool-call function object (Round 102): an escaped name or
// arguments value must decode into the slot buffers exactly as the
// scratch-plus-copy sequence did, a no-arguments member still reports
// absent, and a declined escape declines the object.
func TestScanFunctionForMergeDecodesEscapesDirect(t *testing.T) {
	okCases := []struct {
		payload string
		name    string
		args    string
		present bool
	}{
		{`{"name":"f","arguments":"{}"}`, "f", "{}", true},
		{`{"name":"a\"b","arguments":"{\"path\":\"x\"}"}`, `a"b`, `{"path":"x"}`, true},
		{`{"name":"a\nb","arguments":"[]\t"}`, "a\nb", "[]\t", true},
		{`{"arguments":"{\"u\":\"\u00e9\"}"}`, "", `{"u":"é"}`, true},
		{`{"name":"g"}`, "g", "", false},
	}
	for _, tc := range okCases {
		var nameB, argsB []byte
		end, present, ok := scanFunctionForMerge([]byte(tc.payload), 0, &nameB, &argsB)
		if !ok || end != len(tc.payload) {
			t.Fatalf("scanFunctionForMerge(%s) = (%d,%v,%v), want (%d,%v,true)", tc.payload, end, present, ok, len(tc.payload), tc.present)
		}
		if present != tc.present {
			t.Errorf("%s: argsPresent=%v, want %v", tc.payload, present, tc.present)
		}
		if string(nameB) != tc.name {
			t.Errorf("%s: name=%q, want %q", tc.payload, nameB, tc.name)
		}
		if string(argsB) != tc.args {
			t.Errorf("%s: args=%q, want %q", tc.payload, argsB, tc.args)
		}
	}
	for _, bad := range []string{
		`{"name":"a\uZZZZ","arguments":"x"}`,
		`{"name":"f","arguments":"a\qb"}`,
	} {
		var nameB, argsB []byte
		if _, _, ok := scanFunctionForMerge([]byte(bad), 0, &nameB, &argsB); ok {
			t.Errorf("scanFunctionForMerge(%s) accepted a declined escape", bad)
		}
	}
}

// shape, folding through accumulateChunkPayload (which now walks
// tool-bearing deltas structurally) must produce the same accumulator
// content, reasoning, and tool calls as decoding the chunk and folding
// the structs. Tool-bearing deltas previously bailed out of the fast
// walker and paid a full decode per event; the walker folds them now,
// and a bail must leave the fold untouched (deferred writes) so the
// decoder cannot double-count.
func TestAccumulateChunkPayloadSpanEquivalence(t *testing.T) {
	cases := []string{
		`{"id":"x","choices":[{"delta":{"content":"hello"}}]}`,
		`{"id":"x","choices":[{"delta":{"content":"he\nllo world"}}]}`,
		`{"id":"x","choices":[{"delta":{"content":"","tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}]}}]}`,
		// content BEFORE tool_calls: the duplication shape from Round 20
		`{"id":"x","choices":[{"delta":{"content":"HELLO","tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}]}}]}`,
		// tool_calls before content, and reasoning present
		`{"id":"x","choices":[{"delta":{"tool_calls":[{"index":1,"id":"c2","function":{"arguments":"a"}}],"content":"txt","reasoning_content":"think"}}]}`,
		`{"id":"x","choices":[{"delta":{"reasoning":"r1","reasoning_text":"r2","content":"c"}}]}`,
		// multiple choices, mixed shapes
		`{"id":"x","choices":[{"delta":{"content":"one"}},{"delta":{"tool_calls":[{"index":0,"function":{"name":"g","arguments":""}}]}}]}`,
		// index absent (defaults 0), type absent
		`{"id":"x","choices":[{"delta":{"tool_calls":[{"id":"c3","function":{"name":"h"}}]}}]}`,
		// escaped content and escaped arguments
		`{"id":"x","choices":[{"delta":{"content":"a\"b\\c","tool_calls":[{"index":2,"function":{"name":"x\ny","arguments":"{\"k\":1}"}}]}}]}`,
		// two choices, both escaped content: the second decode must not
		// clobber the first choice's piece in the shared buffer
		`{"id":"x","choices":[{"delta":{"content":"a\"one"}},{"delta":{"content":"b\"two"}}]}`,
		`{"id":"x","choices":[]}`,
		`{"id":"x","usage":{"completion_tokens":3}}`,
		`{"id":"x","choices":[{"delta":null}]}`,
		`{"id":"x","choices":[{"delta":{"content":null}}]}`,
		// shapes the walker must decline (decode oracle still judges):
		`{"id":"x","choices":[{"delta":{"content":42}}]}`,
		`{"id":"x","choices":[{"delta":{"tool_calls":[{"index":1.5,"function":{"name":"f"}}]}}]}`,
		`not json`,
		`[DONE]`,
	}
	for _, payload := range cases {
		// Span path (production).
		var accA strings.Builder
		var tcsA []streamToolCall
		var reasonA strings.Builder
		var obj chunkDecode
		var foldA fastChunkFold
		accumulateChunkPayload(&accA, &tcsA, []byte(payload), &reasonA, &obj, &foldA, nil)

		// Decode oracle: the pre-Round-21 fallback body, verbatim.
		var accB strings.Builder
		var tcsB []streamToolCall
		var reasonB strings.Builder
		var oracle chunkDecode
		oracle.reset()
		if err := json.Unmarshal([]byte(payload), &oracle); err == nil {
			for _, ch := range oracle.Choices {
				if ch.Delta.Content != "" {
					accB.WriteString(ch.Delta.Content)
				}
				reasonB.WriteString(rawReasoningText(ch.Delta.ReasoningContent))
				reasonB.WriteString(rawReasoningText(ch.Delta.Reasoning))
				reasonB.WriteString(rawReasoningText(ch.Delta.ReasoningText))
				for _, tc := range ch.Delta.ToolCalls {
					var target *streamToolCall
					for i := range tcsB {
						if tcsB[i].Index == tc.Index {
							target = &tcsB[i]
							break
						}
					}
					if target == nil {
						tcsB = append(tcsB, streamToolCall{Index: tc.Index})
						target = &tcsB[len(tcsB)-1]
					}
					if tc.ID != "" {
						target.setID([]byte(tc.ID))
					}
					if tc.Type != "" {
						target.setType([]byte(tc.Type))
					}
					if tc.Function.Name != "" {
						target.setName([]byte(tc.Function.Name))
					}
					target.appendArgs([]byte(tc.Function.Arguments))
				}
			}
		}
		if accA.String() != accB.String() {
			t.Errorf("%q: content = %q, want %q", payload, accA.String(), accB.String())
		}
		if reasonA.String() != reasonB.String() {
			t.Errorf("%q: reasoning = %q, want %q", payload, reasonA.String(), reasonB.String())
		}
		if len(tcsA) != len(tcsB) {
			t.Errorf("%q: toolcalls = %+v, want %+v", payload, tcsA, tcsB)
			continue
		}
		for i := range tcsA {
			if !sameStreamToolCall(tcsA[i], tcsB[i]) {
				t.Errorf("%q: toolcall[%d] = %+v, want %+v", payload, i, tcsA[i], tcsB[i])
			}
		}
	}
}

// TestFusedEventFoldMatchesLegacySequence pins the Round 23 fusion: one
// scanEventFold walk must reproduce, byte for byte and field for field,
// the legacy three-read sequence processEvent used to run per released
// event -- mergeToolDeltas into pending (needle-gated), the replay fold,
// and stripToolCallDeltas on the forwarded event. Shapes the fused walk
// declines are counted, not compared: the legacy sequence still owns
// them, and the floor below keeps the walker from silently declining
// everything.
func TestFusedEventFoldMatchesLegacySequence(t *testing.T) {
	cases := []struct {
		raw string
	}{
		// Tool-bearing and content shapes (the merge oracle's corpus).
		{`data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"f","arguments":""}}]}}]}` + "\n"},
		{`data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"a"}}]}}]}` + "\n"},
		{`data: {"choices":[{"delta":{"tool_calls":[{"index":1,"id":"c2","function":{"name":"g","arguments":""}}]}}]}` + "\n"},
		{`data: {"choices":[{"delta":{"role":"assistant","content":"text","tool_calls":[{"index":0,"id":"c","function":{"name":"f"}}]}}]}` + "\n"},
		{`data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c"}]}}],"usage":{"completion_tokens":5}}` + "\n"},
		{`data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c"}]}}],"usage":null}` + "\n"},
		{`data: {"choices":[{"delta":{"tool_calls":[]}}]}` + "\n"},
		{`data: {"choices":[{"delta":{"tool_calls":[{"index":0}]}}]}` + "\n"},
		{`data: {"choices":[{"delta":{"content":""}}]}` + "\n"},
		{`data: {"choices":[]}` + "\n"},
		{"data: { \"choices\" : [ { \"delta\" : { \"tool_calls\" : [ { \"index\" : 2 } ] } } ] }\n"},
		// The accumulate corpus (payloads reframed).
		{`data: {"id":"x","choices":[{"delta":{"content":"hello"}}]}` + "\n"},
		{`data: {"id":"x","choices":[{"delta":{"content":"he\nllo world"}}]}` + "\n"},
		{`data: {"id":"x","choices":[{"delta":{"content":"","tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}]}}]}` + "\n"},
		{`data: {"id":"x","choices":[{"delta":{"content":"HELLO","tool_calls":[{"index":0,"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}]}}]}` + "\n"},
		{`data: {"id":"x","choices":[{"delta":{"tool_calls":[{"index":1,"id":"c2","function":{"arguments":"a"}}],"content":"txt","reasoning_content":"think"}}]}` + "\n"},
		{`data: {"id":"x","choices":[{"delta":{"reasoning":"r1","reasoning_text":"r2","content":"c"}}]}` + "\n"},
		{`data: {"id":"x","choices":[{"delta":{"content":"one"}},{"delta":{"tool_calls":[{"index":0,"function":{"name":"g","arguments":""}}]}}]}` + "\n"},
		{`data: {"id":"x","choices":[{"delta":{"tool_calls":[{"id":"c3","function":{"name":"h"}}]}}]}` + "\n"},
		{`data: {"id":"x","choices":[{"delta":{"content":"a\"b\\c","tool_calls":[{"index":2,"function":{"name":"x\ny","arguments":"{\"k\":1}"}}]}}]}` + "\n"},
		{`data: {"id":"x","choices":[{"delta":null}]}` + "\n"},
		{`data: {"id":"x","choices":[{"delta":{"content":null}}]}` + "\n"},
		// Multi-choice strip spans, empty tool_calls with content.
		{`data: {"id":"x","choices":[{"delta":{"content":"a","tool_calls":[{"index":0,"function":{"name":"f","arguments":"1"}}]}},{"delta":{"content":"b","tool_calls":[{"index":1,"function":{"name":"g","arguments":"2"}}]}}]}` + "\n"},
		{`data: {"id":"x","choices":[{"delta":{"content":"hi","tool_calls":[]}}]}` + "\n"},
		{`data: {"id":"x","choices":[{"delta":{"content":"hi"}}],"usage":{"completion_tokens":9,"prompt_tokens":3}}` + "\n"},
		// Duplicate-member pins: the fused walker mirrors the legacy span
		// walkers exactly (last content piece wins per delta, content
		// emptiness is an AND over occurrences, choice facts come from
		// the last delta, tools fold from every occurrence).
		{`data: {"id":"x","choices":[{"delta":{"content":"x","content":""}}]}` + "\n"},
		{`data: {"id":"x","choices":[{"delta":{"content":"a\nb","content":"z"}}]}` + "\n"},
		{`data: {"id":"x","choices":[{"delta":{"content":"a"},"delta":{"tool_calls":[{"index":0,"function":{"name":"f","arguments":"{}"}}]}}]}` + "\n"},
		// Framing variants: extra lines, leading whitespace, wide colon
		// gap, trailing space (pins the legacy lead computation).
		{"id: 9\ndata: {\"choices\":[{\"delta\":{\"content\":\"hi\",\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"f\",\"arguments\":\"{}\"}}]}}]}\n"},
		{"  data: {\"choices\":[{\"delta\":{\"content\":\"hi\",\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"f\",\"arguments\":\"{}\"}}]}}]}\n"},
		{"data:  {\"choices\":[{\"delta\":{\"content\":\"hi\",\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"f\",\"arguments\":\"{}\"}}]}}]}\n"},
		{"data: {\"choices\":[{\"delta\":{\"content\":\"hi\",\"tool_calls\":[{\"index\":0,\"function\":{\"name\":\"f\",\"arguments\":\"{}\"}}]}}]} \n"},
		// Decline shapes (fused must refuse; legacy parity is pinned by
		// the oracle tests above, here we only count the refusal).
		{`data: not json` + "\n"},
		{`data: [DONE]` + "\n"},
		{`data: {"id":"x","usage":{"completion_tokens":3}}` + "\n"},
		{`data: {"id":"x","choices":[{"delta":{"content":42}}]}` + "\n"},
		{`data: {"id":"x","choices":[{"delta":{"tool_calls":[{"index":1.5,"function":{"name":"f"}}]}}]}` + "\n"},
		{`data: {"tool_calls":[]}` + "\n"},
		{`data: {"a":{"tool_calls":[1,{"tool_calls":2}]},"tool_calls":3}` + "\n"},
		{"data: {\"tool_calls\"\n"},
		{"data: {\"a\":1,}\n"},
		{"data: \n"},
	}
	fusedOK := 0
	for _, c := range cases {
		raw := []byte(c.raw)
		payload := sseDataPayload(raw)

		// Legacy sequence, exactly as processEvent's tool-calls branch ran it.
		_, _, hasTC, _, _ := scanKeyNeedles(raw)
		pendingL := map[int]*pendingTC{}
		onlyL := false
		var objL toolDecode
		if hasTC {
			onlyL = mergeToolDeltas(payload, pendingL, &objL)
		}
		var accL strings.Builder
		var tcsL []streamToolCall
		var reasonL strings.Builder
		var decL chunkDecode
		var foldL fastChunkFold
		accumulateDeltaPayload(&accL, &tcsL, payload, &reasonL, &decL, &foldL, nil, nil)
		forwardedL := raw
		if hasTC && !onlyL {
			forwardedL = stripToolCallDeltas(raw)
		}

		// Fused walk (production wiring, minus the write itself).
		ds, de, at, lead, stop, spanOK := sseDataSpan(raw)
		if !spanOK || !bytes.Equal(raw[ds:de], payload) {
			continue
		}
		var f eventFold
		f.reset()
		if !scanEventFold(raw[ds:de], &f, true, true) {
			continue
		}
		fusedOK++
		pendingF := map[int]*pendingTC{}
		f.commitPending(pendingF, nil)
		var accF strings.Builder
		var tcsF []streamToolCall
		var reasonF strings.Builder
		f.commitAccumulate(&accF, &tcsF, &reasonF, nil, nil)
		onlyF := f.toolDeltaOnly()
		var forwardedF []byte
		switch {
		case onlyF:
			forwardedF = nil
		case len(f.strip) == 0:
			forwardedF = raw
		default:
			if edits, okEdits := f.removalEdits(raw[ds:de]); okEdits {
				var buf bytes.Buffer
				spliceStrippedEvent(&buf, raw, at, lead, stop, ds, de, edits)
				forwardedF = buf.Bytes()
			} else {
				forwardedF = stripToolCallDeltas(raw)
			}
		}

		if onlyF != onlyL {
			t.Errorf("%q: toolDeltaOnly fused=%v legacy=%v", c.raw, onlyF, onlyL)
		}
		if !samePendingToolCalls(pendingF, pendingL) {
			t.Errorf("%q: pending fused=%s legacy=%s", c.raw, dumpPendingToolCalls(pendingF), dumpPendingToolCalls(pendingL))
		}
		if accF.String() != accL.String() {
			t.Errorf("%q: acc fused=%q legacy=%q", c.raw, accF.String(), accL.String())
		}
		if reasonF.String() != reasonL.String() {
			t.Errorf("%q: reasoning fused=%q legacy=%q", c.raw, reasonF.String(), reasonL.String())
		}
		if len(tcsF) != len(tcsL) {
			t.Errorf("%q: tcs fused=%+v legacy=%+v", c.raw, tcsF, tcsL)
		} else {
			for i := range tcsF {
				if !sameStreamToolCall(tcsF[i], tcsL[i]) {
					t.Errorf("%q: tc[%d] fused=%+v legacy=%+v", c.raw, i, tcsF[i], tcsL[i])
				}
			}
		}
		wantFwd := forwardedL
		if onlyL {
			wantFwd = nil
		}
		if !bytes.Equal(forwardedF, wantFwd) {
			t.Errorf("%q: forwarded fused=%q legacy=%q", c.raw, forwardedF, wantFwd)
		}
		// OFF-path parity (Round 24): the fused index inserts must
		// reproduce normalizeToolCallIndicesPayload byte-for-byte on
		// every shape the fused walk owns. Escaped keys decline to the
		// decode, which is the same result production forwards.
		var offF []byte
		switch {
		case f.declines:
			offF = normalizeToolCallIndicesDecode(raw, payload)
		case len(f.inserts) == 0:
			offF = raw
		default:
			// fold.inserts is single-sourced by the scan (Round 61):
			// consume it directly, exactly as production does.
			var buf bytes.Buffer
			spliceStrippedEvent(&buf, raw, at, lead, stop, ds, de, f.inserts)
			offF = buf.Bytes()
		}
		if want := normalizeToolCallIndicesPayload(raw, payload); !bytes.Equal(offF, want) {
			t.Errorf("%q: OFF forwarded fused=%q legacy=%q", c.raw, offF, want)
		}
	}
	if fusedOK < 25 {
		t.Errorf("fused walk accepted only %d of %d cases (floor 25): the walker is declining shapes it must own", fusedOK, len(cases))
	}
}

// TestStripJSONFieldFastMatchesStripJSONFieldsFast pins the singleton
// strip (stripJSONFieldFast, used by stripToolCallDeltas on every
// content-bearing event of a tool-using stream) against the general
// map-based walk it specializes: same comma ownership, same fail-open
// on unparseable documents. The general walk materializes a string key
// per member per event; the singleton compares in place.
func TestStripJSONFieldFastMatchesStripJSONFieldsFast(t *testing.T) {
	bodies := []string{
		`{"id":"x","choices":[{"index":0,"delta":{"content":"hi","tool_calls":[{"index":0}]}}]}`,
		`{"id":"x","choices":[{"index":0,"delta":{"tool_calls":[{"index":0}],"content":"hi"}}]}`,
		`{"id":"x","choices":[{"index":0,"delta":{"content":"hi"}}]}`,
		`{"tool_calls":[]}`,
		`{"a":{"tool_calls":[1,{"tool_calls":2}]},"tool_calls":3}`,
		`{ "tool_calls" : [1] , "b" : 2 }`,
		`{"model":"x","messages":[{"role":"assistant","tool_calls":[{"id":"a"}]}]}`,
		`{"id":"\"tool_calls\" is quoted text"}`,
		`{"tool\u005fcalls":[1]}`,
		`{"tool_calls"`,
		`{"a":1,}`,
		`not json at all`,
		``,
		`{"choices":[{"delta":{"content":"w0","tool_calls":[{"index":0,"id":"call_1","type":"function","function":{"name":"read","arguments":"{\"path\":\"f0\"}"}}]}}]}`,
	}
	singleton := map[string]bool{"tool_calls": true}
	for _, body := range bodies {
		want, wantChanged := stripJSONFieldsFast([]byte(body), singleton)
		got, gotChanged := stripJSONFieldFast([]byte(body), "tool_calls")
		if gotChanged != wantChanged || string(got) != string(want) {
			t.Errorf("stripJSONFieldFast(%q) = %q,%v, want %q,%v", body, got, gotChanged, want, wantChanged)
		}
		// stripToolCallDeltas (the production caller) must agree too.
		raw := []byte("data: " + body + "\n\n")
		stripped := stripToolCallDeltas(raw)
		payload := sseDataPayload(stripped)
		if wantChanged {
			if bytes.Contains(payload, []byte(`"tool_calls"`)) {
				t.Errorf("stripToolCallDeltas(%q) left tool_calls in %q", body, payload)
			}
		} else if !bytes.Equal(stripped, raw) {
			t.Errorf("stripToolCallDeltas(%q) changed an unchanged event: %q", body, stripped)
		}
	}
}

// TestRewriteSSEEventDataMatchesSplitJoin pins the one-pass splice against
// the Split/Join form it replaced: same leading-whitespace preservation,
// same untouched return when there is no data line. It runs on every
// rewritten event of a tool-using stream, so the equivalence is the
// contract the client sees.
func TestRewriteSSEEventDataMatchesSplitJoin(t *testing.T) {
	cases := []struct{ raw, payload string }{
		{"data: {\"a\":1}\n\n", `{"b":2}`},
		{"event: chunk\ndata: {\"a\":1}\n\n", `{"b":2}`},
		{"  data: {\"a\":1}\n\n", `{"b":2}`},
		{"data:{\"a\":1}\n\n", `{"b":2}`},
		{"data: {\"a\":1}", `{"b":2}`},
		{"id: 7\ndata: {\"a\":1}\ndata: {\"c\":3}\n\n", `{"b":2}`},
		{"event: chunk\n\n", `{"b":2}`},
		{": keepalive\ndata: {\"a\":1}\n\n", `{"b":2}`},
	}
	for _, c := range cases {
		got := rewriteSSEEventData([]byte(c.raw), []byte(c.payload))
		want := rewriteSSEEventDataOracle([]byte(c.raw), []byte(c.payload))
		if !bytes.Equal(got, want) {
			t.Errorf("rewriteSSEEventData(%q) = %q, want %q", c.raw, got, want)
		}
	}
}

// rewriteSSEEventDataOracle is the Split/Join form the one-pass splice
// replaced (model_patch.go, pre-Round-22).
func rewriteSSEEventDataOracle(raw, newPayload []byte) []byte {
	lines := bytes.Split(raw, []byte("\n"))
	for i, line := range lines {
		trimmed := bytes.TrimSpace(line)
		if !bytes.HasPrefix(trimmed, []byte("data:")) {
			continue
		}
		prefix := line[:len(line)-len(trimmed)]
		lines[i] = append(prefix, append([]byte("data: "), newPayload...)...)
		break
	}
	return bytes.Join(lines, []byte("\n"))
}

// TestUnescapeJSONStringSpanMatchesDecoder pins the span unescaper
// (Round 22) against encoding/json: equal strings where the span
// reader accepts, and a decline (false) wherever it cannot prove the
// decode -- the caller then falls back to the decoder oracle, so a
// decline is never a wrong answer, only a slower one.
func TestUnescapeJSONStringSpanMatchesDecoder(t *testing.T) {
	cases := []string{
		`""`,
		`"plain"`,
		`"a\"b\\c\/d"`,
		`"tab\tnewline\ncarriage\rback\bfeed\f"`,
		`"{\"path\":\"f0\"}"`,
		`"Aé€😀"`,
		`"😀"`,
		`"surrogate pair 😀"`,
		`"bad hex A"`,
		`"lone high \ud800"`,
		`"lone low \udc00"`,
		`"bad escape \x"`,
		"\"raw\xffbyte\"",
		"\"overlong\xc0\xaf\"",
		"\"control\x01byte\"",
		`"\u0041\u00e9\u20ac"`,
	}
	for _, raw := range cases {
		var want string
		werr := json.Unmarshal([]byte(raw), &want)
		got, ok := unescapeJSONStringSpan([]byte(raw), 0, len(raw))
		if werr != nil {
			if ok {
				t.Errorf("unescapeJSONStringSpan(%q) = %q,%v, decoder errors", raw, got, ok)
			}
			continue
		}
		if !ok {
			// Decline is acceptable only where the decoder's
			// answer is not the plain unescape: invalid UTF-8
			// (-> U+FFFD replacement) and lone surrogates
			// (-> U+FFFD). Valid escapes must decode.
			if bytes.Contains([]byte(raw), []byte{0xFF}) || bytes.Contains([]byte(raw), []byte{0xC0}) ||
				strings.Contains(raw, `\ud800`) || strings.Contains(raw, `\udc00`) || strings.Contains(raw, `\uD800`) || strings.Contains(raw, `\uDC00`) {
				continue
			}
			t.Errorf("unescapeJSONStringSpan(%q) declined a valid string (decoder %q)", raw, want)
			continue
		}
		if got != want {
			t.Errorf("unescapeJSONStringSpan(%q) = %q, decoder %q", raw, got, want)
		}
	}
}

// TestParseSmallIntMatchesDecoder pins the index reader: decimal spans
// the walker bounded to [-0-9]+, judged against strconv's contract via
// the decoder. Overflow declines (fallback), never wraps.
func TestParseSmallIntMatchesDecoder(t *testing.T) {
	cases := []string{"0", "7", "-1", "12345", "-", "01", "999999999999999999999", "12a", ""}
	for _, c := range cases {
		var want int
		werr := json.Unmarshal([]byte(c), &want)
		got, ok := parseSmallInt([]byte(c))
		if werr != nil {
			if ok {
				t.Errorf("parseSmallInt(%q) = %d,%v, decoder errors", c, got, ok)
			}
			continue
		}
		if !ok || got != want {
			t.Errorf("parseSmallInt(%q) = %d,%v, decoder %d", c, got, ok, want)
		}
	}
}

// TestExtractStreamUsageSpanMatchesDecoder pins the usage fast path,
// including the completion_tokens key-length gate: a span walk that
// declines a well-formed usage object must still answer via the decode
// fallback, and a well-formed one must answer from the span.
func TestExtractStreamUsageSpanMatchesDecoder(t *testing.T) {
	cases := []string{
		`{"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":1234,"total_tokens":1244}}`,
		`{"usage":{"completion_tokens":0}}`,
		`{"usage":{"completion_tokens":42}}`,
		`{"choices":[{"delta":{"content":"usage completion_tokens"}}]}`,
		`{"usage":null}`,
		`{"usage":{"completion_tokens":1.5}}`,
		`{"usage":{"completion_tokens":"9"}}`,
		`{"usage":{"completion_tokens":-3}}`,
		`{"usage":{"other":1}}`,
		`{"id":"x"}`,
	}
	for _, c := range cases {
		var out struct {
			Usage *struct {
				CompletionTokens int `json:"completion_tokens"`
			} `json:"usage"`
		}
		want := 0
		if err := json.Unmarshal([]byte(c), &out); err == nil && out.Usage != nil {
			want = out.Usage.CompletionTokens
		}
		if got := extractStreamUsage([]byte(c), true); got != want {
			t.Errorf("extractStreamUsage(%q) = %d, decoder %d", c, got, want)
		}
	}
}

// TestBenchPromptsAreDistinctAcrossConcurrentRequests pins the
// benchmark-integrity contract: bodies built by benchChatBody /
// benchLargeBody (the helpers every request-path benchmark now uses)
// must never collide under concurrency, because bodySessionID hashes
// model + opening messages. A constant body pins every iteration to
// one sticky session and one warmed upstream cache entry, so the
// measured latency describes the cache/sticky path instead of fresh
// concurrent sessions. The backend echoes the user prompt, so the
// test observes the exact prompts the gateway forwarded.
func TestBenchPromptsAreDistinctAcrossConcurrentRequests(t *testing.T) {
	var mu sync.Mutex
	seenPrompts := map[string]int{}
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Model    string `json:"model"`
			Messages []struct {
				Role    string `json:"role"`
				Content string `json:"content"`
			} `json:"messages"`
		}
		bodyBytes, _ := io.ReadAll(r.Body)
		_ = json.Unmarshal(bodyBytes, &in)
		prompt := ""
		for _, m := range in.Messages {
			if m.Role == "user" {
				prompt = m.Content
				break
			}
		}
		mu.Lock()
		seenPrompts[prompt]++
		mu.Unlock()
		// benchChatBody sets stream:true, so the gateway's stream
		// surface is under test: answer with SSE deltas (a JSON
		// object here is a failed attempt and the walk cycles).
		w.Header().Set("Content-Type", "text/event-stream")
		chunk, _ := json.Marshal(map[string]any{
			"id": "ok", "object": "chat.completion.chunk", "created": 1, "model": "m1",
			"choices": []any{map[string]any{
				"index": 0,
				"delta": map[string]any{"role": "assistant", "content": prompt},
			}},
		})
		fmt.Fprintf(w, "data: %s\n\n", chunk)
		io.WriteString(w, "data: [DONE]\n\n")
	}))
	defer backend.Close()

	cfg := &Config{
		Preferences: &Preferences{TopKJitter: intPtr(1)},
		Providers:   map[string]ProviderConfig{"a": {URL: backend.URL}},
		Models: map[string]ModelConfig{
			"smart": {Chain: []ModelEndpoint{{Provider: "a", Model: "m1"}}},
			"work":  {Chain: []ModelEndpoint{{Provider: "a", Model: "m1"}}},
		},
	}
	router := NewRouter(cfg, "")
	proxy := NewProxy(cfg)
	gateway := NewGatewayContext(router, proxy, cfg, "", "", true)

	const n = 32
	var wg sync.WaitGroup
	errs := make(chan string, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			body := benchChatBody("smart", benchNonce())
			req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
			rec := httptest.NewRecorder()
			gateway.HandleChatCompletions(rec, req)
			if rec.Code != 200 {
				errs <- fmt.Sprintf("status %d: %s", rec.Code, rec.Body.String())
			}
		}()
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		t.Error(e)
	}
	mu.Lock()
	distinct := len(seenPrompts)
	mu.Unlock()
	if distinct != n {
		t.Errorf("concurrent bench prompts: %d distinct of %d requests, want all distinct", distinct, n)
	}

	// The large fixture must also vary per iteration (first user turn
	// is the session anchor), or BenchmarkLargeChatStreamRequest
	// would re-measure one sticky session.
	if s1, s2 := bodySessionID(benchLargeBody(benchNonce())), bodySessionID(benchLargeBody(benchNonce())); s1 == s2 {
		t.Errorf("large bench bodies collide on session %q", s1)
	}
	if s1, s2 := bodySessionID(benchLargeBody("1")), bodySessionID(benchLargeBody("2")); s1 == s2 {
		t.Errorf("large bench bodies with nonces 1/2 collide on session %q", s1)
	}
	// And the small helper must vary too (guards a future edit that
	// drops the nonce from the template).
	if s1, s2 := bodySessionID([]byte(benchChatBody("smart", benchNonce()))), bodySessionID([]byte(benchChatBody("smart", benchNonce()))); s1 == s2 {
		t.Errorf("small bench bodies collide on session %q", s1)
	}
}

// TestStreamTCIndexAndPendingTCsPoolsRecycle pins the Round 105 recycling of
// the two per-stream tool-call maps: the pool hands back an EMPTY map (a
// recycled value must be indistinguishable from a fresh one), an oversized map
// is dropped rather than pinned, and a promoted map survives its own stream.
func TestStreamTCIndexAndPendingTCsPoolsRecycle(t *testing.T) {
	// tcIndex: draw, fill, return, draw again -- the second draw must be
	// empty and must hold its bucket capacity.
	idx := streamTCIndexGet()
	if len(idx) != 0 {
		t.Fatalf("recycled tcIndex = %d entries, want 0", len(idx))
	}
	if idx == nil {
		t.Fatal("streamTCIndexGet returned a nil map")
	}
	idx[0], idx[1], idx[7] = 0, 1, 7
	if len(idx) != 3 {
		t.Fatalf("tcIndex after fills = %d, want 3", len(idx))
	}
	streamTCIndexPut(idx)
	again := streamTCIndexGet()
	if len(again) != 0 {
		t.Fatalf("recycled tcIndex still holds %d entries, want cleared", len(again))
	}
	if again[0] != 0 {
		t.Fatalf("cleared tcIndex maps 0 to %d", again[0])
	}
	// put with a nil map must be a no-op, not a panic.
	streamTCIndexPut(nil)

	// pendingTCs: same contract, and a shell parked in the map must be
	// released exactly once.
	p := pendingTCMapGet()
	if len(p) != 0 {
		t.Fatalf("recycled pendingTCs = %d entries, want 0", len(p))
	}
	shell := pendingTCNew()
	shell.nameB = growSet(shell.nameB, []byte("f"))
	shell.argsB = append(shell.argsB, []byte("{}")...)
	p[3] = shell
	pendingTCReleaseAll(p)
	pendingTCMapPut(p)
	back := pendingTCMapGet()
	if len(back) != 0 {
		t.Fatalf("cleared pendingTCs still holds %d entries", len(back))
	}
	if _, ok := back[3]; ok {
		t.Fatal("cleared pendingTCs still maps index 3")
	}
	pendingTCMapPut(nil)

	// An oversized map is dropped, not pooled: the drop is silent, and the
	// next draw still answers a usable (empty) map.
	huge := make(streamTCIndex, maxRecycledMapLen+1)
	huge[0] = 0
	streamTCIndexPut(huge) // must not panic and must not pin
	if got := streamTCIndexGet(); len(got) != 0 {
		t.Fatalf("post-oversized draw = %d entries, want 0", len(got))
	}
}

// TestStreamSSETerminalFrameParity pins the Round 105 terminal-frame recycling:
// the frame built into a recycled buffer must be byte-identical to the frame a
// fresh buffer produces, so pooling the frame changes allocation behaviour and
// nothing the client can observe.
func TestStreamSSETerminalFrameParity(t *testing.T) {
	model := "m"
	ptc := pendingTCNew()
	ptc.idB = growSet(ptc.idB, []byte("call_1"))
	ptc.nameB = growSet(ptc.nameB, []byte("read_file"))
	ptc.argsB = append(ptc.argsB, []byte(`{"path":"/tmp/a\"b"}`)...)
	ptc.argsReceived, ptc.complete = true, true
	defer func() { pendingTCMapPut(map[int]*pendingTC{0: ptc}) }()

	fresh := func() []byte {
		var dst []byte
		return append([]byte(nil), synthesizeToolCallEvent(dst, 0, ptc, model)...)
	}()
	recycledOwn := terminalFrameGet()
	defer terminalFramePut(recycledOwn)
	out := synthesizeToolCallEvent(*recycledOwn, 0, ptc, model)
	*recycledOwn = out
	if !bytes.Equal(fresh, out) {
		t.Fatalf("recycled frame differs:\n fresh %q\n recvd %q", fresh, out)
	}
	// A second frame into the same recycled buffer replaces the first: the
	// [DONE] loop writes each event before building the next. The recycled
	// buffer is by then larger than a fresh build, so the frame must not
	// leak stale bytes past the new frame's end.
	ptc.nameB = growSet(ptc.nameB, []byte("grep"))
	second := synthesizeToolCallEvent(*recycledOwn, 1, ptc, model)
	*recycledOwn = second
	if len(second) >= len(out) {
		t.Fatalf("second frame is not shorter than the first (%d vs %d); the recycled buffer kept stale bytes",
			len(second), len(out))
	}
	var dst []byte
	wantSecond := append([]byte(nil), synthesizeToolCallEvent(dst, 1, ptc, model)...)
	if !bytes.Equal(wantSecond, second) {
		t.Fatalf("rebuilt frame differs:\n want  %q\n recvd %q", wantSecond, second)
	}
	// terminalFramePut drops an oversized buffer rather than pinning it.
	big := make([]byte, 0, 64*1024+1)
	terminalFramePut(&big) // must not panic
}

// TestStreamSSEToolMapReuseAcrossStreams runs two tool-bearing streams over
// the same pooled scratch state and pins that neither leaks state into the
// other: the second stream must see the same client bytes and the same
// accumulated tool calls as a stream that ran alone.
func TestStreamSSEToolMapReuseAcrossStreams(t *testing.T) {
	input := multiIndexToolChunkStream(6, 3)
	p := &Proxy{}
	p.toolCalls.Store(true)
	solo := &captureWriter{}
	accA, tcsA, _, err := p.streamSSE(solo, solo, strings.NewReader(input), "m", nil)
	if err != nil {
		t.Fatalf("first stream: %v", err)
	}
	soloB := &captureWriter{}
	accB, tcsB, _, err := p.streamSSE(soloB, soloB, strings.NewReader(input), "m", nil)
	if err != nil {
		t.Fatalf("second stream: %v", err)
	}
	if accA != accB {
		t.Errorf("recycled stream content differs: %q vs %q", accA, accB)
	}
	if len(tcsA) != len(tcsB) || len(tcsA) != 6 {
		t.Fatalf("tool calls = %d/%d, want 6/6", len(tcsA), len(tcsB))
	}
	for i := range tcsA {
		if tcsA[i].Index != tcsB[i].Index || tcsA[i].Name() != tcsB[i].Name() ||
			tcsA[i].ID() != tcsB[i].ID() || tcsA[i].Arguments() != tcsB[i].Arguments() {
			t.Errorf("slot %d differs: %+v vs %+v", i, tcsA[i], tcsB[i])
		}
	}
	if !bytes.Equal(solo.Bytes(), soloB.Bytes()) {
		t.Fatal("the recycled stream wrote different client bytes")
	}
}

// indexOffsetToolChunkStream is multiIndexToolChunkStream shifted to start at
// base: it lets a test give the recycled tool-call maps one set of provider
// indices and then hand the next stream a different, lower set.
func indexOffsetToolChunkStream(calls, deltas, base int) string {
	var sb strings.Builder
	sb.WriteString(`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant"}}]}` + "\n\n")
	for c := 0; c < calls; c++ {
		for d := 0; d < deltas; d++ {
			fmt.Fprintf(&sb, `data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"tool_calls":[{"index":%d,"id":"call_%d","type":"function","function":{"name":"read","arguments":"{\"path\":\"f%d\"}"}}]}}]}`+"\n\n", base+c, base+c, d)
		}
	}
	sb.WriteString("data: [DONE]\n\n")
	return sb.String()
}

// TestStreamSSEToolMapNoCrossStreamLeak pins that the recycled tool-call maps
// hand the next stream an empty one. The defect filters it guards against is
// silent: a stale idx->slot entry routes the second stream's low indices into
// the first stream's slots, so the client sees the wrong arguments per call and
// nothing errors.
func TestStreamSSEToolMapNoCrossStreamLeak(t *testing.T) {
	p := &Proxy{}
	p.toolCalls.Store(true)
	// First stream: high provider indices, enough to promote the slot map.
	high := indexOffsetToolChunkStream(6, 3, 40)
	outHigh := &captureWriter{}
	if _, _, _, err := p.streamSSE(outHigh, outHigh, strings.NewReader(high), "m", nil); err != nil {
		t.Fatalf("high-index stream: %v", err)
	}
	// Second stream: the same shape at index 0. Every slot must land on its
	// own arguments, exactly as an unpolluted stream would produce them.
	low := indexOffsetToolChunkStream(4, 3, 0)
	outLow := &captureWriter{}
	_, tcs, _, err := p.streamSSE(outLow, outLow, strings.NewReader(low), "m", nil)
	if err != nil {
		t.Fatalf("low-index stream: %v", err)
	}
	if len(tcs) != 4 {
		t.Fatalf("low-index stream produced %d slots, want 4 (%+v)", len(tcs), tcs)
	}
	for i, tc := range tcs {
		want := fmt.Sprintf(`{"path":"f0"}{"path":"f1"}{"path":"f2"}`)
		if tc.Index != i {
			t.Errorf("slot %d has provider index %d, want %d", i, tc.Index, i)
		}
		if tc.Arguments() != want {
			t.Errorf("slot %d arguments = %q, want %q", i, tc.Arguments(), want)
		}
		if tc.Name() != "read" {
			t.Errorf("slot %d name = %q, want read", i, tc.Name())
		}
	}
	// The client's frames must carry the calls in index order with no
	// cross-stream debris (an argument string from the high-index stream).
	got := outLow.String()
	for i := 0; i < 4; i++ {
		if !strings.Contains(got, fmt.Sprintf(`"index":%d`, i)) {
			t.Errorf("client stream missing index %d:\n%s", i, got)
		}
	}
	if strings.Contains(got, "f40") || strings.Contains(got, "f43") {
		t.Errorf("a high-index argument leaked into the low-index stream:\n%s", got)
	}
}

// TestRespTCIndexPoolRecycles pins the Round 106 recycling of the Responses
// surface's per-stream tool-call index map: the pool hands back an EMPTY map
// (a recycled value must be indistinguishable from a fresh one), an oversized
// map is dropped rather than pinned between requests, a nil Put is a no-op,
// and -- the property the optimization depends on -- the map is promoted
// INSIDE the span fold, so a stream that carries no tool call never builds one.
func TestRespTCIndexPoolRecycles(t *testing.T) {
	idx := respTCIndexGet()
	if idx == nil || len(idx) != 0 {
		t.Fatalf("respTCIndexGet returned %d entries, want 0", len(idx))
	}
	idx[0], idx[3], idx[19] = 0, 3, 19
	if len(idx) != 3 {
		t.Fatalf("index map after fills = %d entries, want 3", len(idx))
	}
	respTCIndexPut(idx)
	again := respTCIndexGet()
	if len(again) != 0 {
		t.Fatalf("recycled index map still holds %d entries, want cleared", len(again))
	}
	if v, ok := again[3]; ok {
		t.Fatalf("cleared index map still maps 3 to %d", v)
	}
	respTCIndexPut(nil) // must not panic

	// Promotion-gated: a chunk with no tool_calls must leave the caller's
	// map nil, and the stream then returns nothing to the pool.
	var scratch []jsonSpan
	var esc []byte
	var acc []streamToolCall
	var promoted map[int]int
	_, _, ok := scanRespChunkScratch([]byte(`{"choices":[{"delta":{"content":"hi"}}]}`), &scratch, &esc, &acc, &promoted, nil)
	if !ok {
		t.Fatal("scanRespChunkScratch declined a plain content chunk")
	}
	if promoted != nil {
		t.Fatalf("content-only chunk promoted a %d-entry index map", len(promoted))
	}
	// A tool-call chunk must promote it, so the pool has something to
	// recycle on the stream's way out.
	_, _, ok = scanRespChunkScratch([]byte(`{"choices":[{"delta":{"tool_calls":[{"index":0,"id":"c","type":"function","function":{"name":"f","arguments":"{}"}}]}}]}`), &scratch, &esc, &acc, &promoted, nil)
	if !ok {
		t.Fatal("scanRespChunkScratch declined a tool-call chunk")
	}
	if promoted == nil || len(promoted) == 0 {
		t.Fatal("tool-call chunk left the index map unpromoted")
	}
	if len(acc) != 1 || acc[0].Name() != "f" {
		t.Fatalf("tool call folded into %+v, want one named f", acc)
	}
}

// TestTranslateChatSSETextIsTheWriterAccumulator pins the Round 106 removal of
// the second text accumulator on the Responses path: the translator used to
// keep its own builder holding every byte the writer's accumulator held, so
// the reply was accumulated twice. The text handed back for fallback replay
// must still be the whole reply, in order, and must not drift when the
// writer is reused afterwards (the view contract the optimization rests on).
func TestTranslateChatSSETextIsTheWriterAccumulator(t *testing.T) {
	input := buildChunkStream(20)
	content := strings.Repeat("word ", 10)
	out := responsesAttemptBufGet()
	defer responsesAttemptBufPut(out)
	sw := newResponsesStreamWriter(out, benchFlusher{}, "smart")
	text, tcs, err := translateChatSSE(strings.NewReader(input), sw, "m", true, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(tcs) != 0 {
		t.Fatalf("content-only stream returned %d tool calls", len(tcs))
	}
	if want := strings.Repeat(content, 20); text != want {
		t.Fatalf("returned text = %d bytes, want %d", len(text), len(want))
	}
	if text != sw.text() {
		t.Fatal("returned text drifted from the writer's accumulator")
	}
	if text != sw.acc.String() {
		t.Fatal("returned text is not the writer's accumulator view")
	}
	// The terminal frame must carry the same bytes the caller replays, or a
	// fallback would replay text the client never saw.
	if !strings.Contains(out.String(), `"text":`+jsonString(text)) {
		t.Fatal("terminal frame text does not match the returned text")
	}
}

// offsetToolChunkStream is multiToolChunkStream with every tool-call index
// lifted by base, so two streams can exercise the same pool with disjoint
// index spaces.
func offsetToolChunkStream(calls, deltas, base int) string {
	var sb strings.Builder
	sb.WriteString(`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant"}}]}` + "\n\n")
	for c := 0; c < calls; c++ {
		for d := 0; d < deltas; d++ {
			sb.WriteString(`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"tool_calls":[{"index":` +
				itoa(base+c) + `,"id":"call_` + itoa(base+c) + `","type":"function","function":{"name":"read","arguments":"{\"path\":\"f` + itoa(d) + `\"}"}}]}}]}` + "\n\n")
		}
	}
	sb.WriteString("data: [DONE]\n\n")
	return sb.String()
}

// TestTranslateChatSSEIndexMapNoCrossStreamLeak runs two tool-heavy streams
// back to back through the same pool: a recycled-but-uncleared index map
// would misroute the second stream's deltas into the first stream's slots,
// and the argument strings would cross over.
func TestTranslateChatSSEIndexMapNoCrossStreamLeak(t *testing.T) {
	want := fmt.Sprintf(`{"path":"f0"}{"path":"f1"}{"path":"f2"}`)
	for _, base := range []int{0, 40} {
		out := responsesAttemptBufGet()
		sw := newResponsesStreamWriter(out, benchFlusher{}, "smart")
		_, tcs, err := translateChatSSE(strings.NewReader(offsetToolChunkStream(4, 3, base)), sw, "m", true, nil)
		if err != nil {
			t.Fatal(err)
		}
		// Read the frames BEFORE the Put: the pool reset drops the bytes,
		// exactly the contract pooledBufString documents.
		got := out.String()
		responsesAttemptBufPut(out)
		if len(tcs) != 4 {
			t.Fatalf("base %d folded %d tool calls, want 4", base, len(tcs))
		}
		for i, tc := range tcs {
			if tc.Index != base+i {
				t.Errorf("base %d slot %d carries provider index %d, want %d", base, i, tc.Index, base+i)
			}
			if tc.Arguments() != want {
				t.Errorf("base %d slot %d arguments = %q, want %q", base, i, tc.Arguments(), want)
			}
			if tc.Name() != "read" {
				t.Errorf("base %d slot %d name = %q, want read", base, i, tc.Name())
			}
		}
		// The client's frames must carry this stream's call ids only: a
		// recycled map that was never cleared would fold the other
		// stream's deltas into the same slots.
		for i := 0; i < 4; i++ {
			if !strings.Contains(got, fmt.Sprintf(`"call_%d"`, base+i)) {
				t.Errorf("base %d client stream missing call_id %d:\n%s", base, base+i, got)
			}
		}
		for _, foreign := range []int{40, 41, 42, 43, 0, 1, 2, 3} {
			if foreign >= base && foreign < base+4 {
				continue
			}
			if strings.Contains(got, fmt.Sprintf(`"call_%d"`, foreign)) {
				t.Errorf("foreign call_id %d leaked into the base %d stream:\n%s", foreign, base, got)
			}
		}
	}
}

// TestResponsesFinishEventOrder pins the event sequence of a completion that
// carries BOTH text and tool calls, in order. Round 106 restructured finish
// (the fc ids are minted up front and the text-done frames moved into their
// own emit), so the terminal sequence must stay exactly as it was: the
// message item's added/part-added/deltas, its two done events, its
// output_item.done, then each tool call's added/args-done/item-done, then
// the terminal event last.
func TestResponsesFinishEventOrder(t *testing.T) {
	mixed := multiToolChunkStream(2, 2)
	// A text event ahead of the tool calls, so the stream has both halves.
	mixed = strings.Replace(mixed,
		`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant"}}]}`,
		`data: {"id":"x","object":"chat.completion.chunk","model":"m","choices":[{"index":0,"delta":{"role":"assistant","content":"hello "}}]}`, 1)
	out := responsesAttemptBufGet()
	defer responsesAttemptBufPut(out)
	sw := newResponsesStreamWriter(out, benchFlusher{}, "smart")
	if _, _, err := translateChatSSE(strings.NewReader(mixed), sw, "m", true, nil); err != nil {
		t.Fatal(err)
	}
	var got []string
	for _, block := range strings.Split(strings.TrimSpace(out.String()), "\n\n") {
		for _, line := range strings.Split(block, "\n") {
			if strings.HasPrefix(line, "event: ") {
				got = append(got, strings.TrimPrefix(line, "event: "))
			}
		}
	}
	want := []string{
		evResponseCreated, evResponseInProgress,
		evOutputItemAdded, evContentPartAdded, evOutputTextDelta,
		evOutputTextDone, evContentPartDone, evOutputItemDone,
		evOutputItemAdded, evFunctionCallArgsDone, evOutputItemDone,
		evOutputItemAdded, evFunctionCallArgsDone, evOutputItemDone,
		evResponseCompleted,
	}
	if len(got) != len(want) {
		t.Fatalf("completion emitted %d events, want %d:\n%v", len(got), len(want), got)
	}
	for i := range want {
		if got[i] != want[i] {
			t.Fatalf("event %d = %s, want %s (full: %v)", i, got[i], want[i], got)
		}
	}
}
