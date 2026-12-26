package main

import (
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// jsonEqual reports whether two JSON documents decode to the same value.
func jsonEqual(t *testing.T, a, b []byte) bool {
	t.Helper()
	var va, vb any
	if err := json.Unmarshal(a, &va); err != nil {
		t.Fatalf("decode a: %v (%s)", err, a)
	}
	if err := json.Unmarshal(b, &vb); err != nil {
		t.Fatalf("decode b: %v (%s)", err, b)
	}
	return reflect.DeepEqual(va, vb)
}

// respInboundSink keeps the benchmarked results alive so the compiler cannot
// drop the translation work.
var respInboundSink int

// largeResponsesInboundBody builds a ~300 KB Responses request: the shape a
// long tool-using conversation arrives in (many text turns, tool calls with
// arguments, and image parts). The size is the production scale the inbound
// path is measured at.
func largeResponsesInboundBody() []byte {
	var b strings.Builder
	b.WriteString(`{"model":"smart","instructions":"You are a precise coding assistant.","input":[`)
	chunk := strings.Repeat("The quick brown fox jumps over the lazy dog. ", 40)
	first := true
	sep := func() {
		if !first {
			b.WriteByte(',')
		}
		first = false
	}
	for i := 0; i < 150; i++ {
		sep()
		role := "user"
		if i%2 == 1 {
			role = "assistant"
		}
		fmt.Fprintf(&b, `{"type":"message","role":%q,"content":[{"type":"input_text","text":%q}]}`, role, chunk)
	}
	for i := 0; i < 12; i++ {
		sep()
		fmt.Fprintf(&b, `{"type":"function_call","call_id":"call_%d","name":"read_file","arguments":%q}`,
			i, fmt.Sprintf(`{"path":"src/file%d.go","lines":%d}`, i, i+1))
	}
	for i := 0; i < 12; i++ {
		sep()
		fmt.Fprintf(&b, `{"type":"function_call_output","call_id":"call_%d","output":%q}`, i, chunk)
	}
	for i := 0; i < 8; i++ {
		sep()
		fmt.Fprintf(&b, `{"type":"message","role":"user","content":[{"type":"input_text","text":"look at this"},{"type":"input_image","image_url":"https://example.invalid/img%d.png"}]}`, i)
	}
	b.WriteString(`]}`)
	return []byte(b.String())
}

// BenchmarkResponsesInboundTranslate measures the whole inbound translation
// of a ~300 KB Responses request: the decode, the input-item translation, the
// chat-message build and the outbound body encode. Before the span fast path
// this was the oracle path (three decodes and a re-encode of the whole
// conversation); afterwards the same call runs the span translator, with the
// oracle as its fallback.
func BenchmarkResponsesInboundTranslate(b *testing.B) {
	raw := largeResponsesInboundBody()
	if len(raw) < 250_000 {
		b.Fatalf("fixture is %d bytes, want ~300 KB", len(raw))
	}
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_, body, _, _, err := responsesInboundTranslate(raw)
		if err != nil {
			b.Fatal(err)
		}
		respInboundSink = len(body)
	}
}

// BenchmarkResponsesInboundOracle is the decode+translate+encode path the
// fast path replaces. It stays as the A/B leg of the benchmark above: the
// fast path must beat it, and any request whose shape the translator does
// not fully understand still pays exactly this cost.
func BenchmarkResponsesInboundOracle(b *testing.B) {
	raw := largeResponsesInboundBody()
	b.SetBytes(int64(len(raw)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		var req responsesRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			b.Fatal(err)
		}
		chat, err := toChatCompletionRequest(&req)
		if err != nil {
			b.Fatal(err)
		}
		body, err := buildChatBody(chat)
		if err != nil {
			b.Fatal(err)
		}
		respInboundSink = len(body)
	}
}

// TestResponsesInboundSpanParity pins the span fast path against the oracle
// it replaces: for every shape, the fast path's body must be JSON-equal to
// the decode+translate+encode body, and when the fast path declines the
// oracle must produce the same accepted shape (or the same failure class).
// A shape the fast path gets wrong fails here even if the HTTP-level tests
// would not reach it.
func TestResponsesInboundSpanParity(t *testing.T) {
	// Cases whose oracle result the fast path must reproduce exactly. The
	// fast:= column records whether the span path is expected to accept the
	// shape (per the strictness contract in responses_span.go). Every case
	// must satisfy: fast body JSON-equal to oracle body, or (fast declined
	// AND oracle would have produced the same value through its own path).
	cases := []struct {
		name string
		raw  string
		fast bool // expected fast-path acceptance
	}{
		{"plain string", `{"model":"smart","input":"hello"}`, true},
		{"empty string", `{"model":"smart","input":""}`, true},
		{"null input", `{"model":"smart","input":null}`, true},
		{"missing input", `{"model":"smart"}`, false},
		{"empty input array", `{"model":"smart","input":[]}`, true},
		{"instructions only", `{"model":"smart","instructions":"be terse","input":"hi"}`, true},
		{"instructions empty", `{"model":"smart","instructions":"","input":"hi"}`, true},
		{"instructions null", `{"model":"smart","instructions":null,"input":"hi"}`, true},
		{"text only message", `{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"q1"}]}]}`, true},
		{"multi text parts concat", `{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"a"},{"type":"input_text","text":"b"},{"type":"output_text","text":"c"}]}]}`, true},
		{"default role", `{"model":"smart","input":[{"type":"message","content":[{"type":"input_text","text":"x"}]}]}`, true},
		{"empty content array", `{"model":"smart","input":[{"type":"message","role":"user","content":[]}]}`, true},
		{"content string form", `{"model":"smart","input":[{"type":"message","role":"user","content":"direct"}]}`, false},
		{"missing content", `{"model":"smart","input":[{"type":"message","role":"user"}]}`, true},
		{"null content", `{"model":"smart","input":[{"type":"message","role":"user","content":null}]}`, true},
		{"image string form", `{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"look"},{"type":"input_image","image_url":"https://example.invalid/a.png"}]}]}`, true},
		{"image object form", `{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":{"url":"https://example.invalid/b.png"}}]}]}`, true},
		{"image object with detail", `{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":{"url":"https://example.invalid/c.png","detail":"high"}}]}]}`, true},
		{"image no text", `{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"image_url","image_url":"https://example.invalid/d.png"}]}]}`, true},
		{"image with empty type", `{"model":"smart","input":[{"type":"message","role":"user","content":[{"image_url":"https://example.invalid/e.png"}]}]}`, true},
		{"image with empty type and text", `{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"","text":"caption","image_url":"https://example.invalid/f.png"}]}]}`, true},
		{"image empty url", `{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":""}]}]}`, true},
		{"type image bare", `{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"image","image_url":{"url":"https://example.invalid/e.png"}}]}]}`, true},
		{"function_call", `{"model":"smart","input":[{"type":"function_call","call_id":"call_1","name":"read","arguments":"{\"path\":\"f<1>\"}"}]}`, true},
		{"function_call output", `{"model":"smart","input":[{"type":"function_call_output","call_id":"call_1","output":"result text"}]}`, true},
		{"function_call empty args", `{"model":"smart","input":[{"type":"function_call","call_id":"c","name":"f"}]}`, true},
		// A reasoning item carrying only the type is dropped; one carrying
		// `summary` (a member the item struct does not declare) declines,
		// because the fast path admits only known item members.
		{"reasoning dropped", `{"model":"smart","input":[{"type":"reasoning"}]}`, true},
		{"reasoning with summary", `{"model":"smart","input":[{"type":"reasoning","summary":"thinking"}]}`, false},
		{"unknown dropped", `{"model":"smart","input":[{"type":"computer_call","call_id":"x"}]}`, true},
		{"mixed sequence", `{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"q"}]},{"type":"function_call","call_id":"c1","name":"f","arguments":"{}"},{"type":"function_call","call_id":"c2","name":"g","arguments":"{}"},{"type":"function_call_output","call_id":"c1","output":"r1"},{"type":"message","role":"assistant","content":[{"type":"output_text","text":"done"}]}]}`, true},
		{"escaped text", `{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"line\nbreak \"q\" \\ slash"}]}]}`, true},
		{"unicode text", `{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"café — ünïcode ✓"}]}]}`, true},
		{"sampling heads", `{"model":"smart","temperature":0.7,"top_p":0.9,"presence_penalty":0.1,"frequency_penalty":-0.2,"max_output_tokens":512,"reasoning_effort":"high","stream":true,"input":"x"}`, true},
		{"null sampling heads", `{"model":"smart","temperature":null,"max_output_tokens":null,"stream":false,"input":"x"}`, true},
		{"thinking object", `{"model":"smart","thinking":{"type":"enabled","budget_tokens":1024},"input":"x"}`, true},
		{"thinking null", `{"model":"smart","thinking":null,"input":"x"}`, true},
		{"reasoning effort object declines", `{"model":"smart","reasoning":{"effort":"low"},"input":"x"}`, false},
		{"unknown top keys ignored", `{"model":"smart","previous_response_id":"resp_1","store":true,"metadata":{"a":1},"text":{"format":"json"},"input":"x"}`, true},
		{"unknown item keys ignored (id)", `{"model":"smart","input":[{"type":"message","id":"m1","role":"user","content":[{"type":"input_text","text":"x"}]}]}`, true},
		{"ignored top fields", `{"model":"smart","previous_response_id":"r1","store":true,"metadata":{"a":1},"text":{"format":"json"},"input":"x"}`, true},
		{"explicit max_output_tokens 0", `{"model":"smart","max_output_tokens":0,"input":"x"}`, true},
		// Declined shapes: the fast path must fall back, and the oracle must
		// produce its own extraction. The parity assertion below still holds
		// (fallback output equals oracle output by construction); these pin
		// that the fast path does NOT accept them.
		{"extra part member", `{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"x","annotations":[]}]}]}`, false},
		{"unknown part type", `{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_file","file_id":"f"}]}]}`, false},
		{"arguments object", `{"model":"smart","input":[{"type":"function_call","call_id":"c","name":"f","arguments":{"a":1}}]}`, false},
		{"output object", `{"model":"smart","input":[{"type":"function_call_output","call_id":"c","output":{"a":1}}]}`, false},
		{"role not string", `{"model":"smart","input":[{"type":"message","role":7,"content":"x"}]}`, false},
		{"duplicate input", `{"model":"smart","input":"a","input":"b"}`, false},
		{"duplicate model", `{"model":"smart","model":"work","input":"x"}`, false},
		// encoding/json folds member names case-insensitively, so a folded
		// spelling decodes into the same field. The span walk sees two
		// distinct members and cannot know which one the oracle kept.
		{"case-folded model", `{"MODEL":"smart","input":"x"}`, false},
		{"case-folded input", `{"model":"smart","INPUT":"x"}`, false},
		{"case-folded instructions", `{"model":"smart","INSTRUCTIONS":"be terse","input":"x"}`, false},
		{"case-folded temperature", `{"model":"smart","TEMPERATURE":0.5,"input":"x"}`, false},
		{"case-folded stream", `{"model":"smart","STREAM":true,"input":"x"}`, false},
		{"case-folded store", `{"model":"smart","STORE":true,"input":"x"}`, false},
		{"case-folded reasoning effort", `{"model":"smart","REASONING_EFFORT":"high","input":"x"}`, false},
		// A mistyped member the oracle ignores is still a DECODE ERROR
		// there: previous_response_id is a string and store a *bool.
		{"previous_response_id not string", `{"model":"smart","previous_response_id":7,"input":"x"}`, false},
		{"store not bool", `{"model":"smart","store":"yes","input":"x"}`, false},
		// The oracle decodes EVERY member of the item struct for EVERY
		// item type, so a mistyped id or content errors there whatever the
		// item's type is.
		{"item id not string", `{"model":"smart","input":[{"type":"message","id":7,"role":"user","content":[{"type":"input_text","text":"x"}]}]}`, false},
		{"function_call id not string", `{"model":"smart","input":[{"type":"function_call","id":7,"call_id":"c","name":"f","arguments":"{}"}]}`, false},
		{"function_call content not array", `{"model":"smart","input":[{"type":"function_call","call_id":"c","name":"f","arguments":"{}","content":"x"}]}`, false},
		{"reasoning id not string", `{"model":"smart","input":[{"type":"reasoning","id":7}]}`, false},
		{"unknown item content not array", `{"model":"smart","input":[{"type":"computer_call","content":"x"}]}`, false},
		{"duplicate item id", `{"model":"smart","input":[{"type":"message","id":"a","id":"b","role":"user","content":[]}]}`, false},
		{"duplicate part text", `{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"a","text":"b"}]}]}`, false},
		{"model not string", `{"model":7,"input":"x"}`, false},
		{"stream not bool", `{"model":"smart","stream":"yes","input":"x"}`, false},
		{"temperature string", `{"model":"smart","temperature":"warm","input":"x"}`, false},
		{"max_output_tokens float", `{"model":"smart","max_output_tokens":12.5,"input":"x"}`, false},
		{"escaped type key", `{"model":"smart","input":[{"ty\u0070e":"message","role":"user","content":[{"type":"input_text","text":"x"}]}]}`, false},
		{"case-folded type key", `{"model":"smart","input":[{"Type":"message","role":"user","content":"x"}]}`, false},
		{"input is number", `{"model":"smart","input":42}`, false},
		{"input is object", `{"model":"smart","input":{"type":"message"}}`, false},
		{"non-object item", `{"model":"smart","input":["just a string"]}`, false},
		{"image url is number", `{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":42}]}]}`, false},
		{"image object extra member", `{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":{"url":"https://e/i.png","extra":1}}]}]}`, false},
		{"many turns", "PLACEHOLDER", true}, // replaced below with generated body
	}
	for i := range cases {
		if cases[i].raw == "PLACEHOLDER" {
			cases[i].raw = string(largeResponsesInboundBody())
		}
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			raw := []byte(tc.raw)
			// Oracle: decode + translate + encode, exactly as the handlers
			// used to run it.
			var req responsesRequest
			oracleErr := json.Unmarshal(raw, &req)
			var oracleBody []byte
			var oracleChat *ChatCompletionRequest
			if oracleErr == nil {
				oracleChat, oracleErr = toChatCompletionRequest(&req)
			}
			if oracleErr == nil {
				oracleBody, oracleErr = buildChatBody(oracleChat)
			}
			// Fast path.
			_, fastBody, fastChat, fastTokens, fastOK := spanTranslateResponses(raw)
			if fastOK != tc.fast {
				t.Errorf("fast OK = %v, want %v", fastOK, tc.fast)
				// Still verify parity through the fallback wrapper below.
			}
			// End-to-end: responsesInboundTranslate (fast path + oracle
			// fallback) must match the oracle whenever the oracle succeeds,
			// and must fail whenever the oracle fails.
			m, body, chat, tokens, err := responsesInboundTranslate(raw)
			if oracleErr != nil {
				if err == nil {
					t.Fatalf("oracle failed (%v) but inboundTranslate succeeded with body %s", oracleErr, body)
				}
				return
			}
			if err != nil {
				t.Fatalf("oracle succeeded but inboundTranslate failed: %v", err)
			}
			if m != req.Model {
				t.Errorf("model = %q, oracle %q", m, req.Model)
			}
			if !jsonEqual(t, body, oracleBody) {
				t.Errorf("inbound body differs from oracle:\nfast   = %s\noracle = %s", body, oracleBody)
			}
			if tokens != estimateTokens(oracleChat) {
				t.Errorf("tokens = %d, oracle %d", tokens, estimateTokens(oracleChat))
			}
			if fastOK {
				if !jsonEqual(t, fastBody, oracleBody) {
					t.Errorf("fast body differs from oracle:\nfast   = %s\noracle = %s", fastBody, oracleBody)
				}
				if fastTokens != tokens || fastChat.Model != chat.Model {
					t.Errorf("fast tokens/model mismatch: %d/%q vs %d/%q", fastTokens, fastChat.Model, tokens, chat.Model)
				}
				// The fast body is built by the same buildChatBody, so it is
				// byte-identical to the oracle's, not merely JSON-equal.
				if string(fastBody) != string(oracleBody) {
					t.Errorf("fast body not byte-identical to oracle:\nfast   = %s\noracle = %s", fastBody, oracleBody)
				}
			}
		})
	}
}

// TestResponsesInboundSpanDeclinesMistyped pins the decline behaviour on
// shapes where the oracle FAILS: the fast path must decline (not succeed
// with a wrong body), so the caller answers the same 400 the decode used to.
// The HTTP status is the handlers' business; here the unit is the translator
// pair (fast declines ⇒ oracle error class surfaces through
// responsesInboundTranslate).
func TestResponsesInboundSpanDeclinesMistyped(t *testing.T) {
	cases := []string{
		`{"model":"smart","input":[{"type":"message","role":7,"content":"x"}]}`,
		`{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":9}]}]}`,
		`{"model":"smart","temperature":"warm","input":"x"}`,
		`{"model":"smart","input":[{"type":"function_call","call_id":"c","name":"f","arguments":42}]}`,
		`{"model":"smart","input":[{"type":"function_call_output","call_id":"c","output":true}]}`,
		`{"model":"smart","input":42}`,
		`{"model":true,"input":"x"}`,
		`not json`,
		``,
		`{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":{"url":5}}]}]}`,
	}
	for _, raw := range cases {
		if _, _, _, _, ok := spanTranslateResponses([]byte(raw)); ok {
			t.Errorf("%q: fast path accepted a mistyped shape", raw)
		}
		if _, _, _, _, err := responsesInboundTranslate([]byte(raw)); err == nil {
			t.Errorf("%q: oracle fallback succeeded where the decode fails", raw)
		}
	}
}

// responsesInboundDiffSeeds is the shape matrix the differential walk
// composes from: a valid head, and one shape family at a time placed after
// it. Every composition must satisfy the fast path's parity contract.
func responsesInboundDiffSeeds() []string {
	head := `{"model":"smart"`
	parts := []string{
		``,
		`,"instructions":"sys"`,
		`,"instructions":""`,
		`,"instructions":null`,
		`,"temperature":0.5`,
		`,"temperature":null`,
		`,"temperature":1e3`,
		`,"temperature":-0.0`,
		`,"top_p":0`,
		`,"presence_penalty":-1`,
		`,"frequency_penalty":2`,
		`,"max_output_tokens":512`,
		`,"max_output_tokens":null`,
		`,"max_output_tokens":0`,
		`,"max_output_tokens":-3`,
		`,"stream":true`,
		`,"stream":false`,
		`,"stream":null`,
		`,"reasoning_effort":"low"`,
		`,"reasoning_effort":null`,
		`,"thinking":{"type":"enabled","budget_tokens":1024}`,
		`,"thinking":null`,
		`,"previous_response_id":"resp_1"`,
		`,"previous_response_id":null`,
		`,"store":true`,
		`,"store":null`,
		`,"metadata":{"a":1}`,
		`,"reasoning":{"effort":"high"}`,
		`,"text":{"format":"json"}`,
		`,"zz_unknown":5`,
		`,"zz_unknown":{"deep":[1,2,{"k":null}]}`,
	}
	bodies := make([]string, 0, len(parts)*8)
	for _, p := range parts {
		inputs := []string{
			`"input":"hello"`,
			`"input":""`,
			`"input":null`,
			`"input":[]`,
			`"input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"q1"}]}]`,
			`"input":[{"type":"function_call","call_id":"c","name":"f","arguments":"{}"}]`,
			`"input":[{"type":"function_call_output","call_id":"c","output":"r"}]`,
			`"input":[{"type":"reasoning"}]`,
		}
		for _, in := range inputs {
			bodies = append(bodies, head+p+","+in+"}")
		}
	}
	// Whitespace, key order and member duplication variants of one body.
	base := `{"model":"smart","instructions":"sys","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"a"}]}]}`
	bodies = append(bodies,
		"{ \"model\" : \"smart\" ,\n\t\"input\" : [ ] }",
		`{"input":[],"model":"smart"}`,
		base,
		`{"model":"smart","input":[],"model":"work"}`,
		`{"model":"smart","input":null,"instructions":"x","instructions":"y"}`,
		`{"model":"smart","input":"a","input":"b"}`,
		`{"model":"smart","input":"a","INPUT":"b"}`,
		`{"MODEL":"smart","input":"a"}`,
		`{"model":"smart","input":[{"Type":"message","role":"user","content":[]}]}`,
		`{"model":"smart","input":[{"type":"message","role":"user","content":[{"TYPE":"input_text","text":"a"}]}]}`,
		`{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"a"}],"zz":1}]}`,
		`{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_text","text":"a","zz":1}]}]}`,
		`{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":{"url":"u","detail":"high"}}]}]}`,
		`{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":{"URL":"u"}}]}]}`,
		`{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":{}}]}]}`,
		`{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":null}]}]}`,
		`{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_image"}]}]}`,
		`{"model":"smart","input":[{"type":"message","role":"user","content":[{"type":"input_image","image_url":""}]}]}`,
		`{"model":"smart","input":[{"type":"function_call","call_id":"c","name":"f","arguments":"{}","id":"x"}]}`,
		`{"model":"smart","input":[{"type":"function_call","call_id":"c","name":"f","arguments":null}]}`,
		`{"model":"smart","input":[{"type":"function_call_output","call_id":"c","output":null}]}`,
		`{"model":"smart","input":[{"type":"weird"}]}`,
		`{"model":"smart","input":[null]}`,
		`{"model":"smart","input":[[]]}`,
		`{"model":"smart","input":["plain"]}`,
		`{"model":"smart","input":[{"type":"message"}]}`,
		`{"model":"smart","input":[{"type":"message","role":null}]}`,
		`{"model":"smart","input":[{"type":"message","role":"user","content":{}}]}`,
		`{"model":"smart","input":[{"type":"message","role":"user","content":"text"}]}`,
		// Oracle-boundary seeds: a mistyped member the oracle's item decode
		// rejects whatever the item's type is must make the fast path decline,
		// not translate.
		`{"model":"smart","input":[{"type":"reasoning","arguments":5}]}`,
		`{"model":"smart","input":[{"type":"function_call","call_id":"c","name":"f","arguments":"{}","output":5}]}`,
		`{"model":"smart","input":[{"type":"reasoning","content":"x"}]}`,
		`{"model":"smart","input":[{"type":"message","role":7}]}`,
		`{"model":"smart","input":[{"type":"message","call_id":7}]}`,
		`{"model":"smart","input":[{"type":"message","name":7}]}`,
	)
	return bodies
}

// TestResponsesInboundSpanDifferential walks a composed shape matrix and
// asserts the fast path's parity contract on every one: whenever the fast
// path accepts a body, the oracle it replaces must produce the identical
// bytes, so no accepted shape silently changes the forwarded request. The
// wrapper's fallback then covers the rest, which the table test pins.
func TestResponsesInboundSpanDifferential(t *testing.T) {
	accepted := 0
	for _, raw := range responsesInboundDiffSeeds() {
		raw := []byte(raw)
		_, fastBody, _, fastTokens, ok := spanTranslateResponses(raw)
		if !ok {
			continue
		}
		accepted++
		var req responsesRequest
		if err := json.Unmarshal(raw, &req); err != nil {
			t.Fatalf("fast accepted but oracle decode failed: %q", raw)
		}
		oracleChat, err := toChatCompletionRequest(&req)
		if err != nil {
			t.Fatalf("fast accepted but oracle items failed: %q", raw)
		}
		oracleBody, err := buildChatBody(oracleChat)
		if err != nil {
			t.Fatalf("fast accepted but oracle encode failed: %q", raw)
		}
		if string(fastBody) != string(oracleBody) {
			t.Fatalf("fast body differs from oracle:\nfast   = %s\noracle = %s\nraw    = %s", fastBody, oracleBody, raw)
		}
		if fastTokens != estimateTokens(oracleChat) {
			t.Fatalf("fast tokens = %d, oracle %d for %q", fastTokens, estimateTokens(oracleChat), raw)
		}
	}
	// The walk must actually exercise the fast path: a matrix that every
	// shape declined would hide a divergence behind the fallback.
	if accepted < 20 {
		t.Fatalf("fast path accepted %d of %d matrix shapes, want it exercised", accepted, len(responsesInboundDiffSeeds()))
	}
}

func TestResponsesReasoningEffortAndThinkingForwarding(t *testing.T) {
	raw := []byte(`{"model":"smart","reasoning":{"effort":"high"},"thinking":{"type":"enabled","budget_tokens":1024},"input":"x"}`)
	_, body, chat, _, err := responsesInboundTranslate(raw)
	if err != nil {
		t.Fatalf("translate: %v", err)
	}
	if chat == nil || chat.ReasoningEffort == nil || *chat.ReasoningEffort != "high" {
		t.Fatalf("reasoning effort not extracted: %+v", chat)
	}
	if want := `{"type":"enabled","budget_tokens":1024}`; string(chat.Thinking) != want {
		t.Fatalf("chat thinking = %s, want %s", chat.Thinking, want)
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal(body, &doc); err != nil {
		t.Fatalf("body is not JSON: %v\n%s", err, body)
	}
	if got := string(doc["reasoning_effort"]); got != `"high"` {
		t.Fatalf("body reasoning_effort = %s, want \"high\"", got)
	}
	if got := string(doc["thinking"]); got != `{"type":"enabled","budget_tokens":1024}` {
		t.Fatalf("body thinking = %s, want the raw control object", got)
	}
}
