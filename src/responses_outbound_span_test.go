package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
)

// jsonEqualBody reports whether two JSON documents decode to equal values.
func jsonEqualBody(t *testing.T, a, b []byte) bool {
	t.Helper()
	var va, vb interface{}
	if err := json.Unmarshal(a, &va); err != nil {
		t.Fatalf("span output not valid JSON: %v\n%s", err, a)
	}
	if err := json.Unmarshal(b, &vb); err != nil {
		t.Fatalf("oracle output not valid JSON: %v\n%s", err, b)
	}
	return reflect.DeepEqual(va, vb)
}

// paritySpanCase asserts span == oracle (JSON-equal) for one body, and
// pins whether the span path took it.
func paritySpanCase(t *testing.T, name, body, wantSpanBody string, wantSpan bool) {
	t.Helper()
	got, err := chatBodyToResponses([]byte(body), "m")
	if err != nil {
		t.Fatalf("%s: chatBodyToResponses err %v", name, err)
	}
	oracle, oerr := chatBodyToResponsesDecode([]byte(body), "m")
	if oerr != nil {
		t.Fatalf("%s: oracle err %v", name, oerr)
	}
	if !jsonEqualBody(t, got, oracle) {
		t.Errorf("%s: span != oracle\nspan:   %s\noracle: %s", name, got, oracle)
	}
	if wantSpanBody != "" && string(got) != wantSpanBody {
		t.Errorf("%s: span bytes = %s, want %s", name, got, wantSpanBody)
	}
	_, _, tookSpan := chatBodyToResponsesSpan([]byte(body), "m")
	if tookSpan != wantSpan {
		t.Errorf("%s: took span = %v, want %v", name, tookSpan, wantSpan)
	}
}

func TestChatBodyToResponsesSpanParity(t *testing.T) {
	cases := []struct {
		name     string
		body     string
		wantSpan bool
	}{
		{"system-first", `{"model":"m","messages":[{"role":"system","content":"be terse"},{"role":"user","content":"hello"}]}`, true},
		{"system-empty-no-instructions", `{"model":"m","messages":[{"role":"system","content":""},{"role":"user","content":"hi"}]}`, true},
		{"system-parts", `{"model":"m","messages":[{"role":"system","content":[{"type":"text","text":"ab"},{"type":"text","text":"cd"}]},{"role":"user","content":"hi"}]}`, true},
		{"multi-turn-text", `{"model":"m","messages":[{"role":"user","content":"one"},{"role":"assistant","content":"two"},{"role":"user","content":"three"}]}`, true},
		{"assistant-toolcalls-id", `{"model":"m","messages":[{"role":"user","content":"run"},{"role":"assistant","content":"","tool_calls":[{"id":"c1","function":{"name":"bash","arguments":"{\"command\":\"ls\"}"}}]},{"role":"tool","tool_call_id":"c1","content":"a.txt"}]}`, true},
		{"assistant-toolcalls-noid", `{"model":"m","messages":[{"role":"assistant","tool_calls":[{"function":{"name":"bash","arguments":"{}"}}]}]}`, true},
		{"assistant-text-and-tools", `{"model":"m","messages":[{"role":"assistant","content":"calling","tool_calls":[{"id":"c9","function":{"name":"read","arguments":""}}]}]}`, true},
		{"tool-result-empty", `{"model":"m","messages":[{"role":"tool","tool_call_id":"c1","content":""}]}`, true},
		{"tool-result-no-id", `{"model":"m","messages":[{"role":"tool","content":"out"}]}`, true},
		{"tool-result-parts", `{"model":"m","messages":[{"role":"tool","tool_call_id":"c1","content":[{"type":"text","text":"a"},{"type":"text","text":"b"}]}]}`, true},
		{"multimodal-string", `{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"look"},{"type":"image_url","image_url":{"url":"http://x/y.png"}}]}]}`, true},
		{"multimodal-object", `{"model":"m","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"data:image/png;base64,AA"}}]}]}`, true},
		{"multimodal-mixed-emptytext", `{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":""},{"type":"text","text":"hi"}]}]}`, true},
		{"tools-envelope", `{"model":"m","messages":[{"role":"user","content":"go"}],"tools":[{"type":"function","function":{"name":"bash","description":"d","parameters":{"type":"object"}}}]}`, true},
		{"tools-flat", `{"model":"m","messages":[],"tools":[{"type":"function","name":"bash","description":"d","parameters":{"type":"object"}}]}`, true},
		{"tools-flat-no-type", `{"model":"m","messages":[],"tools":[{"name":"bash"}]}`, true},
		{"tools-nonfunction-dropped", `{"model":"m","messages":[],"tools":[{"type":"retrieval","name":"r"},{"type":"function","name":"bash"}]}`, true},
		{"tools-emptyname-skipped", `{"model":"m","messages":[],"tools":[{"type":"function","function":{"description":"no name"}}]}`, true},
		{"tools-params-envelope-only", `{"model":"m","messages":[],"tools":[{"type":"function","function":{"name":"bash","parameters":{"a":1}}}]}`, true},
		{"max-tokens", `{"model":"m","max_tokens":64,"messages":[]}`, true},
		{"max-tokens-neg", `{"model":"m","max_tokens":-5,"messages":[]}`, true},
		{"reasoning-effort", `{"model":"m","reasoning_effort":"high","messages":[]}`, true},
		{"reasoning-null", `{"model":"m","reasoning_effort":null,"messages":[]}`, true},
		{"thinking-object", `{"model":"m","messages":[],"thinking":{"type":"enabled","budget_tokens":1024}}`, true},
		{"thinking-null", `{"model":"m","messages":[],"thinking":null}`, true},
		{"temperature", `{"model":"m","messages":[],"temperature":0.7}`, true},
		{"top-p", `{"model":"m","messages":[],"top_p":0.9}`, true},
		{"temp-and-top-p", `{"model":"m","messages":[],"temperature":0,"top_p":1}`, true},
		{"stream-true", `{"model":"m","stream":true,"messages":[]}`, true},
		{"stream-false", `{"model":"m","stream":false,"messages":[]}`, true},
		{"empty-messages", `{"model":"m","messages":[]}`, true},
		{"no-messages", `{"model":"m"}`, true},
		{"empty-user-content", `{"model":"m","messages":[{"role":"user","content":""}]}`, true},
		{"null-content", `{"model":"m","messages":[{"role":"user","content":null}]}`, true},
		{"absent-content", `{"model":"m","messages":[{"role":"user"}]}`, true},
		{"absent-role", `{"model":"m","messages":[{"content":"hi"}]}`, true},
		{"weird-role", `{"model":"m","messages":[{"role":"developer","content":"hi"}]}`, true},
		{"name-member-ignored", `{"model":"m","messages":[{"role":"user","name":"bob","content":"hi"}]}`, true},
		{"empty-object", `{}`, true},
		{"html-chars", `{"model":"m","messages":[{"role":"user","content":"a<b>c&d"}]}`, true},
		{"unicode-escapes", "{\"model\":\"m\",\"messages\":[{\"role\":\"user\",\"content\":\"caf\\u00e9\"}]}", true},
		// Declined shapes -> oracle bytes unchanged.
		{"decline-dup-messages", `{"model":"m","messages":[{"role":"user","content":"a"}],"messages":[{"role":"user","content":"b"}]}`, false},
		{"decline-messages-not-array", `{"model":"m","messages":null}`, false},
		{"decline-content-part-extra-member", `{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"hi","cache_control":{}}]}]}`, false},
	}
	for _, c := range cases {
		paritySpanCase(t, c.name, c.body, "", c.wantSpan)
	}
	paritySpanCase(t, "byte-exact-empty", `{"model":"m","messages":[]}`,
		`{"input":[],"model":"m"}`, true)
}

// TestChatBodyToResponsesSpanToolDecodeOrder pins the decode-order parity the
// dropped-tool case exposed: the oracle decodes every member of EVERY tools
// entry before it drops any non-function tool, so a bad-typed member on an
// entry the span walk would splice away is still a decode error there. The
// span path must decline (and inherit the oracle's error), never succeed.
func TestChatBodyToResponsesSpanToolDecodeOrder(t *testing.T) {
	for _, body := range []string{
		`{"model":"m","messages":[],"tools":[{"type":"retrieval","name":{}}]}`,
		`{"model":"m","messages":[],"tools":[{"type":"0000","name":{}}]}`,
		`{"model":"m","messages":[],"tools":[{"type":"retrieval","name":"r","description":[]}]}`,
		`{"model":"m","messages":[],"tools":[{"type":"retrieval","function":{"name":1}}]}`,
		`{"model":"m","messages":[],"tools":[{"type":"retrieval","function":{"description":{}}}]}`,
	} {
		got, gerr := chatBodyToResponses([]byte(body), "m")
		_, werr := chatBodyToResponsesDecode([]byte(body), "m")
		if gerr == nil {
			t.Errorf("body %s: span succeeded with %s, want the oracle's decode error", body, got)
			continue
		}
		if gerr.Error() != werr.Error() {
			t.Errorf("body %s: err %q != oracle %q", body, gerr, werr)
		}
		if _, _, ok := chatBodyToResponsesSpan([]byte(body), "m"); ok {
			t.Errorf("body %s: span took it, want decline", body)
		}
	}
}

// TestChatBodyToResponsesSpanGarbage pins the error fall-through: unparseable
// bodies error identically to the oracle.
func TestChatBodyToResponsesSpanGarbage(t *testing.T) {
	for _, body := range []string{
		``, `not json`, `{"messages":`, `[1,2]`, `{"model":}`, `{"messages":[{"role":"user","content":}]}`, `{"max_tokens":"x","messages":[]}`, `{"model":"m","messages":[{"role":"user","content":42}]}`, `{"model":"m","messages":[{"role":7,"content":"hi"}]}`, `{"model":"m","messages":[{"role":"user","content":[{"type":"image_url","image_url":7}]}]}`, `{"model":"m","max_tokens":64.5,"messages":[]}`, `{"model":"m","stream":"yes","messages":[]}`, `{"model":"m","messages":["hi"]}`,
	} {
		got, gerr := chatBodyToResponses([]byte(body), "m")
		want, werr := chatBodyToResponsesDecode([]byte(body), "m")
		if (gerr == nil) != (werr == nil) {
			t.Errorf("body %q: err mismatch got=%v want=%v", body, gerr, werr)
			continue
		}
		if gerr == nil && !bytes.Equal(got, want) && !jsonEqualBody(t, got, want) {
			t.Errorf("body %q: outputs differ\n got %s\nwant %s", body, got, want)
		}
		if gerr != nil && gerr.Error() != werr.Error() {
			t.Errorf("body %q: err %q != oracle %q", body, gerr, werr)
		}
	}
	func() {
		defer func() {
			if recover() != nil {
				t.Errorf("empty body panicked")
			}
		}()
		_, _ = chatBodyToResponses([]byte{}, "m")
	}()
}

// TestChatBodyToResponsesSpanLargeBody is the parity twin of the bench
// fixture: the span path must take the big body and stay JSON-equal.
func TestChatBodyToResponsesSpanLargeBody(t *testing.T) {
	body := benchRespBody()
	if _, _, ok := chatBodyToResponsesSpan(body, "some-model"); !ok {
		t.Fatal("span path declined the benchmark body")
	}
	got, err := chatBodyToResponses(body, "some-model")
	if err != nil {
		t.Fatal(err)
	}
	oracle, err := chatBodyToResponsesDecode(body, "some-model")
	if err != nil {
		t.Fatal(err)
	}
	if !jsonEqualBody(t, got, oracle) {
		t.Fatal("large body: span != oracle")
	}
}

// FuzzChatBodyToResponsesSpanParity fuzzes span-vs-oracle equality: any
// input the span path takes must decode equal to the oracle, and error
// presence must match.
func FuzzChatBodyToResponsesSpanParity(f *testing.F) {
	seeds := []string{
		`{"model":"m","messages":[{"role":"system","content":"s"},{"role":"user","content":"hi"}]}`,
		`{"model":"m","messages":[{"role":"assistant","tool_calls":[{"id":"c1","function":{"name":"bash","arguments":"{}"}}]}]}`,
		`{"model":"m","messages":[{"role":"tool","tool_call_id":"c1","content":"out"}],"tools":[{"type":"function","name":"bash","parameters":{"type":"object"}}]}`,
		`{"model":"m","stream":true,"max_tokens":10,"reasoning_effort":"low","messages":[]}`,
		`{"model":"m","messages":[{"role":"user","content":[{"type":"image_url","image_url":{"url":"http://x"}}]}]}`,
		`garbage`, `{}`, `{"messages":null}`, `{"max_tokens":1.5}`,
	}
	for _, s := range seeds {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, body string) {
		got, gerr := chatBodyToResponses([]byte(body), "m")
		want, werr := chatBodyToResponsesDecode([]byte(body), "m")
		if (gerr == nil) != (werr == nil) {
			t.Fatalf("err mismatch on %q: got %v want %v", body, gerr, werr)
		}
		if gerr != nil {
			return
		}
		var vg, vw interface{}
		if err := json.Unmarshal(got, &vg); err != nil {
			t.Fatalf("span output invalid on %q: %v\n%s", body, err, got)
		}
		if err := json.Unmarshal(want, &vw); err != nil {
			t.Fatalf("oracle output invalid on %q: %v", body, err)
		}
		if !reflect.DeepEqual(vg, vw) {
			t.Fatalf("span != oracle on %q\nspan:   %s\noracle: %s", body, got, want)
		}
	})
}

// benchRespBody builds the production-shaped large body (~1.8MB, many
// messages, tool calls/results, tools array) for chatBodyToResponses.
func benchRespBody() []byte {
	var b strings.Builder
	b.Grow(1_900_000)
	b.WriteString(`{"model":"work","stream":true,"max_tokens":8192,"reasoning_effort":"high","messages":[`)
	b.WriteString(`{"role":"system","content":"You are a coding assistant. Follow instructions precisely."}`)
	chunk := strings.Repeat("The quick brown fox jumps over the lazy dog. ", 40) // ~1800B
	for i := 0; i < 80; i++ {
		fmt.Fprintf(&b, `,{"role":"user","content":%q}`, chunk)
		fmt.Fprintf(&b, `,{"role":"assistant","content":%q,"tool_calls":[{"id":"call_%d","type":"function","function":{"name":"bash","arguments":"{\"command\":\"ls -la\",\"timeout\":30}"}}]}`, chunk, i)
		fmt.Fprintf(&b, `,{"role":"tool","tool_call_id":"call_%d","content":%q}`, i, chunk)
	}
	b.WriteString(`],"tools":[`)
	for i := 0; i < 12; i++ {
		if i > 0 {
			b.WriteString(",")
		}
		fmt.Fprintf(&b, `{"type":"function","function":{"name":"tool_%d","description":"does tool %d things with parameters and docs","parameters":{"type":"object","properties":{"path":{"type":"string"},"n":{"type":"integer"}},"required":["path"]}}}`, i, i)
	}
	b.WriteString(`]}`)
	return []byte(b.String())
}

var benchRespSink []byte

func BenchmarkChatBodyToResponsesLarge(b *testing.B) {
	body := benchRespBody()
	out, err := chatBodyToResponses(body, "some-model")
	if err != nil {
		b.Fatal(err)
	}
	benchRespSink = out
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := chatBodyToResponses(body, "some-model")
		if err != nil {
			b.Fatal(err)
		}
		benchRespSink = out
	}
}

// BenchmarkChatBodyToResponsesDecodeLarge is the oracle twin of
// BenchmarkChatBodyToResponsesLarge, for the before/after read in one run.
func BenchmarkChatBodyToResponsesDecodeLarge(b *testing.B) {
	body := benchRespBody()
	out, err := chatBodyToResponsesDecode(body, "some-model")
	if err != nil {
		b.Fatal(err)
	}
	benchRespSink = out
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		out, err := chatBodyToResponsesDecode(body, "some-model")
		if err != nil {
			b.Fatal(err)
		}
		benchRespSink = out
	}
}
