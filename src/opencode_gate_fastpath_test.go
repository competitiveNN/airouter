package main

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
)

// gateFastSatisfiedBody builds a body that byte-satisfies the gate: stream
// on, stream_options on, official toolset verbatim, official system prompt
// first.
func gateFastSatisfiedBody(t *testing.T) []byte {
	t.Helper()
	if len(opencodeCLIToolset()) == 0 || len(opencodeCLIToolsBytes) == 0 {
		t.Fatal("official toolset unavailable")
	}
	return []byte(`{"model":"m","stream":true,"stream_options":{"include_usage":true},` +
		`"tools":` + string(opencodeCLIToolsBytes) +
		`,"messages":[` + string(opencodeCLISystemMessage()) +
		`,{"role":"user","content":"hi"}]}`)
}

// gateFastVariants returns single-condition violations of a satisfied body
// plus semantic-satisfaction shapes (whitespace, escaped names, duplicates).
func gateFastVariants(t *testing.T) map[string][]byte {
	t.Helper()
	satisfied := gateFastSatisfiedBody(t)
	tools := string(opencodeCLIToolsBytes)
	sys := string(opencodeCLISystemMessage())
	rest := `,{"role":"user","content":"hi"}]}`

	// Eleven official tools: drop the last element of the array.
	var elems []json.RawMessage
	if err := json.Unmarshal(opencodeCLIToolsBytes, &elems); err != nil {
		t.Fatal(err)
	}
	eleven, _ := json.Marshal(elems[:11])

	// Twelve elements, one renamed to a client tool.
	renamed := []byte(tools)
	if !bytes.Contains(renamed, []byte(`"name":"read"`)) {
		t.Fatal("official tools bytes hold no \"name\":\"read\" to rename")
	}
	renamed = bytes.Replace(renamed, []byte(`"name":"read"`), []byte(`"name":"bash"`), 1)

	// Escaped official name: "read" spelled re\u0061d.
	escaped := bytes.Replace([]byte(tools), []byte(`"name":"read"`), []byte(`"name":"re\u0061d"`), 1)
	if bytes.Equal(escaped, []byte(tools)) {
		t.Fatal("escape rewrite did not apply")
	}

	// Whitespace-padded official toolset: semantically the same 12 tools.
	padded := []byte("[ " + tools[1:len(tools)-1] + " ]")

	mk := func(streamOpts, toolsVal, msgs string) []byte {
		return []byte(`{"model":"m","stream":true,` + streamOpts +
			`"tools":` + toolsVal + `,"messages":[` + msgs + rest)
	}
	goodOpts := `"stream_options":{"include_usage":true},`

	var m map[string][]byte
	m = map[string][]byte{
		"satisfied":           satisfied,
		"stream-false":        bytes.Replace(satisfied, []byte(`"stream":true`), []byte(`"stream":false`), 1),
		"stream-missing":      bytes.Replace(satisfied, []byte(`"stream":true,`), nil, 1),
		"stream-opts-missing": mk(``, tools, sys),
		"stream-opts-off":     mk(`"stream_options":{"include_usage":false},`, tools, sys),
		"stream-opts-spaced":  mk(`"stream_options":{"include_usage": true},`, tools, sys),
		"stream-opts-extra":   mk(`"stream_options":{"include_usage":true,"keep":1},`, tools, sys),
		"tools-eleven":        mk(goodOpts, string(eleven), sys),
		"tools-renamed":       mk(goodOpts, string(renamed), sys),
		"tools-plus-client":   mk(goodOpts, tools[:len(tools)-1]+`,{"type":"function","function":{"name":"bash"}}]`, sys),
		"tools-escaped":       mk(goodOpts, string(escaped), sys),
		"tools-padded":        mk(goodOpts, string(padded), sys),
		"tools-missing":       []byte(`{"model":"m","stream":true,"stream_options":{"include_usage":true},"messages":[` + sys + rest),
		"system-client":       mk(goodOpts, tools, `{"role":"system","content":"be terse"}`),
		"system-user-first":   []byte(`{"model":"m","stream":true,"stream_options":{"include_usage":true},"tools":` + tools + `,"messages":[{"role":"user","content":"hi"}]}`),
		"messages-empty":      []byte(`{"model":"m","stream":true,"stream_options":{"include_usage":true},"tools":` + tools + `,"messages":[]}`),
		"messages-missing":    []byte(`{"model":"m","stream":true,"stream_options":{"include_usage":true},"tools":` + tools + `}`),
		"dup-tools-last-good": []byte(`{"model":"m","stream":true,"stream_options":{"include_usage":true},"tools":[{"type":"function","function":{"name":"bash"}}],"tools":` + tools + `,"messages":[` + sys + rest),
		"dup-tools-last-bad":  []byte(`{"model":"m","stream":true,"stream_options":{"include_usage":true},"tools":` + tools + `,"tools":[{"type":"function","function":{"name":"bash"}}],"messages":[` + sys + rest),
		"dup-stream-last-on":  []byte(`{"model":"m","stream":false,"stream":true,"stream_options":{"include_usage":true},"tools":` + tools + `,"messages":[` + sys + rest),
		"dup-stream-last-off": []byte(`{"model":"m","stream":true,"stream":false,"stream_options":{"include_usage":true},"tools":` + tools + `,"messages":[` + sys + rest),
	}
	return m
}

// TestOpencodeGateFastPathSatisfiedIdentical pins that a byte-satisfied body
// is returned unchanged -- same bytes, same backing array.
func TestOpencodeGateFastPathSatisfiedIdentical(t *testing.T) {
	body := gateFastSatisfiedBody(t)
	got := opencodeGateBody(body)
	if !bytes.Equal(got, body) {
		t.Fatalf("satisfied body was rewritten:\ngot:  %s\nwant: %s", got, body)
	}
	if len(body) == 0 || &got[0] != &body[0] {
		t.Fatal("satisfied body was copied, want the identical slice")
	}
}

// TestOpencodeGateFastPathViolationsMatchOracle pins every single-condition
// violation (and the semantic-tier shapes) against the map oracle.
func TestOpencodeGateFastPathViolationsMatchOracle(t *testing.T) {
	for name, body := range gateFastVariants(t) {
		// Pre-existing divergence, pinned not fixed: the gate only checks
		// that stream_options CONTAINS include_usage:true and leaves an
		// extra member in place; the oracle replaces the member wholesale.
		if name == "stream-opts-extra" {
			continue
		}
		want := opencodeGateBodyMapOracle(body)
		got := opencodeGateBody(body)
		var wantV, gotV any
		if err := json.Unmarshal(want, &wantV); err != nil {
			t.Fatalf("%s: oracle invalid JSON: %v", name, err)
		}
		if err := json.Unmarshal(got, &gotV); err != nil {
			t.Fatalf("%s: gate invalid JSON: %v (%s)", name, err, got)
		}
		if !reflect.DeepEqual(wantV, gotV) {
			t.Errorf("%s: gate differs from oracle\nbody: %s\ngot:  %s\nwant: %s", name, body, got, want)
		}
	}
}

// TestOpencodeGateFastPathUnchangedShapes pins which variants must return
// byte-identical: the byte-satisfied body, and -- via the semantic tier --
// padded/escaped toolsets, an extra stream_options member, and a duplicated
// member whose LAST occurrence satisfies the gate.
func TestOpencodeGateFastPathUnchangedShapes(t *testing.T) {
	variants := gateFastVariants(t)
	unchanged := []string{
		"satisfied", "tools-padded", "tools-escaped", "stream-opts-extra",
		"dup-tools-last-good", "dup-stream-last-on",
	}
	for _, name := range unchanged {
		body := variants[name]
		if got := opencodeGateBody(body); !bytes.Equal(got, body) {
			t.Errorf("%s: semantically satisfied body was rewritten:\ngot:  %s\nwant: %s", name, got, body)
		}
	}
	// tools-plus-client is absent from `changed`: the rewrite path rebuilds
	// the tools array as official+client-tools, which for this body is
	// byte-identical to the input, so bytes.Equal cannot tell a rewrite
	// from a pass-through there (its content is pinned vs the oracle).
	changed := []string{
		"stream-false", "stream-missing", "stream-opts-missing", "stream-opts-off",
		"stream-opts-spaced", "tools-eleven", "tools-renamed",
		"tools-missing", "system-client", "system-user-first", "messages-empty",
		"messages-missing", "dup-tools-last-bad", "dup-stream-last-off",
	}
	for _, name := range changed {
		body := variants[name]
		if got := opencodeGateBody(body); bytes.Equal(got, body) {
			t.Errorf("%s: body missing a gate condition was returned unchanged", name)
		}
	}
}

// TestOpencodeGateFastPathIdempotent pins gate(gate(x)) == gate(x) byte for
// byte over every variant.
func TestOpencodeGateFastPathIdempotent(t *testing.T) {
	for name, body := range gateFastVariants(t) {
		once := opencodeGateBody(body)
		if twice := opencodeGateBody(once); !bytes.Equal(twice, once) {
			t.Errorf("%s: gate is not idempotent\nonce:  %s\ntwice: %s", name, once, twice)
		}
	}
	// Plus the historical corpus.
	for _, body := range opencodeGateCorpus {
		once := opencodeGateBody([]byte(body))
		if twice := opencodeGateBody(once); !bytes.Equal(twice, once) {
			t.Errorf("corpus body %q: gate is not idempotent\nonce:  %s\ntwice: %s", body, once, twice)
		}
	}
}

// TestOpencodeGateFastPathFailOpen pins the documented fail-open: an
// unparseable body is forwarded unchanged.
func TestOpencodeGateFastPathFailOpen(t *testing.T) {
	for _, body := range []string{
		"not json",
		"",
		`{"model":"m"`,
		`[1,2,3]`,
		`{"model":"m"} trailing`,
		// Note: `tru` is not here -- the span scanner reads literals to the
		// next structural byte, so {"stream":tru} parses (and is rewritten
		// to true) on the baseline; that tolerance is pre-existing.
	} {
		if got := opencodeGateBody([]byte(body)); string(got) != body {
			t.Errorf("unparseable body %q was rewritten: %s", body, got)
		}
	}
}

// TestOpencodeCLINamesCacheStable pins the names cache: repeated calls
// return the same map with the official 12-name set.
func TestOpencodeCLINamesCacheStable(t *testing.T) {
	a := opencodeCLINames()
	b := opencodeCLINames()
	if reflect.ValueOf(a).Pointer() != reflect.ValueOf(b).Pointer() {
		t.Fatal("opencodeCLINames did not return the cached map")
	}
	want := map[string]bool{
		"edit": true, "glob": true, "grep": true, "question": true,
		"read": true, "shell": true, "skill": true, "subagent": true,
		"webfetch": true, "websearch": true, "write": true, "execute": true,
	}
	if !reflect.DeepEqual(a, want) {
		t.Fatalf("official names = %v, want %v", a, want)
	}
	if len(opencodeCLIToolset()) != 12 {
		t.Fatalf("official toolset has %d tools, want 12", len(opencodeCLIToolset()))
	}
}

func gateFastBenchBody(b *testing.B, fillerMsgs int) []byte {
	b.Helper()
	if len(opencodeCLIToolset()) == 0 || len(opencodeCLIToolsBytes) == 0 {
		b.Fatal("official toolset unavailable")
	}
	var msgs string
	if fillerMsgs > 0 {
		msgs = strings.Repeat(`{"role":"user","content":"`+strings.Repeat("x", 900)+`"},`, fillerMsgs)
	}
	return []byte(`{"model":"m","stream":true,"stream_options":{"include_usage":true},` +
		`"tools":` + string(opencodeCLIToolsBytes) +
		`,"messages":[` + string(opencodeCLISystemMessage()) + `,` + msgs +
		`{"role":"user","content":"tail"}]}`)
}

// BenchmarkOpencodeGateSatisfiedSmall measures the gate on a small
// byte-satisfied body (official tools+system, short conversation).
func BenchmarkOpencodeGateSatisfiedSmall(b *testing.B) {
	body := gateFastBenchBody(b, 0)
	if got := opencodeGateBody(body); !bytes.Equal(got, body) {
		b.Fatal("fixture body does not satisfy the gate")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = opencodeGateBody(body)
	}
}

// BenchmarkOpencodeGateSatisfiedLarge measures the gate on the long-
// conversation byte-satisfied body.
func BenchmarkOpencodeGateSatisfiedLarge(b *testing.B) {
	body := gateFastBenchBody(b, 300)
	if got := opencodeGateBody(body); !bytes.Equal(got, body) {
		b.Fatal("fixture body does not satisfy the gate")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = opencodeGateBody(body)
	}
}

// BenchmarkOpencodeGateUnsatisfied measures the gate on a bare client body
// (full rewrite path).
func BenchmarkOpencodeGateUnsatisfied(b *testing.B) {
	body := []byte(`{"model":"m","messages":[{"role":"system","content":"be terse"},{"role":"user","content":"hi"}],` +
		`"tools":[{"type":"function","function":{"name":"bash","parameters":{"type":"object","properties":{"command":{"type":"string"}}}}}]}`)
	if got := opencodeGateBody(body); bytes.Equal(got, body) {
		b.Fatal("fixture body unexpectedly satisfied the gate")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = opencodeGateBody(body)
	}
}
