package main

import (
	"encoding/json"
	"testing"
)

// jsonValidFastCorpus is a hand-built corpus that covers the grammar binary
// cases the fuzzer is unlikely to hit on its own (leading zeros, truncated
// escapes, glued literals, deep nesting). It runs in both the plain test and
// the fuzz seed corpus.
func jsonValidFastCorpus() map[string]bool {
	in := map[string]bool{}
	// valid shapes
	for _, s := range []string{
		`null`, `true`, `false`, `0`, `-0`, `-12`, `3.5`, `-3.5`,
		`1e5`, `1E+5`, `1e-5`, `0.5`, `1234567890`, `"plain"`, `""`, `"\" \/ \\ \b \f \n \r \t \u0041 \u00e9"`,
		`{}`, `[]`, `{"a":1}`, `[1,2,3]`, `{"a":[1,{"b":null}],"c":{}}`, `[[[[1]]]]`,
		`{"content":"` + repeatBytes('x', 300) + `"}`,
		"{\"k\":\"" + repeatBytes('y', 9) + repeatBytes('\\', 4) + repeatBytes('z', 40) + "\"}",
		`[1, 2 , 3]`, `{ "a" : 1 }`, "\t\n[ \r\n ]\n", `{"a":{"b":{"c":[[[]]]}}}`,
		`"\u0041"`, `"tab\there"`, `"\ud83d"`, `{"":1}`, `{"":1,"":2}`, `[1,{}]`, `[{}]`, `[[],{}]`,
	} {
		in[s] = true
	}
	// invalid shapes
	for _, s := range []string{
		``, `   `, `{`, `}`, `[`, `]`, `,`, `:`, `nul`, `tru`, `fals`, `NULL`, `True`,
		`01`, `-01`, `1.`, `1.e5`, `1e`, `1e+`, `+1`, `.5`, `0.`, `1.e`, `nan`, `Infinity`,
		`"unterminated`, `"bad\escape"`, `"\u00"`, `"\uZZZZ"`, "\"raw\tctl\"", "\"raw\nctl\"",
		`{"a"}`, `{"a":}`, `{"a":1,}`, `{"a":1 "b":2}`, `[1,]`, `[,1]`, `[1 2]`,
		`{"a":1}{"b":2}`, `1 2`, `[]]`, `[[]`, `{"a":1]`,
		`"a" "b"`, `truex`, `nulll`, `1x`, `0x10`,
		`[1,2`, `{"a":`, `{"a":"b`, `'\''`, `"\\`, `"\"`,
		// a member value with no key in front of it: the comma state must
		// not admit a container inside an object
		`{"a":1,{}}`, `{"a":1,[1]}`, `{"a":1,1:2}`,
	} {
		in[s] = false
	}
	return in
}

func repeatBytes(c byte, n int) string {
	b := make([]byte, n)
	for i := range b {
		b[i] = c
	}
	return string(b)
}

// TestJSONValidFastMatchesEncodingJSON is the gate on using jsonValidFast in
// place of json.Valid: any disagreement other than an agreed-valid shape
// fails the build. The corpus is deliberately adversarial in both
// directions, because a fast validator that answers true on an invalid body
// would forward a mangled request.
func TestJSONValidFastMatchesEncodingJSON(t *testing.T) {
	for s, want := range jsonValidFastCorpus() {
		got := jsonValidFast([]byte(s))
		wantValid := json.Valid([]byte(s))
		if got != json.Valid([]byte(s)) {
			t.Fatalf("jsonValidFast(%q) = %v, json.Valid = %v (corpus expected %v)", s, got, wantValid, want)
		}
		if want != wantValid {
			t.Fatalf("corpus drift for %q: marked want=%v, json.Valid=%v", s, want, wantValid)
		}
	}
}

// FuzzJSONValidFast grades jsonValidFast against encoding/json over
// arbitrary inputs: the fast validator's contract is byte-for-byte agreement,
// not "close enough".
func FuzzJSONValidFast(f *testing.F) {
	for s := range jsonValidFastCorpus() {
		f.Add(s)
	}
	f.Add(`{"model":"smart","messages":[{"role":"user","content":"` + repeatBytes('h', 5000) + `"}]}`)
	f.Add("[" + repeatBytes('1', 4096) + "]")
	f.Fuzz(func(t *testing.T, s string) {
		got := jsonValidFast([]byte(s))
		want := json.Valid([]byte(s))
		if got != want {
			t.Fatalf("jsonValidFast(%q...) = %v, json.Valid = %v", truncateFor(s, 80), got, want)
		}
	})
}

func truncateFor(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n]
}
