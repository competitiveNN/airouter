package main

import (
	"bytes"
	"fmt"
	"strings"
	"testing"
)

// R73: schema memo on bodyScan + model-span threading for ReplaceModelName.
// The scanned variants must be byte-identical to the un-scanned oracle on
// every shape, and must fall back whenever the cached span does not
// verifiably describe the current body.

// memoBodies covers found / not-found / insert / garbage bodies, duplicate
// keys, escaped keys and values, and non-string model values.
var memoBodies = []string{
	`{"model":"smart","messages":[{"role":"user","content":"hi"}]}`,
	`{"model":"smart","messages":[{"role":"user","content":"he said \"}\" and ]"}],"stream":true}`,
	`{"model":"smart","messages":[{"role":"user","content":"h\u00e9llo \u2603"}]}`,
	`{"messages":[{"role":"user","content":"x"}]}`,
	`{"model":"smart"}`,
	`{"model":"smart","messages":null}`,
	`{"model":"smart","messages":{"not":"an array"}}`,
	`{"model":"smart","messages":[{"role":"user","content":"x"}],"model":"fast"}`,
	`{"mod\u0065l":"smart","messages":[{"role":"user","content":"x"}]}`,
	`{"model":123,"messages":[]}`,
	`{"model":"","messages":[]}`,
	`{"model":null,"messages":[]}`,
	`{"model":{"nested":"obj"},"messages":[]}`,
	`{"model":["a"],"messages":[]}`,
	`{ }`,
	`{}`,
	`[]`,
	`not json`,
	``,
	`{"model":"smart",}`,
	`{"model":"smart"} trailing`,
	"  {\"model\"  :  \"smart\" , \"messages\" : [] }  ",
	`{"stream":true,"messages":[]}`,
}

var memoModelNames = []string{
	"endpoint-model",
	"gpt-4",
	"",
	"model/with\"quote",
	"modèle-\u2603",
	"back\\slash",
	"new\nline",
}

func TestReplaceModelNameScannedMatchesReplaceModelName(t *testing.T) {
	for _, body := range memoBodies {
		b := []byte(body)
		scans := map[string]*bodyScan{
			"own":     scanRequestBody(b),
			"nil":     nil,
			"bad":     {ok: false},
			"emptyOK": {ok: true},
		}
		for _, model := range memoModelNames {
			want, wantErr := ReplaceModelName(b, model)
			// Oracle cross-check against the decoder reference.
			if ref, refErr := refReplaceModelName(b, model); (refErr != nil) != (wantErr != nil) {
				t.Fatalf("oracle disagreement on %q: refErr=%v plainErr=%v", body, refErr, wantErr)
			} else if refErr == nil && !sameJSONResult(t, want, ref) {
				t.Fatalf("plain splice disagrees with decoder oracle on %q", body)
			}
			for scanName, bs := range scans {
				got, gotErr := ReplaceModelNameScanned(b, model, bs)
				if (gotErr != nil) != (wantErr != nil) {
					t.Errorf("body %q model %q scan %s: error mismatch scanned=%v plain=%v", body, model, scanName, gotErr, wantErr)
					continue
				}
				if wantErr != nil {
					continue
				}
				if !bytes.Equal(got, want) {
					t.Errorf("body %q model %q scan %s: scanned %s != plain %s", body, model, scanName, got, want)
				}
			}
		}
	}
}

// The cached span must never splice into a different body: a scan built
// from one body, applied to another, falls back to the plain splice.
func TestReplaceModelNameScannedStaleScanFallsBack(t *testing.T) {
	a := []byte(`{"model":"aaa","messages":[{"role":"user","content":"x"}]}`)
	bodies := [][]byte{
		[]byte(`{"model":"b","messages":[]}`),
		[]byte(`{"messages":[],"model":"zzz"}`),
		[]byte(`{"notmodel":"q","messages":[]}`),
		[]byte(`{"model":"aaaaaaaaaaa","messages":[]}`),
		[]byte(`{"model":"aaa","messages":[{"role":"user","content":"y"}]}`),
	}
	bs := scanRequestBody(a)
	for _, b := range bodies {
		want, wantErr := ReplaceModelName(b, "m2")
		got, gotErr := ReplaceModelNameScanned(b, "m2", bs)
		if (gotErr != nil) != (wantErr != nil) {
			t.Fatalf("body %s: error mismatch scanned=%v plain=%v", b, gotErr, wantErr)
		}
		if wantErr == nil && !bytes.Equal(got, want) {
			t.Errorf("body %s: stale-scan splice %s != plain %s", b, got, want)
		}
	}
	// A body whose "model" key sits exactly where another body's span
	// points but with a different member name must not be spliced.
	c := []byte(`{"xxxx" :"smart","messages":[]}`)
	want, _ := ReplaceModelName(c, "m2")
	got, _ := ReplaceModelNameScanned(c, "m2", scanRequestBody([]byte(`{"model":"smart","messages":[]}`)))
	if !bytes.Equal(got, want) {
		t.Errorf("wrong-member splice: got %s want %s", got, want)
	}
}

// injectMaxTokens threads the scan through an end-of-object insert; the
// model span keeps its offsets, so the scanned splice stays reachable and
// correct on the injected body (the insert path itself falls back).
func TestReplaceModelNameScannedAfterInject(t *testing.T) {
	body := []byte(`{"model":"smart","messages":[{"role":"user","content":"x"}]}`)
	bs := scanRequestBody(body)
	injected, bs2 := injectMaxTokensScanned(body, bs, 512)
	if bs2 != bs {
		t.Fatalf("inject changed the scan")
	}
	want, err := ReplaceModelName(injected, "endpoint-model")
	if err != nil {
		t.Fatalf("plain replace on injected: %v", err)
	}
	got, err := ReplaceModelNameScanned(injected, "endpoint-model", bs)
	if err != nil {
		t.Fatalf("scanned replace on injected: %v", err)
	}
	if !bytes.Equal(got, want) {
		t.Errorf("injected: scanned %s != plain %s", got, want)
	}
	// No model member: the insert path must fall back after injection
	// (the cached object end no longer names the '}').
	noModel := []byte(`{"messages":[{"role":"user","content":"x"}]}`)
	bs3 := scanRequestBody(noModel)
	injected3, _ := injectMaxTokensScanned(noModel, bs3, 512)
	want3, _ := ReplaceModelName(injected3, "endpoint-model")
	got3, _ := ReplaceModelNameScanned(injected3, "endpoint-model", bs3)
	if !bytes.Equal(got3, want3) {
		t.Errorf("injected insert: scanned %s != plain %s", got3, want3)
	}
}

// Repeated attempts must each splice the ORIGINAL body: threading the
// previous attempt's output back in is exactly what the call sites avoid,
// and even then the result stays correct via the local span check.
func TestReplaceModelNameScannedRepeatedAttempts(t *testing.T) {
	body := []byte(`{"model":"smart","stream":true,"messages":[{"role":"user","content":"` +
		strings.Repeat("x", 5000) + `"}]}`)
	bs := scanRequestBody(body)
	models := []string{"m-one", "m/two", "modèle", ""}
	prev := body
	for _, m := range models {
		want, err := ReplaceModelName(body, m)
		if err != nil {
			t.Fatalf("plain: %v", err)
		}
		got, err := ReplaceModelNameScanned(body, m, bs)
		if err != nil {
			t.Fatalf("scanned: %v", err)
		}
		if !bytes.Equal(got, want) {
			t.Errorf("attempt %q on original: %s != %s", m, got[:40], want[:40])
		}
		// Even feeding a previously spliced body back stays correct.
		wantPrev, _ := ReplaceModelName(prev, m)
		gotPrev, _ := ReplaceModelNameScanned(prev, m, bs)
		if !bytes.Equal(gotPrev, wantPrev) {
			t.Errorf("attempt %q on spliced body: mismatch", m)
		}
		prev = got
	}
}

func withToolsBody() []byte {
	return []byte(`{"model":"work","messages":[{"role":"user","content":"hi"}],` +
		`"tools":[{"type":"function","function":{"name":"edit","parameters":{"type":"object",` +
		`"properties":{"path":{"type":"string"},"line":{"type":"integer"},"dry":{"type":"boolean"}}}}}]}`)
}

func TestParseToolSchemasScannedMemoHit(t *testing.T) {
	body := withToolsBody()
	bs := scanRequestBody(body)
	first := parseToolSchemasScanned(body, bs)
	if first == nil {
		t.Fatal("want non-nil schemas")
	}
	if !bs.schemasDone {
		t.Fatal("memo not marked done")
	}
	second := parseToolSchemasScanned(body, bs)
	if second != first {
		t.Fatalf("memo hit returned a fresh set (%p vs %p)", second, first)
	}
	// Nil-result memo: a tools-free body memoizes nil too.
	noTools := []byte(`{"model":"work","messages":[{"role":"user","content":"hi"}]}`)
	bs2 := scanRequestBody(noTools)
	if got := parseToolSchemasScanned(noTools, bs2); got != nil {
		t.Fatalf("tools-free body: got %v want nil", got)
	}
	if !bs2.schemasDone {
		t.Fatal("nil memo not marked done")
	}
	if got := parseToolSchemasScanned(noTools, bs2); got != nil {
		t.Fatalf("tools-free body (memo): got %v want nil", got)
	}
	// A fresh scan recomputes (equal verdict, different set).
	bs3 := scanRequestBody(body)
	third := parseToolSchemasScanned(body, bs3)
	if fmt.Sprint(third) != fmt.Sprint(first) {
		t.Errorf("fresh scan verdict %v != memoized %v", third, first)
	}
}

// A scan must never serve its memo for a different body version: the
// span guard still governs, and a declined/absent span on the current
// body goes through the fresh parse without polluting the memo.
func TestParseToolSchemasScannedMemoStaleScan(t *testing.T) {
	withTools := withToolsBody()
	noTools := []byte(`{"model":"work","messages":[{"role":"user","content":"hi"}]}`)

	// Tools scan + tools-free (shorter) body: span out of bounds -> fresh
	// parse (nil), memo untouched.
	bs := scanRequestBody(withTools)
	if got := parseToolSchemasScanned(withTools, bs); got == nil {
		t.Fatal("setup: want schemas")
	}
	if got := parseToolSchemasScanned(noTools, bs); got != nil {
		t.Errorf("stale tools scan on short body: got %v want nil", got)
	}
	// The memo for the scan's own body still answers.
	if got := parseToolSchemasScanned(withTools, bs); got == nil || fmt.Sprint(got) != fmt.Sprint(parseToolSchemas(withTools)) {
		t.Errorf("memo after stale probe: got %v", got)
	}

	// Tools-free scan + tools body: no tools member in scan -> nil (the
	// historical body-version contract), and the nil memo is sticky to
	// that scan only.
	bs2 := scanRequestBody(noTools)
	if got := parseToolSchemasScanned(withTools, bs2); got != nil {
		t.Errorf("stale no-tools scan on tools body: got %v want nil", got)
	}
}

// BenchmarkReplaceModelNameScannedVsPlain measures the per-attempt model
// splice on a ~300KB body with and without the cached scan: the plain
// path re-walks the whole object (skipJSONValueFast over every message),
// the scanned path splices through the cached span. The copy of the body
// itself is common to both and stays.
func BenchmarkReplaceModelNameScannedVsPlain(b *testing.B) {
	filler := strings.Repeat("x", 900)
	msgs := strings.Repeat(`{"role":"user","content":"`+filler+`"},`, 300)
	body := []byte(`{"model":"smart","stream":true,"messages":[` + msgs +
		`{"role":"user","content":"tail"}]}`)
	bs := scanRequestBody(body)
	if _, err := ReplaceModelNameScanned(body, "some/endpoint-model-v2", bs); err != nil {
		b.Fatal(err)
	}
	b.Run("Plain", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out, err := ReplaceModelName(body, "some/endpoint-model-v2")
			if err != nil {
				b.Fatal(err)
			}
			_ = out
		}
	})
	b.Run("Scanned", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			out, err := ReplaceModelNameScanned(body, "some/endpoint-model-v2", bs)
			if err != nil {
				b.Fatal(err)
			}
			_ = out
		}
	})
}

// BenchmarkParseToolSchemasScannedMemo measures repeated schema parses on
// one scan: the first call computes, the rest are memo hits.
func BenchmarkParseToolSchemasScannedMemo(b *testing.B) {
	body := withToolsBody()
	// Pad the conversation so the fresh parse has real work to skip.
	filler := strings.Repeat("x", 900)
	padded := bytes.Replace(body, []byte(`"hi"`), []byte(`"`+filler+`"`), 1)
	bs := scanRequestBody(padded)
	if parseToolSchemasScanned(padded, bs) == nil {
		b.Fatal("no schemas on padded body")
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = parseToolSchemasScanned(padded, bs)
	}
}
