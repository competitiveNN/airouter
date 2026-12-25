package main

import (
	"bytes"
	"strings"
	"testing"
)

// TestScanJSONStringFactKnownEscParity pins R89-A: when the fused pass
// defers on a known backslash, the long path skips its IndexByte +
// hasEscapeOrControl pair and starts the escape-aware walk directly.
// Every shape must answer identically to the pre-R89 oracle (the fused
// clean return / decline semantics): same end offset, same escape fact.
func TestScanJSONStringFactKnownEscParity(t *testing.T) {
	cases := []struct {
		name        string
		body        string
		wantEnd     int // 0 = decline
		wantEscaped bool
	}{
		{"empty", `""`, 2, false},
		{"short-clean", `"ab"`, 4, false},
		{"backslash-first", `"\"x"`, 5, true},
		{"escaped-quote-mid", `"a\"b"`, 6, true},
		{"escaped-backslash", `"a\\"`, 5, true},
		{"escaped-then-clean-tail", `"{\"path\":\"f0\"}"`, 19, true},
		{"backslash-at-word-edge", `"0123456\7"`, 11, true},
		{"clean-word-then-backslash", `"01234567\9"`, 12, true},
		{"clean-past-window", `"` + strings.Repeat("a", 60) + `"`, 62, false},
		{"escape-past-window", `"` + strings.Repeat("a", 55) + `\"x"`, 60, true},
		{"control-in-string", "\"a\x01b\"", 0, false},
		{"control-after-escape", `"a\"\x01"`, 9, true},
		{"unterminated", `"abc`, 0, false},
		{"unterminated-escape", `"a\`, 0, false},
		{"not-a-string", `abc`, 0, false},
	}
	for _, c := range cases {
		end, esc, ok := scanJSONStringFact([]byte(c.body), 0)
		if c.wantEnd == 0 {
			if ok {
				t.Errorf("%s: ok=true end=%d esc=%v, want decline", c.name, end, esc)
			}
			continue
		}
		if !ok || end != c.wantEnd || esc != c.wantEscaped {
			t.Errorf("%s: got (%d,%v,%v), want (%d,%v,true)", c.name, end, esc, ok, c.wantEnd, c.wantEscaped)
		}
	}
	// Fuzz-ish sweep: every prefix of an escaped long string and every
	// backslash position in a 60-byte interior must agree with the
	// naive byte walk (the oracle semantics R89 preserves).
	oracle := func(body []byte) (int, bool, bool) {
		if len(body) == 0 || body[0] != '"' {
			return 0, false, false
		}
		sawEsc := false
		for m := 1; m < len(body); {
			switch body[m] {
			case '\\':
				sawEsc = true
				m += 2
			case '"':
				return m + 1, sawEsc, true
			default:
				if body[m] < 0x20 {
					return 0, false, false
				}
				m++
			}
		}
		return 0, false, false
	}
	base := []byte(`"` + strings.Repeat("a", 40) + `\"path\":\"f\"` + strings.Repeat("b", 20) + `"`)
	for cut := 2; cut < len(base); cut++ {
		body := base[:cut]
		e1, s1, o1 := scanJSONStringFact(body, 0)
		e2, s2, o2 := oracle(body)
		if e1 != e2 || s1 != s2 || o1 != o2 {
			t.Fatalf("cut=%d body=%q: fact=(%d,%v,%v) oracle=(%d,%v,%v)", cut, body, e1, s1, o1, e2, s2, o2)
		}
	}
	for bsAt := 1; bsAt < 62; bsAt++ {
		body := []byte(`"` + strings.Repeat("a", 60) + `"`)
		if bsAt < len(body)-1 {
			body[bsAt] = '\\'
		}
		e1, s1, o1 := scanJSONStringFact(body, 0)
		e2, s2, o2 := oracle(body)
		if e1 != e2 || s1 != s2 || o1 != o2 {
			t.Fatalf("bsAt=%d: fact=(%d,%v,%v) oracle=(%d,%v,%v)", bsAt, e1, s1, o1, e2, s2, o2)
		}
	}
}

// TestScanJSONStringFactEscapedArgsRoundTrip pins the downstream
// contract of the R89-A skip: fastJSONString's (raw, escaped) pair on
// an escaped arguments value must still unescape to the exact bytes
// the decoder oracle produces.
func TestScanJSONStringFactEscapedArgsRoundTrip(t *testing.T) {
	body := []byte(`"{\"path\":\"f0\",\"n\":42}"`)
	raw, escaped, end, ok := fastJSONString(body, 0)
	if !ok || !escaped || end != len(body) {
		t.Fatalf("fastJSONString ok=%v escaped=%v end=%d len=%d", ok, escaped, end, len(body))
	}
	decoded, dok := unescapeJSONStringBytes(body, 0, end)
	if !dok || string(decoded) != `{"path":"f0","n":42}` {
		t.Fatalf("decoded=%q dok=%v", decoded, dok)
	}
	if bytes.Equal(raw, decoded) {
		t.Fatal("escaped raw must differ from decoded")
	}
}
