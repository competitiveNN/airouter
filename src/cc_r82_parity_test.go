package main

import (
	"encoding/json"
	"strings"
	"testing"
)

// ccSpanFull is the span of a value occupying the whole of body.
func ccSpanFull(body []byte) jsonSpan { return jsonSpan{Start: 0, End: len(body)} }

// TestCCAppendSpanStringHTMLParity pins the R82 fused validate+escape write
// to the sequence it replaced. For every corpus value the old path decided
// accept/decline with ccIsPlainStringSpan, decoded with
// ccSpanDecodeString and escaped with ccAppendJSONStringHTML; the new
// single pass must be indistinguishable in BOTH verdicts and bytes, and
// its bytes must still equal json.Marshal of the decoded string.
func TestCCAppendSpanStringHTMLParity(t *testing.T) {
	var corpus []string
	for c := 0; c < 256; c++ {
		b := byte(c)
		corpus = append(corpus,
			string([]byte{b}),
			"a"+string([]byte{b})+"z",
			string([]byte{b, b, b, b, b, b, b, b, b, b}),
			string([]byte{b, b, b, b, b, b, b, b, b, b, b, b, b, b, b, b, b, b, b, b}),
		)
	}
	corpus = append(corpus,
		"",
		"plain ascii text",
		"<a>&</a>",
		"del\x7f",
		"h\u00e9llo \u2192 \U0001F600",
		"\u2028\u2029",
		strings.Repeat("The quick brown fox jumps over the lazy dog. ", 40),
		strings.Repeat("plain <html> & entities ", 200),
	)
	for _, s := range corpus {
		body := []byte(`"` + s + `"`)
		span := ccSpanFull(body)
		want, err := json.Marshal(s)
		if err != nil {
			t.Fatalf("oracle marshal %q: %v", s, err)
		}
		if ccIsPlainStringSpan(body, span) {
			got, ok := ccAppendSpanStringHTML(nil, body, span)
			if !ok {
				t.Fatalf("ccAppendSpanStringHTML declined a value ccIsPlainStringSpan accepts: %q", s)
			}
			if string(got) != string(want) {
				t.Fatalf("%q: got %s want %s", s, got, want)
			}
			legacy := ccAppendJSONStringHTML(nil, ccSpanDecodeString(body, span))
			if string(got) != string(legacy) {
				t.Fatalf("%q: fused %s differs from the legacy sequence %s", s, got, legacy)
			}
			continue
		}
		if _, ok := ccAppendSpanStringHTML(nil, body, span); ok {
			t.Fatalf("ccAppendSpanStringHTML accepted %q, which ccIsPlainStringSpan declines (old: %s, want: decline)", s, want)
		}
	}
}

// TestCCAppendSpanStringHTMLRandomParity is a deterministic pseudo-random
// sweep: byte soup exercises every verdict corner of the fused pass,
// including the truncated multi-byte runes and invalid UTF-8 that must
// hand the value to the whole-body slow path.
func TestCCAppendSpanStringHTMLRandomParity(t *testing.T) {
	seed := uint64(0x9e3779b97f4a7c15)
	next := func() uint64 {
		seed = seed*6364136223846793005 + 1442695040888963407
		return seed >> 17
	}
	// Interesting byte pool: plain ASCII, the escaped set, UTF-8 leads and
	// continuations, so most strings land in or next to a corner.
	pool := []byte("abcXYZ 019<>&\"\\\t\n\x7f\x01\xc3\xa9\xe2\x80\xa8\xf0\x9f\x98\x80\xff\x80")
	for i := 0; i < 4000; i++ {
		n := int(next()%40) + 1
		b := make([]byte, 0, n+2)
		b = append(b, '"')
		for j := 0; j < n; j++ {
			b = append(b, pool[int(next())%len(pool)])
		}
		b = append(b, '"')
		span := ccSpanFull(b)
		s := string(b[1 : len(b)-1])
		want, err := json.Marshal(s)
		if err != nil {
			t.Fatalf("oracle marshal %q: %v", s, err)
		}
		if ccIsPlainStringSpan(b, span) {
			got, ok := ccAppendSpanStringHTML(nil, b, span)
			if !ok {
				t.Fatalf("declined an accepted value: %q", s)
			}
			if string(got) != string(want) {
				t.Fatalf("%q: got %s want %s", s, got, want)
			}
			continue
		}
		if _, ok := ccAppendSpanStringHTML(nil, b, span); ok {
			t.Fatalf("accepted a declined value: %q (want decline)", s)
		}
	}
}

// TestCCAppendSpanStringHTMLAppendsToDst checks the fused writer is a
// well-behaved append: a non-empty prefix survives, and a declined value
// leaves the caller's buffer untouched at the front (the caller discards
// the buffer on a decline, so only the prefix must be intact).
func TestCCAppendSpanStringHTMLAppendsToDst(t *testing.T) {
	body := []byte(`"hello"`)
	span := ccSpanFull(body)
	dst := []byte(`{"content":[{"text":`)
	got, ok := ccAppendSpanStringHTML(dst, body, span)
	if !ok {
		t.Fatal("declined a plain string")
	}
	if string(got) != `{"content":[{"text":"hello"` {
		t.Fatalf("append: got %s", got)
	}
	bad := []byte(`"a\b"`)
	n, _ := ccAppendSpanStringHTML(dst, bad, ccSpanFull(bad))
	if string(n[:len(dst)]) != string(dst) {
		t.Fatalf("decline clobbered the caller's prefix: %s", n[:len(dst)])
	}
	// A malformed span must decline, not panic.
	for _, s := range []jsonSpan{{Start: -1, End: 1}, {Start: 0, End: 1}, {Start: 3, End: 7}, {Start: 0, End: 999}} {
		if _, ok := ccAppendSpanStringHTML(nil, body, s); ok {
			t.Fatalf("accepted malformed span %+v", s)
		}
	}
}

// TestCCJSONByteEscapeParity keeps the byte-slice escaper twin in lockstep
// with the string one: any drift changes the bytes of every spliced
// envelope.
func TestCCJSONByteEscapeParity(t *testing.T) {
	for c := 0; c < 256; c++ {
		for _, tail := range []string{"", "x", "\x80\xa8", "\x80\xa9", "\x80\xab", "abcdefgh"} {
			for i := 0; i <= len(tail); i++ {
				s := string([]byte{byte(c)}) + tail
				gotB, nB := ccJSONByteEscapeB([]byte(s), i, byte(c))
				gotS, nS := ccJSONByteEscape(s, i, byte(c))
				if gotB != gotS || nB != nS {
					t.Fatalf("byte %#x tail %q at %d: bytes (%s,%d) differs from string (%s,%d)", c, tail, i, gotB, nB, gotS, nS)
				}
			}
		}
	}
}
