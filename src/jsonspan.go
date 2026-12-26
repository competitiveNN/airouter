package main

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"hash"
	"math/bits"
	"sort"
	"strings"
	"unicode/utf8"
	"unsafe"
)

// Top-level JSON object scanning.
//
// The gateway rewrites request bodies constantly: every fallback attempt
// substitutes the endpoint's model name, every request may get a default
// max_tokens, and every mid-stream failover appends the partial assistant
// message. All of that used to be done by decoding the body into
// map[string]json.RawMessage and re-marshaling the map, which copies the
// whole conversation twice per rewrite. On a 500 KB body that is about a
// megabyte of garbage per rewrite, and a long fallback chain pays it once
// per endpoint it tries.
//
// The helpers here locate the byte span of a top-level member inside the raw
// body, so a rewrite can splice the new bytes into place and leave every
// other byte exactly as the client sent it.
//
// The scanner understands exactly one shape -- a JSON object with string keys
// -- and reports failure on anything else, so a caller can fall back to
// encoding/json instead of guessing.

// jsonSpan is the byte range of a member's value inside a body. Key is the
// raw key bytes (no surrounding quotes, escapes verbatim): a sub-slice of
// the body, never a copy, so scanning a large conversation allocates no
// string per member. An empty Key means "not an object member" (array
// elements); such spans are matched positionally, never by key.
type jsonSpan struct {
	Key   []byte
	Start int // offset of the value's first byte
	End   int // offset just past the value's last byte
}

// jsonObject is the result of scanning a JSON object: the spans of its
// members, in document order, and the offset of its closing brace.
type jsonObject struct {
	Spans []jsonSpan
	End   int // offset of the closing '}'
}

// bodyScan caches the one top-level scan of a request body. The chat
// pre-route used to scan the whole document five times (head, injection,
// session anchor, token estimate, preview because each helper re-ran
// scanJSONObject); the span walk costs a full pass over every message byte,
// so doing it five times per request was the preprocess CPU. Body version
// discipline: a scan is valid only for the exact bytes it was built from.
// The one sanctioned mutation is injectMaxTokens, an end-of-object insert
// that leaves every existing member span (and the messages span) at the
// same offsets, so the cached scan is threaded through it via
// injectMaxTokensScanned and the caller adopts the returned body.
//
// A nil *bodyScan, or one whose ok is false, means "no scan was usable"
// and every consumer falls back to the legacy per-helper scan.
type bodyScan struct {
	obj      jsonObject
	ok       bool
	messages jsonSpan
	hasMsgs  bool
	vision   bool // requestHasVision verdict for these exact bytes
	visDone  bool
	// ccParts is the Command Code envelope parts prepared from these exact
	// bytes (see ccPrepareEnvelope), filled lazily by the handlers on the
	// first Command Code attempt so one decode+convert serves the whole
	// walk. A body rebuild (mid-stream replay) invalidates it by dropping
	// the whole scan (bs = nil), exactly like vision/visDone. Only
	// read/written from the one request goroutine that owns this scan, so
	// no locking.
	ccParts *ccEnvelopeParts
	// model is the top-level "model" member span (last duplicate, as
	// findJSONMember resolves) and bodyLen the length of the bytes this
	// scan was built from. ReplaceModelNameScanned splices through model
	// per attempt instead of re-walking the object; the span is only
	// trusted after a local check against the current body (see
	// bodyScanModelSpanOK), and any doubt falls back to ReplaceModelName.
	// injectMaxTokens inserts before obj.End, so a threaded scan's model
	// span (and obj.End's '}') keeps its meaning while bodyLen grows.
	model    jsonSpan
	hasModel bool
	bodyLen  int
	// schemas memoizes parseToolSchemasScanned for these exact bytes so
	// the per-attempt schema parse is paid once per request, not once
	// per fallback attempt. schemasDone distinguishes "computed, nil"
	// from "not computed". Same goroutine discipline as ccParts: a body
	// rebuild drops the whole scan.
	schemas     *toolSchemaSet
	schemasDone bool
}

func scanRequestBody(body []byte) *bodyScan {
	obj, ok := scanJSONObject(body)
	if !ok {
		return &bodyScan{bodyLen: len(body)}
	}
	s := &bodyScan{obj: obj, ok: true, bodyLen: len(body)}
	if span, found := findJSONMember(obj, "messages"); found {
		s.messages, s.hasMsgs = span, true
	}
	if span, found := findJSONMember(obj, "model"); found {
		s.model, s.hasModel = span, true
	}
	return s
}

// scanJSONObject scans the JSON object at the start of body. The object must
// be the whole document: a rewrite that spliced into one object of a
// multi-value body would forward something the upstream cannot parse as a
// request.
func scanJSONObject(body []byte) (jsonObject, bool) {
	return scanJSONObjectScratch(body, nil)
}

// scanJSONObjectScratch is scanJSONObject with a caller-owned spans
// scratch, for loops over many objects (the Responses chunk walk) that
// otherwise pay the spans growth per object. The caller must not retain
// the object past the next use of the same scratch.
func scanJSONObjectScratch(body []byte, scratch []jsonSpan) (jsonObject, bool) {
	return scanJSONObjectScratchMemo(body, scratch, nil)
}

// scanJSONObjectScratchMemo is scanJSONObjectScratch with the optional
// chunk-boundary memo threaded into the object walk (see chunkMemo).
func scanJSONObjectScratchMemo(body []byte, scratch []jsonSpan, memo *chunkMemo) (jsonObject, bool) {
	i := skipJSONSpace(body, 0)
	if i >= len(body) || body[i] != '{' {
		return jsonObject{}, false
	}
	obj, ok := scanJSONObjectAtMemo(body, i, scratch, memo)
	if !ok {
		return jsonObject{}, false
	}
	if skipJSONSpace(body, obj.End+1) != len(body) {
		return jsonObject{}, false
	}
	return obj, true
}

// scanJSONObjectAt scans the JSON object that starts at body[i]. It does not
// check that the object ends the document: callers that need that use
// scanJSONObject, which does. scratch, when non-nil, backs the returned
// spans so a loop over many objects (preview feed, session anchor) pays the
// slice growth once instead of per object; the caller must not retain the
// returned object past the next use of the same scratch.
func scanJSONObjectAt(body []byte, i int, scratch []jsonSpan) (jsonObject, bool) {
	return scanJSONObjectAtMemo(body, i, scratch, nil)
}

// scanJSONObjectAtMemo is scanJSONObjectAt with the optional chunk-boundary
// memo (see chunkMemo): a member value whose start the memo already carries
// takes the cached end instead of re-walking the subtree, which is what the
// Responses chunk descent (root -> choices -> choice -> delta -> tool_calls
// -> function) pays once per ancestor level without it. A memo entry is only
// ever produced by the same scanner on the same bytes within one event, so a
// hit is exactly what the re-walk would return; a miss walks and records.
func scanJSONObjectAtMemo(body []byte, i int, scratch []jsonSpan, memo *chunkMemo) (jsonObject, bool) {
	if i >= len(body) || body[i] != '{' {
		return jsonObject{}, false
	}
	spans := scratch[:0]
	if spans == nil {
		spans = make([]jsonSpan, 0, 4)
	}
	obj := jsonObject{Spans: spans}
	i++
object:
	for {
		i = skipJSONSpace(body, i)
		if i >= len(body) {
			return jsonObject{}, false
		}
		if body[i] == '}' {
			obj.End = i
			i++
			break
		}
		if body[i] != '"' {
			return jsonObject{}, false
		}
		keyStart := i
		keyEnd, keyEscaped, ok := scanJSONStringFact(body, i)
		if !ok {
			return jsonObject{}, false
		}
		rawKey := body[keyStart+1 : keyEnd-1]
		// A key carrying escapes must decode to compare equal to a plain
		// name; such keys are rare (member names are ASCII identifiers), so
		// only they pay the decode. The decoded bytes live in a small owned
		// buffer the span keeps. The scan's own escape fact gates the
		// decode: it already walked the interior for backslashes.
		if keyEscaped {
			decoded, good := jsonKeyName(rawKey)
			if !good {
				return jsonObject{}, false
			}
			rawKey = []byte(decoded)
		}
		i = skipJSONSpace(body, keyEnd)
		if i >= len(body) || body[i] != ':' {
			return jsonObject{}, false
		}
		i = skipJSONSpace(body, i+1)
		var valEnd int
		var valOK bool
		// Only the expensive shapes consult the memo: strings (the payload
		// members: content, arguments, id, name) and containers (the
		// descent targets). Scalars re-walk for a few structural bytes and
		// are never recorded, so a lookup for one could only miss.
		if memo != nil && i < len(body) && (body[i] == '"' || body[i] == '{' || body[i] == '[') {
			if e, hit := memo.lookup(i); hit {
				valEnd, valOK = e, true
			} else {
				valEnd, valOK = scanJSONValueMemo(body, i, memo)
			}
		} else {
			valEnd, valOK = scanJSONValue(body, i)
		}
		if !valOK {
			return jsonObject{}, false
		}
		obj.Spans = append(obj.Spans, jsonSpan{Key: rawKey, Start: i, End: valEnd})
		i = skipJSONSpace(body, valEnd)
		if i >= len(body) {
			return jsonObject{}, false
		}
		switch body[i] {
		case ',':
			i = skipJSONSpace(body, i+1)
			if i < len(body) && body[i] == '}' {
				// A trailing comma is not JSON.
				return jsonObject{}, false
			}
			continue
		case '}':
			obj.End = i
			break object
		default:
			return jsonObject{}, false
		}
	}
	return obj, true
}

// jsonMemberSpan returns the span of the member named key in the JSON object
// that starts at body[i], together with the offset of the object's closing
// brace.
//
// It allocates nothing: the members are compared as bytes and only the spans
// are kept, so a walk over a large conversation does not build a map of every
// member it passes. A duplicate key resolves to the LAST occurrence, which is
// what the decoder does.
func jsonMemberSpan(body []byte, i int, key string) (span jsonSpan, found bool, objEnd int, ok bool) {
	if i >= len(body) || body[i] != '{' {
		return jsonSpan{}, false, 0, false
	}
	j := i + 1
	for {
		j = skipJSONSpace(body, j)
		if j >= len(body) {
			return jsonSpan{}, false, 0, false
		}
		if body[j] == '}' {
			return span, found, j, true
		}
		if body[j] != '"' {
			return jsonSpan{}, false, 0, false
		}
		keyEnd, good := scanJSONString(body, j)
		if !good {
			return jsonSpan{}, false, 0, false
		}
		match := bytes.Equal(body[j+1:keyEnd-1], []byte(key))
		j = skipJSONSpace(body, keyEnd)
		if j >= len(body) || body[j] != ':' {
			return jsonSpan{}, false, 0, false
		}
		j = skipJSONSpace(body, j+1)
		valEnd, good := scanJSONValue(body, j)
		if !good {
			return jsonSpan{}, false, 0, false
		}
		if match {
			span = jsonSpan{Key: []byte(key), Start: j, End: valEnd}
			found = true
		}
		j = skipJSONSpace(body, valEnd)
		if j >= len(body) {
			return jsonSpan{}, false, 0, false
		}
		switch body[j] {
		case ',':
			j++
		case '}':
			return span, found, j, true
		default:
			return jsonSpan{}, false, 0, false
		}
	}
}

// jsonArrayElementSpans calls fn for every element of the JSON array at
// span, without allocating a slice of spans for it.
//
// The span's End bounds the walk, so there is no whole-array pre-scan: the
// old offset-only form first ran scanJSONValue over the entire array to
// find its end (a full extra pass over every message byte, paid even by
// walks that stop at the second element, like the session anchor) and then
// re-scanned each element. Spans here come from scans that already
// validated the value (scanJSONObjectAt / jsonMemberSpan both ran
// scanJSONValue over it), so the bound is exact and every malformed shape
// reachable through them fails identically in the per-element checks.
//
// fn returns false to stop the walk.
func jsonArrayElementSpans(body []byte, span jsonSpan, fn func(start, end int) bool) bool {
	if span.Start < 0 || span.End > len(body) || span.Start >= span.End || body[span.Start] != '[' {
		return false
	}
	end := span.End - 1
	if body[end] != ']' {
		return false
	}
	j := skipJSONSpace(body, span.Start+1)
	if j == end {
		return true
	}
	for {
		stop, good := scanJSONValue(body, j)
		if !good || stop > end {
			return false
		}
		if !fn(j, stop) {
			return false
		}
		j = skipJSONSpace(body, stop)
		if j == end {
			return true
		}
		if j > end || body[j] != ',' {
			return false
		}
		j = skipJSONSpace(body, j+1)
	}
}

// countArrayElementsCapped counts the elements of the array at span,
// stopping as soon as the count exceeds capN (returning capN+1) or the
// array proves malformed (returning 0). It exists so a caller building
// a slice per element can pre-grow to the final size instead of paying
// the append growth series; spans here come from scans that already
// validated the value, so the walk mirrors jsonArrayElementSpans.
func countArrayElementsCapped(body []byte, span jsonSpan, capN int) int {
	if span.Start < 0 || span.End > len(body) || span.Start >= span.End || body[span.Start] != '[' {
		return 0
	}
	end := span.End - 1
	if body[end] != ']' {
		return 0
	}
	n := 0
	j := skipJSONSpace(body, span.Start+1)
	if j == end {
		return 0
	}
	for {
		stop, good := scanJSONValue(body, j)
		if !good || stop > end {
			return 0
		}
		n++
		if n > capN {
			return n
		}
		j = skipJSONSpace(body, stop)
		if j == end {
			return n
		}
		if j > end || body[j] != ',' {
			return 0
		}
		j = skipJSONSpace(body, j+1)
	}
}

// scanJSONValue returns the offset just past the JSON value that starts at
// body[i].
func scanJSONValue(body []byte, i int) (int, bool) {
	return scanJSONValueMemo(body, i, nil)
}

// chunkMemo caches the string and container boundaries one scan of a chunk
// has already validated, so the Responses chunk descent (root -> choices ->
// choice -> delta -> tool_calls -> function) reads cached ends instead of
// re-walking every ancestor level's subtree. Without it each level's
// scanJSONValue re-walked the whole nested payload: a tool-call event's
// arguments string was boundary-walked once per ancestor (four to five
// passes over the payload bytes) before its decode pass.
//
// An entry is only ever produced by the same scanner on the same bytes
// within one event, so a hit is exactly what the re-walk would return and a
// miss falls through to the plain walk -- verdicts never change. The table
// records in document order and the descent reads in document order, so
// cur (the first slot a lookup scans) makes hits O(1) amortized; an
// out-of-order lookup misses and walks, which costs the re-walk, never
// correctness. Recording stops at the table cap: a fuller chunk degrades
// to the plain walk for its unrecorded tail. Offsets are chunk-scoped (an
// SSE line caps at the 16 MiB scanner buffer), far below int32 range; the
// record guard keeps a hypothetical body-scale caller from ever storing a
// truncated boundary, which would be a wrong end rather than a miss.
//
// The memo is semantically per event, because the scanner's line buffer is
// reused across events and a stale boundary from an earlier chunk would name
// offsets of different bytes. The storage itself is caller-owned (the stream
// loop holds one for the whole attempt, like the span scratch) and scanResp-
// ChunkFacts resets n/cur per event: record writes starts[n] before advancing
// n and lookup reads k < n, so the reused storage never exposes a stale
// boundary, and the 2 KiB frame zeroing a per-event var paid is gone.
type chunkMemo struct {
	starts [256]int32
	ends   [256]int32
	n      int
	cur    int
}

const chunkMemoMaxOffset = 1<<31 - 1

func (m *chunkMemo) record(start, end int) {
	if m == nil || m.n >= len(m.starts) {
		return
	}
	if start > chunkMemoMaxOffset || end > chunkMemoMaxOffset {
		return
	}
	m.starts[m.n] = int32(start)
	m.ends[m.n] = int32(end)
	m.n++
}

func (m *chunkMemo) lookup(start int) (int, bool) {
	if m == nil {
		return 0, false
	}
	for k := m.cur; k < m.n; k++ {
		if int(m.starts[k]) == start {
			m.cur = k + 1
			return int(m.ends[k]), true
		}
	}
	return 0, false
}

// scanJSONValueMemo is scanJSONValue with the optional boundary memo: every
// string and container boundary the walk validates is recorded (start ->
// end), so a later scan of the same bytes can take the cached end. A nil
// memo behaves exactly like scanJSONValue.
func scanJSONValueMemo(body []byte, i int, memo *chunkMemo) (int, bool) {
	if i >= len(body) {
		return 0, false
	}
	switch body[i] {
	case '"':
		end, ok := scanJSONString(body, i)
		if ok {
			memo.record(i, end)
		}
		return end, ok
	case '{', '[':
		// Depth walk, identical to scanJSONValue's, plus an open-position
		// stack recording every nested container's boundary as its close
		// reaches it. The stack holds the first 16 opens; opens at depth
		// 16 and deeper go unpushed and their closes unrecorded (a missed
		// boundary costs one re-walk, never correctness). stack[d] is
		// valid exactly for d < 16: an open there always pushed, and
		// closes pop in LIFO order, so a close at depth d always finds
		// the open it belongs to.
		var stack [16]int32
		depth := 0
		for j := i; j < len(body); {
			switch body[j] {
			case '"':
				end, ok := scanJSONString(body, j)
				if !ok {
					return 0, false
				}
				memo.record(j, end)
				j = end
				continue
			case '{', '[':
				if depth < 16 {
					stack[depth] = int32(j)
				}
				depth++
			case '}', ']':
				depth--
				if depth == 0 {
					memo.record(i, j+1)
					return j + 1, true
				}
				if depth < 16 {
					memo.record(int(stack[depth]), j+1)
				}
			}
			j++
		}
		return 0, false
	default:
		// A number, true, false or null: it runs to the next structural
		// character. Scalars are never recorded: a re-walk costs a few
		// structural bytes and a lookup for one could only miss.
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

// scanJSONString returns the offset just past the closing quote of the JSON
// string that starts at body[i].
func scanJSONString(body []byte, i int) (int, bool) {
	end, _, ok := scanJSONStringFact(body, i)
	return end, ok
}

// scanJSONStringFact is scanJSONString's logic plus the string's exact
// escape fact (whether the interior holds a backslash). fastJSONString
// reads it instead of running a second memchr for '\\' over the value,
// which the scan had already walked. The fact is derived at the points
// the walk itself visits a backslash (the fused short-string pass, the
// memchr gate, and the escape-aware walk).
//
// The fused pass advances j past clean words and defers to the long path
// on a backslash; the long path restarts at the advanced j, sound because
// the skipped prefix held no quote, escape, or control byte, and every
// defer has its backslash at or after j, so the walk visits it itself.
func scanJSONStringFact(body []byte, i int) (int, bool, bool) {
	if i >= len(body) || body[i] != '"' {
		return 0, false, false
	}
	const ones = 0x0101010101010101
	const highs = 0x8080808080808080
	const bs = 0x5c5c5c5c5c5c5c5c // '\\' broadcast
	const qt = 0x2222222222222222 // '"' broadcast
	j := i + 1
	// Fused short-string pass: one combined mask per word over the first
	// 49 interior bytes (closing quote included) -- the strings span walks
	// actually scan (keys, ids, names). A clean word advances; the first
	// interesting byte decides in byte order (quote closes, control
	// fails). A backslash defers to the long path below; restarting it at
	// the advanced j is sound because the skipped prefix held no quote,
	// escape, or control byte. Past the window the SIMD pair wins
	// (~48B crossover, measured).
	window := 49
	// knownEsc records that the fused pass deferred on a backslash at or
	// after j (R89): the long path then knows hasEscapeOrControl(span)
	// would answer true, so its IndexByte + fused-pass pair is dead work
	// and the escape-aware walk starts directly. The walk visits the
	// backslash itself (it sits at j or at j+k past a clean prefix), so
	// sawEsc still derives there exactly as before.
	knownEsc := false
fused:
	for window >= 8 {
		if j+8 > len(body) {
			for ; j < len(body) && window > 0; j, window = j+1, window-1 {
				switch c := body[j]; {
				case c == '"':
					return j + 1, false, true
				case c == '\\':
					knownEsc = true
					break fused
				case c < 0x20:
					return 0, false, false
				}
			}
			if j >= len(body) {
				return 0, false, false
			}
			break
		}
		v := binary.LittleEndian.Uint64(body[j : j+8])
		xq := v ^ qt
		xb := v ^ bs
		hits := ((xq-ones)&^xq | (xb-ones)&^xb | (v-0x20*ones)&^v) & highs
		if hits == 0 {
			j += 8
			window -= 8
			continue
		}
		k := bits.TrailingZeros64(hits) >> 3
		switch c := body[j+k]; {
		case c == '"':
			return j + k + 1, false, true
		case c < 0x20:
			return 0, false, false
		}
		j += k
		knownEsc = true
		break // c == '\\': deferred to the long path
	}
	for j < len(body) {
		if !knownEsc {
			// The closing quote is found with IndexByte (SIMD) instead of a
			// byte-at-a-time loop: a request body is mostly ONE long string, and
			// the scan that walks it used to dominate the per-attempt cost of
			// rewriting the model name (measured 80% of a 1 MiB attempt).
			q := bytes.IndexByte(body[j:], '"')
			if q < 0 {
				return 0, false, false
			}
			q += j
			// Short strings never reach here (scanStringShort below owns
			// them); past the crossover the SIMD pair wins and grows the
			// gap. A backslash may escape the quote just found, and a
			// control byte (< 0x20) is invalid in a JSON string, so either
			// hit falls back to the escape-aware byte walk, which returns
			// the same offsets and rejects control bytes.
			span := body[j:q]
			// One fused word pass derives both facts (a backslash may escape
			// the quote just found, a control byte is invalid): the separate
			// IndexByte + hasControlByte pair walked the span twice.
			if !hasEscapeOrControl(span) {
				return q + 1, false, true
			}
		}
		knownEsc = false
		sawEsc := false
		for m := j; m < len(body); {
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
	return 0, false, false
}

// jsonMaxNestingDepth is the container depth jsonValidFast accepts before
// returning false, mirroring encoding/json's own limit: a body deeper than
// this is rejected there, so a "valid" verdict here would disagree.
const jsonMaxNestingDepth = 10000

// json valid states: what the parser is waiting for at the current position.
const (
	jsonStateValue = iota // a value (document root, array element, object value)
	jsonStateKey          // an object member key
	jsonStateColon        // the ':' after a key
	jsonStateAfter        // ',' or a container close
	jsonStateComma        // after a ',' inside a container: a member, never a close
)

// jsonValidFast reports whether body is one JSON document with nothing but
// whitespace around it, matching json.Valid byte for byte (fuzz-graded by
// TestJSONValidFastMatchesEncodingJSON / FuzzJSONValidFast). encoding/json's
// own validator walks every byte through a state machine; this one keeps the
// same grammar but walks string interiors eight bytes at a time (clean words
// advance, the first quote/backslash/control byte decides), which is the
// shape a request body actually has: a few containers around one very long
// string.
//
// It is deliberately conservative: any byte the fast paths do not positively
// channel (an unknown structural byte, a truncated escape, a depth overflow)
// answers false, and callers treat false as "decline" -- the decode oracle
// runs and reports the same error the handler's own unmarshal would. A false
// on a valid body only costs the slower route; a true on an invalid one would
// forward a mangled request, so the fast paths never "guess" valid.
func jsonValidFast(body []byte) bool {
	var stack []byte // open containers: '{' or '['
	state := jsonStateValue
	i := 0
	for i < len(body) {
		c := body[i]
		switch c {
		case ' ', '\t', '\n', '\r':
			i++
			continue
		}
		switch state {
		case jsonStateValue:
			switch c {
			case '{', '[':
				stack = append(stack, c)
				if len(stack) > jsonMaxNestingDepth {
					return false
				}
				state = jsonStateKey
				if c == '[' {
					state = jsonStateValue
				}
				i++
			case ']':
				// An empty array: ']' immediately after '['.
				if !jsonStackTop(stack, '[') {
					return false
				}
				stack = stack[:len(stack)-1]
				state = jsonStateAfter
				i++
			case '"':
				end, ok := jsonValidStringFast(body, i)
				if !ok {
					return false
				}
				i = end
				state = jsonStateAfter
			case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 't', 'f', 'n':
				end, ok := jsonValidScalarFast(body, i)
				if !ok {
					return false
				}
				i = end
				state = jsonStateAfter
			default:
				return false
			}
		case jsonStateKey:
			switch c {
			case '}':
				// An empty object: '}' right after '{'.
				if !jsonStackTop(stack, '{') {
					return false
				}
				stack = stack[:len(stack)-1]
				state = jsonStateAfter
				i++
			case '"':
				end, ok := jsonValidStringFast(body, i)
				if !ok {
					return false
				}
				i = end
				state = jsonStateColon
			default:
				return false
			}
		case jsonStateComma:
			// The ',' consumed. A trailing comma is invalid in both
			// container kinds, so no closer is accepted here: the next
			// token is an object key or an array element, by container.
			// Unlike the state right after '{', this one has seen a member.
			switch c {
			case '{', '[':
				// Only an array takes a value here. Inside an object the
				// ',' demands a member key, so a nested container is
				// exactly the "invalid character '{' looking for beginning
				// of object key string" error encoding/json reports.
				if !jsonStackTop(stack, '[') {
					return false
				}
				stack = append(stack, c)
				if len(stack) > jsonMaxNestingDepth {
					return false
				}
				state = jsonStateKey
				if c == '[' {
					state = jsonStateValue
				}
				i++
			case '"':
				end, ok := jsonValidStringFast(body, i)
				if !ok {
					return false
				}
				i = end
				if jsonStackTop(stack, '[') {
					state = jsonStateAfter
				} else {
					state = jsonStateColon
				}
			case '-', '0', '1', '2', '3', '4', '5', '6', '7', '8', '9', 't', 'f', 'n':
				if !jsonStackTop(stack, '[') {
					return false // an object takes a key, never a scalar
				}
				end, ok := jsonValidScalarFast(body, i)
				if !ok {
					return false
				}
				i = end
				state = jsonStateAfter
			default:
				return false
			}
		case jsonStateColon:
			if c != ':' {
				return false
			}
			state = jsonStateValue
			i++
		case jsonStateAfter:
			switch c {
			case ',':
				if len(stack) == 0 {
					return false
				}
				// A trailing comma is invalid in both container kinds:
				// after a ',' the next token must be a value/key, never a
				// close. jsonStateComma rejects every closer.
				state = jsonStateComma
				i++
			case '}':
				if !jsonStackTop(stack, '{') {
					return false
				}
				stack = stack[:len(stack)-1]
				i++
			case ']':
				if !jsonStackTop(stack, '[') {
					return false
				}
				stack = stack[:len(stack)-1]
				i++
			default:
				return false
			}
		}
	}
	// The document must end with every container closed, on a completed
	// value or an empty container (state After), with no open key.
	return len(stack) == 0 && (state == jsonStateAfter)
}

// jsonStackTop reports whether the innermost open container is want and pops
// nothing; false when the stack is empty or holds something else.
func jsonStackTop(stack []byte, want byte) bool {
	return len(stack) > 0 && stack[len(stack)-1] == want
}

// jsonValidStringFast returns the offset just past the closing quote of the
// string at body[i], or ok=false when the string is malformed (raw control
// byte, invalid escape, unterminated). String interiors are the bulk of a
// request body, so clean words advance eight bytes at a time.
func jsonValidStringFast(body []byte, i int) (int, bool) {
	j := i + 1
	for j+8 <= len(body) {
		v := binary.LittleEndian.Uint64(body[j:])
		const ones = 0x0101010101010101
		const highs = 0x8080808080808080
		const bs = 0x5c5c5c5c5c5c5c5c
		const qt = 0x2222222222222222
		xq := v ^ qt
		xb := v ^ bs
		hits := (((xq-ones)&^xq | (xb-ones)&^xb | (v-0x20*ones)&^v) & highs)
		if hits == 0 {
			j += 8
			continue
		}
		k := j + int(bits.TrailingZeros64(hits)>>3)
		c := body[k]
		switch {
		case c == '"':
			return k + 1, true
		case c == '\\':
			return jsonValidStringEscapeWalk(body, i)
		default:
			return 0, false // control byte
		}
	}
	return jsonValidStringWalk(body, i)
}

// jsonValidStringWalk is the byte-at-a-time twin of jsonValidStringFast for
// the tail, the first escape, and any word that carries one.
func jsonValidStringWalk(body []byte, i int) (int, bool) {
	j := i + 1
	for j < len(body) {
		c := body[j]
		switch {
		case c == '"':
			return j + 1, true
		case c == '\\':
			return jsonValidStringEscapeWalk(body, i)
		case c < 0x20:
			return 0, false
		}
		j++
	}
	return 0, false
}

// jsonValidStringEscapeWalk validates every escape from the first backslash
// at or after body[i]: an escape is one of \" \\ \/ \b \f \n \r \t or \uXXXX
// with four hex digits. It returns the end offset (just past the string's
// closing quote) when the whole rest of the string is well formed.
func jsonValidStringEscapeWalk(body []byte, i int) (int, bool) {
	j := i + 1
	for j < len(body) {
		c := body[j]
		switch {
		case c == '"':
			return j + 1, true
		case c == '\\':
			if j+1 >= len(body) {
				return 0, false
			}
			switch body[j+1] {
			case '"', '\\', '/', 'b', 'f', 'n', 'r', 't':
				j += 2
			case 'u':
				if j+5 >= len(body) || !jsonHex4(body[j+2:j+6]) {
					return 0, false
				}
				j += 6
			default:
				return 0, false
			}
		case c < 0x20:
			return 0, false
		default:
			j++
		}
	}
	return 0, false
}

// jsonHex4 reports whether b is four hex digits.
func jsonHex4(b []byte) bool {
	for _, c := range b {
		if (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F') {
			continue
		}
		return false
	}
	return true
}

// jsonValidScalarFast validates a number or true/false/null literal starting
// at body[i] and returns the offset just past it. The grammar mirrors
// encoding/json exactly: no leading zeros, a digit required after the sign,
// after '.' and inside every exponent, and no other literal spelling.
func jsonValidScalarFast(body []byte, i int) (int, bool) {
	switch body[i] {
	case 't':
		return jsonLiteralEnd(body, i, 4, "true")
	case 'f':
		return jsonLiteralEnd(body, i, 5, "false")
	case 'n':
		return jsonLiteralEnd(body, i, 4, "null")
	}
	// Number: -?(0|[1-9][0-9]*)(\.[0-9]+)?([eE][+-]?[0-9]+)?
	j := i
	if body[j] == '-' {
		j++
		if j >= len(body) {
			return 0, false
		}
	}
	if body[j] < '0' || body[j] > '9' {
		return 0, false
	}
	if body[j] == '0' {
		j++
	} else {
		for j < len(body) && body[j] >= '0' && body[j] <= '9' {
			j++
		}
	}
	if j < len(body) && body[j] == '.' {
		j++
		if j >= len(body) || body[j] < '0' || body[j] > '9' {
			return 0, false
		}
		for j < len(body) && body[j] >= '0' && body[j] <= '9' {
			j++
		}
	}
	if j < len(body) && (body[j] == 'e' || body[j] == 'E') {
		j++
		if j < len(body) && (body[j] == '+' || body[j] == '-') {
			j++
		}
		if j >= len(body) || body[j] < '0' || body[j] > '9' {
			return 0, false
		}
		for j < len(body) && body[j] >= '0' && body[j] <= '9' {
			j++
		}
	}
	// The literal must end at a structural boundary, not inside bytes that
	// only look like part of it (encoding/json stops at ws, ',', '}', ']' or
	// ':' and rejects anything else glued on).
	if j < len(body) {
		switch body[j] {
		case ' ', '\t', '\n', '\r', ',', ':', '}', ']':
		default:
			return 0, false
		}
	}
	return j, true
}

// jsonLiteralEnd validates the exact spelling lit at body[i].
func jsonLiteralEnd(body []byte, i, n int, lit string) (int, bool) {
	if len(body)-i < n {
		return 0, false
	}
	for k := 0; k < n; k++ {
		if body[i+k] != lit[k] {
			return 0, false
		}
	}
	if i+n < len(body) {
		switch body[i+n] {
		case ' ', '\t', '\n', '\r', ',', ':', '}', ']':
		default:
			return 0, false
		}
	}
	return i + n, true
}

// hasEscapeOrControl reports whether b holds a backslash or a control byte
// (< 0x20): the two conditions that disqualify a JSON string from the plain
// fast path. The backslash test is a SIMD memchr and the control test the
// word-at-a-time hasControlByte pass; either short-circuits the other.
// (A fused SWAR pass over both measured ~1.9x slower on clean spans: the
// memchr runs at vector width and the control pass only borrows.)
func hasEscapeOrControl(b []byte) bool {
	return bytes.IndexByte(b, '\\') >= 0 || hasControlByte(b)
}

// hasControlByte reports whether b holds a byte below 0x20, which JSON does
// not allow inside a string. It reads eight bytes at a time: a byte is below
// 0x20 when subtracting 0x20 from it borrows into its high bit.
func hasControlByte(b []byte) bool {
	const ones = 0x0101010101010101
	const highs = 0x8080808080808080
	// Four words per iteration: the single-word loop is latency-bound on
	// the subtract-and-mask chain, and independent words overlap.
	for len(b) >= 32 {
		v0 := binary.LittleEndian.Uint64(b)
		v1 := binary.LittleEndian.Uint64(b[8:])
		v2 := binary.LittleEndian.Uint64(b[16:])
		v3 := binary.LittleEndian.Uint64(b[24:])
		if ((v0-0x20*ones)&^v0|((v1-0x20*ones)&^v1)|((v2-0x20*ones)&^v2)|((v3-0x20*ones)&^v3))&highs != 0 {
			return true
		}
		b = b[32:]
	}
	for len(b) >= 8 {
		v := binary.LittleEndian.Uint64(b)
		if (v-0x20*ones)&^v&highs != 0 {
			return true
		}
		b = b[8:]
	}
	for _, c := range b {
		if c < 0x20 {
			return true
		}
	}
	return false
}

// previewSkipSpaces advances i past preview-space bytes.
func previewSkipSpaces(raw []byte, i int) int {
	for i < len(raw) && isPreviewSpace(raw[i]) {
		i++
	}
	return i
}

// countPreviewWords counts the words addPreviewWords would feed for the
// JSON string at span, without storing any: the tail preview pass needs
// this count for messages older than its retained window, where feeding
// every word only to evict it from the ring is pure waste. Splitting must
// match addPreviewWords exactly, including the escaped-word path: a raw
// word holding a backslash decodes (json.Unmarshal) and contributes its
// decoded Fields; a raw word that fails to decode contributes nothing.
func countPreviewWords(body []byte, span jsonSpan) int {
	if span.Start < 0 || span.End > len(body) || span.End-span.Start < 2 || body[span.Start] != '"' {
		return 0
	}
	raw := body[span.Start+1 : span.End-1]
	n := 0
	for i := 0; i < len(raw); {
		i = previewSkipSpaces(raw, i)
		if i >= len(raw) {
			break
		}
		start := i
		var hasEsc bool
		i, hasEsc = previewWordEnd(raw, i)
		if hasEsc {
			var s string
			if err := json.Unmarshal(append(append([]byte{'"'}, raw[start:i]...), '"'), &s); err != nil {
				continue
			}
			n += len(strings.Fields(s))
			continue
		}
		n++
	}
	return n
}

// lastPreviewWords returns the last keep words (chronological) that
// addPreviewWords would feed for the JSON string at span, writing them
// into ring (len 30, keep <= 30) in its first slots. Words are
// sub-slices of the body, so retaining the last keep costs no per-word
// allocation even for a long string — the scan still walks every byte
// (the split must be exact), but nothing is appended beyond the ring.
func lastPreviewWords(body []byte, span jsonSpan, ring *[30][]byte, keep int) int {
	if keep <= 0 || keep > 30 {
		return 0
	}
	if span.Start < 0 || span.End > len(body) || span.End-span.Start < 2 || body[span.Start] != '"' {
		return 0
	}
	raw := body[span.Start+1 : span.End-1]
	pos, n := 0, 0
	for i := 0; i < len(raw); {
		i = previewSkipSpaces(raw, i)
		if i >= len(raw) {
			break
		}
		start := i
		var hasEsc bool
		i, hasEsc = previewWordEnd(raw, i)
		if hasEsc {
			var s string
			if err := json.Unmarshal(append(append([]byte{'"'}, raw[start:i]...), '"'), &s); err != nil {
				continue
			}
			for sub := range strings.FieldsSeq(s) {
				ring[pos] = []byte(sub)
				pos++
				if pos == keep {
					pos = 0
				}
				n++
			}
			continue
		}
		ring[pos] = raw[start:i]
		pos++
		if pos == keep {
			pos = 0
		}
		n++
	}
	if n > keep {
		n = keep
	}
	// Rotate the ring to chronological order in the first n slots.
	var tmp [30][]byte
	copy(tmp[:], ring[:])
	for j := 0; j < n; j++ {
		ring[j] = tmp[(pos-n+j+keep)%keep]
	}
	return n
}

// collectPreviewWordsInMessage appends the words feedPreviewMessage
// would feed for one message element to dst, in order, mirroring its
// shape exactly (system messages contribute nothing; content string or
// text/content parts of an array). Only the last keep words overall are
// retained (dst is the caller-owned ring in chronological order plus
// its length; callers pass keep=30): a message longer than keep
// contributes only its last keep words, which is all a last-30 window
// can hold from it. scratch threads the object-scan buffers.
func collectPreviewWordsInMessage(body []byte, elem jsonSpan, dst [][]byte, scratch []jsonSpan) ([][]byte, []jsonSpan) {
	m, scr, ok := jsonObjectAtScratch(body, elem, scratch)
	if !ok {
		return dst, scr
	}
	if roleSpan, found := findJSONMember(m, "role"); found {
		if jsonStringIs(body, roleSpan, "system") {
			return dst, scr
		}
	}
	contentSpan, contentFound := findJSONMember(m, "content")
	if !contentFound {
		return dst, scr
	}
	if contentSpan.Start < 0 || contentSpan.End > len(body) || contentSpan.Start >= contentSpan.End {
		return dst, scr
	}
	const keepAll = 30
	// push keeps only the last keepAll words in dst (chronological). The
	// caller passes a reused buffer and the loop below stops once it holds
	// keepAll words, so dst grows towards keepAll at most; the trim stays
	// for the general contract (a message alone can hand over keepAll).
	// The backing may be exactly keepAll long: append past it allocates a
	// fresh ladder per word, so trim by copy within the same array instead.
	push := func(w []byte) {
		if len(dst) < keepAll {
			dst = append(dst, w)
			return
		}
		copy(dst, dst[1:])
		dst[len(dst)-1] = w
	}
	switch body[contentSpan.Start] {
	case '"':
		var ring [30][]byte
		cnt := lastPreviewWords(body, contentSpan, &ring, keepAll)
		for j := 0; j < cnt; j++ {
			push(ring[j])
		}
		return dst, scr
	case '[':
		arrElems, ok := jsonArrayElements(body, contentSpan)
		if !ok {
			return dst, scr
		}
		for _, ae := range arrElems {
			am, scr2, ok := jsonObjectAtScratch(body, ae, scr)
			scr = scr2
			if !ok {
				continue
			}
			if tSpan, found := findJSONMember(am, "text"); found {
				var ring [30][]byte
				cnt := lastPreviewWords(body, tSpan, &ring, keepAll)
				for j := 0; j < cnt; j++ {
					push(ring[j])
				}
			} else if tSpan, found := findJSONMember(am, "content"); found {
				if tSpan.Start >= 0 && tSpan.End <= len(body) && tSpan.Start < tSpan.End && body[tSpan.Start] == '"' {
					var ring [30][]byte
					cnt := lastPreviewWords(body, tSpan, &ring, keepAll)
					for j := 0; j < cnt; j++ {
						push(ring[j])
					}
				}
			}
		}
		return dst, scr
	}
	return dst, scr
}

// countPreviewWordsInMessage counts the words feedPreviewMessage would
// feed for one message element, without storing any. It mirrors that
// function's shape exactly (system messages contribute nothing; content
// string or text/content parts of an array) so the tail pass can account
// for a skipped message's words in tail.total without the ring writes.
func countPreviewWordsInMessage(body []byte, elem jsonSpan, scratch []jsonSpan) (int, []jsonSpan) {
	m, scr, ok := jsonObjectAtScratch(body, elem, scratch)
	if !ok {
		return 0, scr
	}
	if roleSpan, found := findJSONMember(m, "role"); found {
		if jsonStringIs(body, roleSpan, "system") {
			return 0, scr
		}
	}
	contentSpan, contentFound := findJSONMember(m, "content")
	if !contentFound {
		return 0, scr
	}
	if contentSpan.Start < 0 || contentSpan.End > len(body) || contentSpan.Start >= contentSpan.End {
		return 0, scr
	}
	switch body[contentSpan.Start] {
	case '"':
		return countPreviewWords(body, contentSpan), scr
	case '[':
		arrElems, ok := jsonArrayElements(body, contentSpan)
		if !ok {
			return 0, scr
		}
		total := 0
		for _, ae := range arrElems {
			am, scr2, ok := jsonObjectAtScratch(body, ae, scr)
			scr = scr2
			if !ok {
				continue
			}
			if tSpan, found := findJSONMember(am, "text"); found {
				total += countPreviewWords(body, tSpan)
			} else if tSpan, found := findJSONMember(am, "content"); found {
				if tSpan.Start >= 0 && tSpan.End <= len(body) && tSpan.Start < tSpan.End && body[tSpan.Start] == '"' {
					total += countPreviewWords(body, tSpan)
				}
			}
		}
		return total, scr
	}
	return 0, scr
}

// previewWordEnd returns the end of the raw word starting at i (raw[i] is
// not a preview-space byte) and whether the word holds a backslash. The
// scan records the backslash as it walks, so the caller does not re-scan
// the word for one.
func previewWordEnd(raw []byte, i int) (int, bool) {
	hasEsc := false
	for i < len(raw) && !isPreviewSpace(raw[i]) {
		if raw[i] == '\\' {
			hasEsc = true
		}
		i++
	}
	return i, hasEsc
}

// skipJSONSpace returns the offset of the first byte at or after i that is
// not JSON whitespace. Every JSON whitespace byte is <= ' ' (space, tab,
// LF, CR), so the common non-space byte is one compare; the slow arm keeps
// the exact verdict for control bytes, which are not whitespace and stop
// the skip too.
func skipJSONSpace(body []byte, i int) int {
	for i < len(body) {
		if c := body[i]; c > ' ' {
			return i
		} else if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			i++
		} else {
			return i
		}
	}
	return i
}

// jsonKeyName decodes an object key interior (the raw bytes between the
// quotes). The fast path is a key with no escape sequence in it; one with
// escapes is rare enough to decode properly, by re-quoting the interior
// for the decoder -- passing the bare interior to Unmarshal always
// errored, so every escaped key failed its whole object scan.
func jsonKeyName(raw []byte) (string, bool) {
	if bytes.IndexByte(raw, '\\') < 0 {
		return string(raw), true
	}
	quoted := make([]byte, 0, len(raw)+2)
	quoted = append(quoted, '"')
	quoted = append(quoted, raw...)
	quoted = append(quoted, '"')
	var key string
	if err := json.Unmarshal(quoted, &key); err != nil {
		return "", false
	}
	return key, true
}

// jsonKeyIs reports whether the raw key bytes at body[keyStart+1:keyEnd-1]
// equal target, decoding an escaped key and declining a malformed one
// (jsonKeyName's contract). The common unescaped key compares in place,
// with no string materialization -- walkJSONForKeys and
// walkJSONForAnyKey ranked among the top allocators on every tool-bearing
// stream (one map lookup per member, per event) for no reason but the
// string conversion.
func jsonKeyIs(body []byte, keyStart, keyEnd int, target string) (bool, bool) {
	raw := body[keyStart+1 : keyEnd-1]
	if bytes.IndexByte(raw, '\\') < 0 {
		return len(raw) == len(target) && string(raw) == target, true
	}
	key, ok := jsonKeyName(raw)
	if !ok {
		return false, false
	}
	return key == target, true
}

// anyFieldMatches reports whether the key at body[keyStart+1:keyEnd-1]
// names a member of fields, with jsonKeyName's contract: an unescaped
// key is looked up without materializing it (a []byte-keyed map would
// need one; the single string conversion is avoided in place via a
// bytes.Equal-style probe -- Go maps cannot key on []byte without a
// conversion, so compare against each field directly, which is exact
// for the singleton sets every caller uses, and fall back to the
// string form for larger sets). A malformed escaped key declines.
func anyFieldMatches(body []byte, keyStart, keyEnd int, fields map[string]bool) (bool, bool) {
	raw := body[keyStart+1 : keyEnd-1]
	if bytes.IndexByte(raw, '\\') < 0 {
		if len(fields) == 1 {
			for f := range fields {
				return len(raw) == len(f) && string(raw) == f, true
			}
		}
		return fields[string(raw)], true
	}
	key, ok := jsonKeyName(raw)
	if !ok {
		return false, false
	}
	return fields[key], true
}

// findJSONMember returns the span of the top-level member named key. A
// duplicated key resolves to the last one, which is what decoding the body
// into a map did.
func findJSONMember(obj jsonObject, key string) (jsonSpan, bool) {
	var found jsonSpan
	ok := false
	for _, s := range obj.Spans {
		if spanKeyEq(s.Key, key) {
			found = s
			ok = true
		}
	}
	return found, ok
}

// spanKeyEq reports whether a raw (escape-decoded) member key equals the
// plain ASCII name key. Length-first so the common miss (a different member
// entirely) is one integer compare; no []byte(key) conversion alloc.
func spanKeyEq(key []byte, name string) bool {
	if len(key) != len(name) {
		return false
	}
	return bytes.Equal(key, unsafe.Slice(unsafe.StringData(name), len(name)))
}

// skipJSONStringFast finds the end of the string at body[i] without the
// full validation scanJSONString performs: one memchr pass for the closing
// quote, with backslash-parity handling so an escaped quote does not end
// the string. It does not reject control bytes. It serves the per-attempt
// model-name splice, whose bodies the chat handlers have already validated
// once (scanRequestBody / encoder output); the exact-validation paths keep
// using scanJSONString.
//
// The backward twin is jsonJSONStringStartBack: a string's interior holds
// no unescaped quote, so the previous string start is found by scanning
// back over the interior to its opening quote (escaped quotes are skipped
// by the same backslash parity the forward form counts). jsonArrayTailSpans
// uses it to bound a trailing element without scanning from the front.
func skipJSONStringFast(body []byte, i int) (int, bool) {
	j := i + 1
	for {
		q := bytes.IndexByte(body[j:], '"')
		if q < 0 {
			return 0, false
		}
		q += j
		bs := 0
		for k := q - 1; k > i && body[k] == '\\'; k-- {
			bs++
		}
		if bs%2 == 0 {
			return q + 1, true
		}
		j = q + 1
		if j >= len(body) {
			return 0, false
		}
	}
}

// skipJSONValueFast is scanJSONValue with the cheap string skipper for
// container interiors: it finds the same end offset on every well-formed
// value at a third of the passes (one memchr per string instead of quote +
// backslash + control). Literals run to the next structural character,
// exactly as scanJSONValue.
func skipJSONValueFast(body []byte, i int) (int, bool) {
	if i >= len(body) {
		return 0, false
	}
	switch body[i] {
	case '"':
		return skipJSONStringFast(body, i)
	case '{', '[':
		depth := 0
		for j := i; j < len(body); {
			switch body[j] {
			case '"':
				end, ok := skipJSONStringFast(body, j)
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
		// A number, true, false or null: it runs to the next structural
		// character. The first byte must be able to start one (mirrors
		// scanJSONValue: a `}` here is a missing value, not a literal).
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

// jsonJSONStringStartBack returns the offset of the opening quote of the
// string whose closing quote is body[q] (q at the quote). Interior quotes
// are all escaped, so walking back to the first quote preceded by an even
// run of backslashes lands on the opener; requires q >= 1 and body[q] == '"'.
func jsonJSONStringStartBack(body []byte, q int) (int, bool) {
	for k := q - 1; k >= 0; k-- {
		if body[k] != '"' {
			continue
		}
		bs := 0
		for m := k - 1; m >= 0 && body[m] == '\\'; m-- {
			bs++
		}
		if bs%2 == 0 {
			return k, true
		}
	}
	return 0, false
}

// scanJSONValueBack returns the start of the value that ends just before
// body[i] (i at the first byte after the value, already space-skipped by
// the caller): the backward twin of skipJSONValueFast. Containers close
// with } or ], strings with a quote, literals run back to a delimiter.
func scanJSONValueBack(body []byte, i int) (int, bool) {
	if i <= 0 || i > len(body) {
		return 0, false
	}
	switch body[i-1] {
	case '"':
		return jsonJSONStringStartBack(body, i-1)
	case '}', ']':
		depth := 0
		for j := i - 1; j >= 0; j-- {
			switch body[j] {
			case '"':
				s, ok := jsonJSONStringStartBack(body, j)
				if !ok {
					return 0, false
				}
				j = s
			case '{', '[':
				depth--
				if depth == 0 {
					return j, true
				}
			case '}', ']':
				depth++
			}
		}
		return 0, false
	default:
		// Literal: runs back to the preceding delimiter. The delimiter
		// set excludes the literal's own bytes, and ':' is included
		// because a value may follow an object key.
		j := i - 1
		for j >= 0 {
			switch body[j] {
			case '[', '{', ',', ':', ' ', '\t', '\n', '\r':
				start := j + 1
				if start >= i {
					return 0, false
				}
				if c := body[start]; c != '-' && (c < '0' || c > '9') && c != 't' && c != 'f' && c != 'n' {
					return 0, false
				}
				return start, true
			}
			j--
		}
		return 0, false
	}
}

// jsonArrayTailSpans is the backward twin of jsonArrayLastElementSpans: it
// collects the spans of the last maxWalk elements by walking back from the
// closing bracket, validating each element with the cheap skipper instead
// of the exact scanner (handlers have already validated the body once;
// malformed input degrades the same way). Spans come back in array order;
// walkedAll reports whether the walk reached the array start with every
// element in hand. fn returning false stops the walk.
func jsonArrayTailSpans(body []byte, span jsonSpan, maxWalk int, fn func(start, end int) bool) (walkedAll bool) {
	if span.Start < 0 || span.End > len(body) || span.Start >= span.End || body[span.Start] != '[' {
		return false
	}
	if maxWalk <= 0 {
		return true
	}
	end := span.End - 1
	if body[end] != ']' {
		return false
	}
	// pos is the offset just past the current element (space-skipped), or
	// the closing bracket for the first step.
	pos := end
	left := span.Start + 1
	// Pre-grow to the walk bound: the append-growth series was the top
	// allocation site of the tail walk (a fresh ladder per call).
	rev := make([]jsonSpan, 0, maxWalk)
	for len(rev) < maxWalk {
		for pos > left && (body[pos-1] == ' ' || body[pos-1] == '\t' || body[pos-1] == '\n' || body[pos-1] == '\r') {
			pos--
		}
		if pos <= left {
			// Array start: walked everything there was.
			for k := len(rev) - 1; k >= 0; k-- {
				if !fn(rev[k].Start, rev[k].End) {
					return false
				}
			}
			return true
		}
		start, ok := scanJSONValueBack(body, pos)
		if !ok || start < left {
			return false
		}
		rev = append(rev, jsonSpan{Start: start, End: pos})
		// Step over the separator to the previous element's end.
		p := start
		for p > left && (body[p-1] == ' ' || body[p-1] == '\t' || body[p-1] == '\n' || body[p-1] == '\r') {
			p--
		}
		if p <= left {
			for k := len(rev) - 1; k >= 0; k-- {
				if !fn(rev[k].Start, rev[k].End) {
					return false
				}
			}
			return true
		}
		if body[p-1] != ',' {
			return false
		}
		pos = p - 1
		if len(rev) == maxWalk {
			break
		}
	}
	for k := len(rev) - 1; k >= 0; k-- {
		if !fn(rev[k].Start, rev[k].End) {
			return false
		}
	}
	// Bound reached: more elements may precede, so walkedAll is false.
	return false
}

// scanTopLevelMember walks the top-level members of the object at the start
// of body and reports the span of the LAST member named key (what decoding
// the body into a map resolves a duplicated key to), the offset of the
// closing brace, and whether the whole document is one well-formed object.
// It is the per-attempt counterpart of scanJSONObject + findJSONMember for
// ReplaceModelName, which runs on the original client body for every
// fallback attempt: the full span scan walked -- and triple-pass
// string-scanned -- the entire messages array on every attempt merely to
// reach a "model" member near the front. Values are skipped with the cheap
// skipper; keys keep the exact scanner. Independence from the handler's
// one-time validation is preserved where it is structural: unbalanced
// containers, a missing colon, a trailing comma and trailing bytes after
// the object all report ok=false, and the caller falls back to the decoder,
// which answers the same error the full scan used to.
func scanTopLevelMember(body []byte, key string) (span jsonSpan, objEnd int, found, ok bool) {
	i := skipJSONSpace(body, 0)
	if i >= len(body) || body[i] != '{' {
		return jsonSpan{}, 0, false, false
	}
	i++
	keyB := []byte(key)
	for {
		i = skipJSONSpace(body, i)
		if i >= len(body) {
			return jsonSpan{}, 0, false, false
		}
		if body[i] == '}' {
			objEnd = i
			if skipJSONSpace(body, objEnd+1) != len(body) {
				return jsonSpan{}, 0, false, false
			}
			return span, objEnd, found, true
		}
		if body[i] != '"' {
			return jsonSpan{}, 0, false, false
		}
		keyStart := i
		keyEnd, kok := scanJSONString(body, i)
		if !kok {
			return jsonSpan{}, 0, false, false
		}
		i = skipJSONSpace(body, keyEnd)
		if i >= len(body) || body[i] != ':' {
			return jsonSpan{}, 0, false, false
		}
		i = skipJSONSpace(body, i+1)
		valStart := i
		valEnd, vok := skipJSONValueFast(body, i)
		if !vok {
			return jsonSpan{}, 0, false, false
		}
		rawKey := body[keyStart+1 : keyEnd-1]
		if bytes.IndexByte(rawKey, '\\') >= 0 {
			decoded, good := jsonKeyName(rawKey)
			if !good {
				return jsonSpan{}, 0, false, false
			}
			rawKey = []byte(decoded)
		}
		if bytes.Equal(rawKey, keyB) {
			span = jsonSpan{Key: rawKey, Start: valStart, End: valEnd}
			found = true
		}
		i = skipJSONSpace(body, valEnd)
		if i >= len(body) {
			return jsonSpan{}, 0, false, false
		}
		switch body[i] {
		case ',':
			i = skipJSONSpace(body, i+1)
			if i < len(body) && body[i] == '}' {
				// A trailing comma is not JSON.
				return jsonSpan{}, 0, false, false
			}
			continue
		case '}':
			objEnd = i
			if skipJSONSpace(body, objEnd+1) != len(body) {
				return jsonSpan{}, 0, false, false
			}
			return span, objEnd, found, true
		}
		return jsonSpan{}, 0, false, false
	}
}

// bodyScanModelSpanOK reports whether bs's cached "model" span still names
// the model member of body. The check is purely local to the span: bounds,
// a value start that could begin a JSON value, a backwards walk to the
// member's key -- its opening quote preceded by an even backslash run, the
// raw key decoding to "model", and only JSON space then ':' between key
// and value -- and the value at span.Start scanning (fast skipper, so the
// work is sized by the value, not the conversation) to exactly span.End.
// The end check is what keeps a stale span from splicing a body whose
// model value is shorter or longer than the scanned one. A body rebuilt
// by another splice (a previously replaced model name of the same length)
// may satisfy it too; that is harmless because splicing through the same
// span on those bytes yields exactly what ReplaceModelName yields on
// them, and the call sites pass the original client body anyway.
func bodyScanModelSpanOK(body []byte, bs *bodyScan) bool {
	if bs == nil || !bs.ok || !bs.hasModel {
		return false
	}
	sp := bs.model
	if sp.Start < 0 || sp.End < sp.Start || sp.End > len(body) {
		return false
	}
	if sp.Start >= sp.End {
		return false
	}
	switch body[sp.Start] {
	case ',', ':', '}', ']', ' ', '\t', '\n', '\r':
		return false
	}
	if end, ok := skipJSONValueFast(body, sp.Start); !ok || end != sp.End {
		return false
	}
	// Between the key's closing quote and the value: spaces, one colon,
	// spaces. Walk back from the value start.
	i := sp.Start
	for i > 0 && isJSONSpaceByte(body[i-1]) {
		i--
	}
	if i == 0 || body[i-1] != ':' {
		return false
	}
	i--
	for i > 0 && isJSONSpaceByte(body[i-1]) {
		i--
	}
	if i == 0 || body[i-1] != '"' {
		return false
	}
	keyStart, good := jsonJSONStringStartBack(body, i-1)
	if !good {
		return false
	}
	rawKey := body[keyStart+1 : i-1]
	if bytes.IndexByte(rawKey, '\\') >= 0 {
		name, good := jsonKeyName(rawKey)
		return good && name == "model"
	}
	return string(rawKey) == "model"
}

func isJSONSpaceByte(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\r'
}

// chatHead is the routing head of a chat-completions body: the only members
// the handlers read before routing.
type chatHead struct {
	Model     string
	Stream    bool
	MaxTokens *int
}

// scanChatHead reads model/stream/max_tokens from the top-level spans of
// body without a whole-document decode. ok=false means the body is not one
// JSON object the span scanner understands (or a head member carries the
// wrong type), and the caller falls back to encoding/json, which both
// validates and reports the same 400 the decode used to. A valid body whose
// messages are malformed still scans: the upstream answers that, and the
// gateway's own validation is the routing knobs only.
func scanChatHead(body []byte) (head chatHead, ok bool) {
	s := scanRequestBody(body)
	if !s.ok {
		return chatHead{}, false
	}
	return chatHeadFromScan(body, s)
}

// chatHeadFromScan reads the routing head from a cached scan. ok=false has
// the same meaning (and the same decode fallback) as scanChatHead.
func chatHeadFromScan(body []byte, s *bodyScan) (head chatHead, ok bool) {
	if s == nil || !s.ok {
		return chatHead{}, false
	}
	obj := s.obj
	if span, found := findJSONMember(obj, "model"); found {
		s, isStr := jsonStringValue(body, span, true)
		if !isStr {
			return chatHead{}, false
		}
		head.Model = s
	}
	if span, found := findJSONMember(obj, "stream"); found {
		v := jsonLiteralValue(body, span, true)
		switch {
		case bytes.Equal(v, []byte("true")):
			head.Stream = true
		case bytes.Equal(v, []byte("false")):
		default:
			return chatHead{}, false
		}
	}
	if span, found := findJSONMember(obj, "max_tokens"); found {
		var n int
		if err := json.Unmarshal(jsonLiteralValue(body, span, true), &n); err != nil {
			return chatHead{}, false
		}
		head.MaxTokens = &n
	}
	return head, true
}

// replaceJSONValue returns body with the value at span replaced by value.
func replaceJSONValue(body []byte, span jsonSpan, value []byte) []byte {
	out := make([]byte, 0, len(body)-(span.End-span.Start)+len(value))
	out = append(out, body[:span.Start]...)
	out = append(out, value...)
	out = append(out, body[span.End:]...)
	return out
}

// replaceJSONValuePooled is replaceJSONValue into a buffer from
// requestBodyBufPool. The caller owns the returned slice's backing array and
// recycles it with putRequestBodyBuf once the request is done with it.
func replaceJSONValuePooled(body []byte, span jsonSpan, value []byte) []byte {
	want := len(body) - (span.End - span.Start) + len(value)
	bp := requestBodyBufPool.Get().(*[]byte)
	buf := *bp
	if cap(buf) < want {
		buf = make([]byte, 0, want)
	}
	buf = buf[:0]
	buf = append(buf, body[:span.Start]...)
	buf = append(buf, value...)
	buf = append(buf, body[span.End:]...)
	*bp = buf
	return buf
}

// insertJSONMember adds a top-level member to the JSON object in body. The
// member lands after the last existing one and every existing byte stays
// where the client put it.
func insertJSONMember(body []byte, objEnd int, key string, value []byte) []byte {
	member := make([]byte, 0, len(key)+len(value)+4)
	member = append(member, '"')
	member = append(member, key...)
	member = append(member, '"', ':')
	member = append(member, value...)

	// Drop the whitespace that separated the last member from the closing
	// brace, so the new member does not inherit it.
	cut := objEnd
	for cut > 0 {
		switch body[cut-1] {
		case ' ', '\t', '\n', '\r':
			cut--
			continue
		}
		break
	}
	out := make([]byte, 0, len(body)+len(member)+1)
	out = append(out, body[:cut]...)
	if cut > 0 && body[cut-1] != '{' {
		out = append(out, ',')
	}
	out = append(out, member...)
	out = append(out, body[cut:]...)
	return out
}

// insertJSONMemberReusing adds a top-level member without allocating a copy of
// the body when the buffer has spare capacity. Request bodies read by the
// gateway are sized from Content-Length plus a small headroom, so the one
// member the gateway injects (max_tokens) lands in that headroom instead of
// forcing every request to be copied.
func insertJSONMemberReusing(body []byte, objEnd int, key string, value []byte) []byte {
	member := make([]byte, 0, len(key)+len(value)+4)
	member = append(member, '"')
	member = append(member, key...)
	member = append(member, '"', ':')
	member = append(member, value...)

	cut := objEnd
	for cut > 0 {
		switch body[cut-1] {
		case ' ', '\t', '\n', '\r':
			cut--
			continue
		}
		break
	}
	sep := 0
	if cut > 0 && body[cut-1] != '{' {
		sep = 1
	}
	need := sep + len(member)
	if cap(body)-len(body) < need {
		return insertJSONMember(body, objEnd, key, value)
	}
	// Shift the closing brace (and any trailing whitespace) right by need, then
	// write the separator and the member into the gap. copy handles the
	// overlapping move.
	tail := body[cut:]
	oldLen := len(body)
	body = body[:oldLen+need]
	copy(body[cut+need:], tail)
	if sep > 0 {
		body[cut] = ','
	}
	copy(body[cut+sep:], member)
	return body
}

// jsonStringIs reports whether the string at span is want.
//
// It compares the bytes in place when the string carries no escape sequence,
// which is the case for every field the request path looks at, so a walk over
// a large conversation does not allocate a string per field.
func jsonStringIs(body []byte, span jsonSpan, want string) bool {
	if span.Start < 0 || span.End > len(body) || span.End-span.Start < 2 {
		return false
	}
	if body[span.Start] != '"' || body[span.End-1] != '"' {
		return false
	}
	raw := body[span.Start+1 : span.End-1]
	if bytes.IndexByte(raw, '\\') >= 0 {
		s, ok := jsonStringValue(body, span, true)
		return ok && s == want
	}
	return string(raw) == want
}

// jsonStringValue decodes the string at span.
//
// A plain string (no escapes, no control bytes, valid UTF-8) decodes to its
// raw inner bytes, so short plain values — model names, roles, tool names —
// skip the json.Unmarshal entirely: measured ~7x faster, 3x fewer allocs.
// The gates preserve Unmarshal's exact semantics on every other shape:
// escaped/control bytes and invalid UTF-8 (which Unmarshal rewrites with
// U+FFFD) still take the decoder.
func jsonStringValue(body []byte, span jsonSpan, found bool) (string, bool) {
	if !found || span.Start < 0 || span.End > len(body) || span.End-span.Start < 2 || body[span.Start] != '"' || body[span.End-1] != '"' {
		return "", false
	}
	raw := body[span.Start:span.End]
	inner := raw[1 : len(raw)-1]
	if len(inner) <= 64 && !hasEscapeOrControl(inner) && utf8.Valid(inner) {
		return string(inner), true
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", false
	}
	return s, true
}

// hashJSONValue writes the JSON value to h with insignificant whitespace
// removed. Whitespace inside a string is content, not formatting, so it is
// kept.
func hashJSONValue(h hash.Hash, raw []byte) {
	start := 0
	inString := false
	escaped := false
	for i := 0; i < len(raw); i++ {
		c := raw[i]
		if inString {
			switch {
			case escaped:
				escaped = false
			case c == '\\':
				escaped = true
			case c == '"':
				inString = false
			}
			continue
		}
		if c == '"' {
			inString = true
			continue
		}
		switch c {
		case ' ', '\t', '\n', '\r':
			h.Write(raw[start:i])
			start = i + 1
		}
	}
	h.Write(raw[start:])
}

// Editing spans.

// jsonEdit replaces body[Start:End] with Replacement. An empty range
// (Start == End) inserts instead.
type jsonEdit struct {
	Start       int
	End         int
	Replacement []byte
}

// applyJSONEdits returns body with every edit applied. Edits may be given in
// any order; they must not overlap. Anything out of range or overlapping is
// rejected wholesale and the original body is returned, so a malformed edit
// can never produce malformed JSON.
func applyJSONEdits(body []byte, edits []jsonEdit) []byte {
	if len(edits) == 0 {
		return body
	}
	sorted := make([]jsonEdit, len(edits))
	copy(sorted, edits)
	for _, e := range sorted {
		if e.Start < 0 || e.End < e.Start || e.End > len(body) {
			return body
		}
	}
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Start < sorted[j].Start })
	size := len(body)
	for i, e := range sorted {
		if i > 0 && e.Start < sorted[i-1].End {
			return body
		}
		size += len(e.Replacement) - (e.End - e.Start)
	}
	if size < 0 {
		return body
	}
	out := make([]byte, 0, size)
	at := 0
	for _, e := range sorted {
		out = append(out, body[at:e.Start]...)
		out = append(out, e.Replacement...)
		at = e.End
	}
	return append(out, body[at:]...)
}

// jsonLiteralValue returns the raw value at span with surrounding whitespace
// removed. It is the byte form of a json.RawMessage member.
func jsonLiteralValue(body []byte, span jsonSpan, found bool) []byte {
	if !found || span.Start < 0 || span.End > len(body) || span.Start > span.End {
		return nil
	}
	return bytes.TrimSpace(body[span.Start:span.End])
}

// nonNullRawMessage clones an explicit raw value; absent/null become nil so
// decode and span routes omit the same optional passthrough fields.
func nonNullRawMessage(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return nil
	}
	return append(json.RawMessage(nil), raw...)
}

// encodeJSONString encodes s as a JSON string with HTML escaping off:
// a rewritten field must not inflate '<' to < on the wire, and
// every consumer decodes either form identically.
func encodeJSONString(s string) []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(s); err != nil {
		return []byte(`""`)
	}
	return bytes.TrimRight(buf.Bytes(), "\n")
}

// appendJSONString appends s as a JSON string (HTML escaping off, the
// emit path's wire form) to dst. UTF-8 handling matches the encoder that
// preceded it: bytes >= 0x80 pass through unchanged (DEL included);
// invalid sequences are NOT replaced with U+FFFD, because every caller
// feeds it text the JSON decoder already validated.
func appendJSONString(dst []byte, s string) []byte {
	if len(s) == 0 {
		return append(dst, '"', '"')
	}
	return appendJSONEncoded(dst, unsafe.Slice(unsafe.StringData(s), len(s)))
}

// appendJSONEncoded appends the JSON string encoding of b to dst (HTML
// escaping off). The interior scan jumps over runs of clean bytes a word
// at a time; any quote, backslash, or control byte decides scalar for the
// rest of the string, so the output is byte-identical to the scalar
// escape scan on every input.
func appendJSONEncoded(dst, b []byte) []byte {
	const ones = 0x0101010101010101
	const highs = 0x8080808080808080
	dst = append(dst, '"')
	start := 0
	for start+8 <= len(b) {
		v := binary.LittleEndian.Uint64(b[start : start+8])
		xq := v ^ 0x2222222222222222 // '"' broadcast
		xb := v ^ 0x5c5c5c5c5c5c5c5c // '\\' broadcast
		// DEL (0x7f) passes through unchanged, so it does not count as a
		// hit; only quote, backslash and control bytes do.
		hits := ((xq-ones)&^xq | (v-0x20*ones)&^v | (xb-ones)&^xb) & highs
		if hits != 0 {
			break
		}
		start += 8
	}
	if start > 0 {
		dst = append(dst, b[:start]...)
	}
	rest := b[start:]
	for i := 0; i < len(rest); i++ {
		c := rest[i]
		if c >= 0x20 && c != '"' && c != '\\' {
			continue
		}
		dst = append(dst, rest[:i]...)
		switch c {
		case '"', '\\':
			dst = append(dst, '\\', c)
		case '\b':
			dst = append(dst, '\\', 'b')
		case '\f':
			dst = append(dst, '\\', 'f')
		case '\n':
			dst = append(dst, '\\', 'n')
		case '\r':
			dst = append(dst, '\\', 'r')
		case '\t':
			dst = append(dst, '\\', 't')
		default:
			dst = append(dst, '\\', 'u', '0', '0', hexDigit[c>>4], hexDigit[c&0xF])
		}
		rest = rest[i+1:]
		i = -1
	}
	dst = append(dst, rest...)
	return append(dst, '"')
}

const hexDigit = "0123456789abcdef"

// deltaFields locates choices[0].delta in a chat-completion chunk payload
// and returns that delta's object plus the spans of its text members
// (content, reasoning, reasoning_content; last occurrence wins, as the
// decoder resolves duplicates). ok=false for every shape the span walk
// cannot prove the decoder reads identically -- a missing or duplicated
// "choices"/"delta" key, an escaped key at any level read, a non-object
// first choice or delta, a text member that is not a decodable string --
// and the caller runs its map decode instead. A later choice carrying a
// delta also declines: the walk read only the first choice, the decoder
// read every choice before resolving [0].
func deltaFields(payload []byte) (jsonObject, map[string]jsonSpan, bool) {
	root, ok := scanJSONObject(payload)
	if !ok || hasEscapedKey(payload, root) {
		return jsonObject{}, nil, false
	}
	choicesSpan, found := findJSONMember(root, "choices")
	if !found || countJSONMember(root, "choices") != 1 {
		return jsonObject{}, nil, false
	}
	elems, ok := jsonArrayElements(payload, choicesSpan)
	if !ok || len(elems) == 0 {
		return jsonObject{}, nil, false
	}
	for _, el := range elems[1:] {
		if el.Start < len(payload) && payload[el.Start] == '{' {
			obj, ok := scanJSONObjectAt(payload, el.Start, nil)
			if !ok {
				return jsonObject{}, nil, false
			}
			if _, has := findJSONMember(obj, "delta"); has {
				return jsonObject{}, nil, false
			}
		}
	}
	first := elems[0]
	if first.Start >= len(payload) || payload[first.Start] != '{' {
		return jsonObject{}, nil, false
	}
	choice, ok := scanJSONObjectAt(payload, first.Start, nil)
	if !ok || hasEscapedKey(payload, choice) || countJSONMember(choice, "delta") > 1 {
		return jsonObject{}, nil, false
	}
	deltaSpan, found := findJSONMember(choice, "delta")
	if !found || deltaSpan.Start >= len(payload) || payload[deltaSpan.Start] != '{' {
		return jsonObject{}, nil, false
	}
	delta, ok := scanJSONObjectAt(payload, deltaSpan.Start, nil)
	if !ok || hasEscapedKey(payload, delta) {
		return jsonObject{}, nil, false
	}
	fields := make(map[string]jsonSpan, 3)
	for _, name := range []string{"content", "reasoning", "reasoning_content"} {
		if span, found := findJSONMember(delta, name); found {
			// spanStringValue reads null as "" -- the map decode's
			// zero value for a failed string assertion -- so a null
			// text member stays on the span path (its span is
			// replaced only if the feed emits text). Any other
			// non-string declines.
			if _, sok := spanStringValue(payload, span); !sok {
				return jsonObject{}, nil, false
			}
			fields[name] = span
		}
	}
	return delta, fields, true
}

// countJSONMember counts the members of obj named key.
func countJSONMember(obj jsonObject, key string) int {
	n := 0
	for _, s := range obj.Spans {
		if spanKeyEq(s.Key, key) {
			n++
		}
	}
	return n
}

// jsonObjectInsertion returns the offset at which another member can be
// written into obj and the separator that must precede it ("," unless the
// object is empty). The whitespace between the last member and the closing
// brace is not disturbed.
func jsonObjectInsertion(body []byte, obj jsonObject) (int, string) {
	cut := obj.End
	for cut > 0 {
		switch body[cut-1] {
		case ' ', '\t', '\n', '\r':
			cut--
			continue
		}
		break
	}
	if len(obj.Spans) == 0 {
		return cut, ""
	}
	return cut, ","
}

// jsonArrayElements returns the spans of the elements of the array at span.
// It fails when the value is not an array.
// jsonArrayElementsScratch is jsonArrayElements with a caller-owned
// element scratch: the loop that walks a long array pays the slice growth
// once instead of per call, and the scratch can be recycled by a pool.
func jsonArrayElementsScratch(body []byte, span jsonSpan, dst []jsonSpan) ([]jsonSpan, bool) {
	if span.Start < 0 || span.End > len(body) || span.Start >= span.End || body[span.Start] != '[' {
		return nil, false
	}
	end := span.End - 1
	if body[end] != ']' {
		return nil, false
	}
	i := skipJSONSpace(body, span.Start+1)
	if i == end {
		return dst[:0], true
	}
	for {
		stop, ok := scanJSONValue(body, i)
		if !ok || stop > end {
			return nil, false
		}
		dst = append(dst, jsonSpan{Start: i, End: stop})
		i = skipJSONSpace(body, stop)
		if i == end {
			return dst, true
		}
		if i > end || body[i] != ',' {
			return nil, false
		}
		i = skipJSONSpace(body, i+1)
	}
}

func jsonArrayElements(body []byte, span jsonSpan) ([]jsonSpan, bool) {
	return jsonArrayElementsScratch(body, span, nil)
}

// jsonArrayLastElementSpans walks the elements of the array at span in array
// order, calling fn for each of the last maxWalk elements. fn returning false
// stops the walk. It reports whether every element was walked (nothing was
// dropped by the bound).
//
// The walk exists for previewSnippets' last window: a long conversation's
// newest turns are the only ones the window can contain, and finding them by
// materializing every element span (or feeding every message) cost a
// whole-body scan per request.
func jsonArrayLastElementSpans(body []byte, span jsonSpan, maxWalk int, fn func(start, end int) bool) (walkedAll bool) {
	if span.Start < 0 || span.End > len(body) || span.Start >= span.End || body[span.Start] != '[' {
		return false
	}
	if maxWalk <= 0 {
		return true
	}
	end := span.End - 1
	if body[end] != ']' {
		return false
	}
	// First pass: record the starts (and ends) of the last maxWalk elements.
	// The ends are kept alongside the starts so the feed pass never rescans
	// an element's bytes a second time.
	i := skipJSONSpace(body, span.Start+1)
	if i == end {
		return true
	}
	walkedAll = true
	var starts []int
	var stops []int
	for {
		stop, ok := scanJSONValue(body, i)
		if !ok || stop > end {
			return false
		}
		starts = append(starts, i)
		stops = append(stops, stop)
		if len(starts) > maxWalk {
			// Drop everything but the last maxWalk elements: keep the ring.
			starts = append(starts[:0], starts[len(starts)-maxWalk:]...)
			stops = append(stops[:0], stops[len(stops)-maxWalk:]...)
			walkedAll = false
		}
		i = skipJSONSpace(body, stop)
		if i == end {
			break
		}
		if i > end || body[i] != ',' {
			return false
		}
		i = skipJSONSpace(body, i+1)
	}
	// Second pass: feed the kept elements in array order.
	for k, s := range starts {
		if !fn(s, stops[k]) {
			return false
		}
	}
	return walkedAll
}

// jsonArrayInsertion returns the offset at which another element can be
// written into the array at span and the separator that must precede it.
func jsonArrayInsertion(body []byte, span jsonSpan, elems []jsonSpan) (int, string, bool) {
	if span.Start < 0 || span.End > len(body) || span.Start >= span.End || body[span.Start] != '[' {
		return 0, "", false
	}
	end := span.End - 1
	if body[end] != ']' {
		return 0, "", false
	}
	for end > span.Start+1 {
		switch body[end-1] {
		case ' ', '\t', '\n', '\r':
			end--
			continue
		}
		break
	}
	if len(elems) == 0 {
		return end, "", true
	}
	return end, ",", true
}

// encodeJSONArray joins already-encoded values into a JSON array.
func encodeJSONArray(values [][]byte) []byte {
	size := 2
	for _, v := range values {
		size += len(v) + 1
	}
	out := make([]byte, 0, size)
	out = append(out, '[')
	for i, v := range values {
		if i > 0 {
			out = append(out, ',')
		}
		out = append(out, v...)
	}
	return append(out, ']')
}

// jsonObjectAt returns the object that occupies the whole of span. It fails
// when the value is not exactly one object (a scalar, or an object followed by
// something else).
func jsonObjectAt(body []byte, span jsonSpan) (jsonObject, bool) {
	obj, ok := scanJSONObjectAt(body, span.Start, nil)
	if !ok || obj.End+1 != span.End {
		return jsonObject{}, false
	}
	return obj, true
}

// jsonObjectAtScratch is jsonObjectAt with a caller-owned spans scratch for
// loops over many objects; the returned slice is the scratch to pass to the
// next call. The object must not be retained past that next call.
func jsonObjectAtScratch(body []byte, span jsonSpan, scratch []jsonSpan) (jsonObject, []jsonSpan, bool) {
	obj, ok := scanJSONObjectAt(body, span.Start, scratch)
	if !ok || obj.End+1 != span.End {
		return jsonObject{}, obj.Spans, false
	}
	return obj, obj.Spans, true
}

// jsonToolName returns the name a Chat Completions tool object declares under
// function.name, or the flat name a Responses-style tool carries, or "".
func jsonToolName(body []byte, span jsonSpan) string {
	obj, ok := jsonObjectAt(body, span)
	if !ok {
		return ""
	}
	if fnSpan, found := findJSONMember(obj, "function"); found {
		if fn, ok := jsonObjectAt(body, fnSpan); ok {
			if nameSpan, found := findJSONMember(fn, "name"); found {
				if name, ok := jsonStringValue(body, nameSpan, found); ok {
					return name
				}
			}
		}
	}
	if nameSpan, found := findJSONMember(obj, "name"); found {
		if name, ok := jsonStringValue(body, nameSpan, found); ok {
			return name
		}
	}
	return ""
}

// jsonKeyHit is a member whose key matched a target set, with the byte range
// of the member (its key through its value).
type jsonKeyHit struct {
	Key   string
	Start int
	End   int
}

// stripJSONFieldsFast returns body with every object member named in fields
// removed, wherever it appears in the document.
//
// The recursive decode-and-re-encode it replaces copied the whole conversation
// once per nesting level on every Gemini attempt: a 1 MiB body cost 6 ms even
// when only one field had to go. This walks the bytes once, records the spans
// of the members to drop and splices them out, so an unchanged body is
// returned as it arrived and a changed one is edited in a single pass.
func stripJSONFieldsFast(body []byte, fields map[string]bool) ([]byte, bool) {
	hits, ok := findJSONKeys(body, fields)
	if !ok || len(hits) == 0 {
		return body, false
	}
	edits := make([]jsonEdit, 0, len(hits))
	for _, h := range hits {
		edits = append(edits, jsonEdit{Start: h.Start, End: h.End})
	}
	// A member is removed together with exactly one of its separating commas:
	// the one that follows it when there is another member after it, the one
	// that precedes it otherwise. Nested members of a deleted member are never
	// recorded, because the walk skips the deleted value wholesale.
	for i := range edits {
		e := &edits[i]
		if j := skipJSONSpace(body, e.End); j < len(body) && body[j] == ',' {
			e.End = j + 1
			continue
		}
		j := e.Start
		for j > 0 {
			switch body[j-1] {
			case ' ', '\t', '\n', '\r':
				j--
				continue
			}
			break
		}
		if j > 0 && body[j-1] == ',' {
			e.Start = j - 1
		}
	}
	return applyJSONEdits(body, edits), true
}

// stripJSONFieldFast is stripJSONFieldsFast for a single field name. It
// skips the map lookup and the per-key string materialization of the
// general walk, and records hits directly as edits (already in document
// order, so apply's sort is a no-op pass over one element). It exists for
// stripToolCallDeltas, which runs per content-bearing event of every
// tool-using stream. Semantics match findJSONKeys+stripJSONFieldsFast for
// the singleton set {fields}: same comma ownership, same fail-open on an
// unparseable document.
func stripJSONFieldFast(body []byte, field string) ([]byte, bool) {
	var edits []jsonEdit
	end, ok := walkJSONForField(body, 0, field, &edits)
	if !ok || skipJSONSpace(body, end) != len(body) || len(edits) == 0 {
		return body, false
	}
	for i := range edits {
		e := &edits[i]
		if j := skipJSONSpace(body, e.End); j < len(body) && body[j] == ',' {
			e.End = j + 1
			continue
		}
		j := e.Start
		for j > 0 {
			switch body[j-1] {
			case ' ', '\t', '\n', '\r':
				j--
				continue
			}
			break
		}
		if j > 0 && body[j-1] == ',' {
			e.Start = j - 1
		}
	}
	return applyJSONEdits(body, edits), true
}

func walkJSONForField(body []byte, i int, field string, edits *[]jsonEdit) (int, bool) {
	i = skipJSONSpace(body, i)
	if i >= len(body) {
		return 0, false
	}
	switch body[i] {
	case '{':
		i++
		for {
			i = skipJSONSpace(body, i)
			if i >= len(body) {
				return 0, false
			}
			if body[i] == '}' {
				return i + 1, true
			}
			if body[i] != '"' {
				return 0, false
			}
			keyStart := i
			keyEnd, ok := scanJSONString(body, i)
			if !ok {
				return 0, false
			}
			isField, ok := jsonKeyIs(body, keyStart, keyEnd, field)
			if !ok {
				return 0, false
			}
			i = skipJSONSpace(body, keyEnd)
			if i >= len(body) || body[i] != ':' {
				return 0, false
			}
			i = skipJSONSpace(body, i+1)
			var valEnd int
			if isField {
				end, ok := scanJSONValue(body, i)
				if !ok {
					return 0, false
				}
				valEnd = end
				*edits = append(*edits, jsonEdit{Start: keyStart, End: valEnd})
			} else {
				end, ok := walkJSONForField(body, i, field, edits)
				if !ok {
					return 0, false
				}
				valEnd = end
			}
			i = skipJSONSpace(body, valEnd)
			if i >= len(body) {
				return 0, false
			}
			switch body[i] {
			case ',':
				i++
			case '}':
				return i + 1, true
			default:
				return 0, false
			}
		}
	case '[':
		i++
		for {
			i = skipJSONSpace(body, i)
			if i >= len(body) {
				return 0, false
			}
			if body[i] == ']' {
				return i + 1, true
			}
			end, ok := walkJSONForField(body, i, field, edits)
			if !ok {
				return 0, false
			}
			i = skipJSONSpace(body, end)
			if i >= len(body) {
				return 0, false
			}
			switch body[i] {
			case ',':
				i++
			case ']':
				return i + 1, true
			default:
				return 0, false
			}
		}
	default:
		return scanJSONValue(body, i)
	}
}

// bodyHasAnyKey reports whether the document names any of the keys in fields.
// It is one pass over the bytes: the alternative, a substring search per key,
// cost more than the parse it was meant to avoid on a multi-megabyte body.
//
// The walk stops at the first hit: the question is whether the key is there,
// and the request path asks it once per attempt on a body that can be half a
// megabyte.
//
// A body the walker cannot parse (which the request path has already
// rejected) falls back to a substring search, so the answer is never a false
// negative.
func bodyHasAnyKey(body []byte, fields map[string]bool) bool {
	if len(fields) == 0 {
		return false
	}
	if found, ok, _ := walkJSONForAnyKey(body, 0, fields); ok {
		return found
	}
	for f := range fields {
		if bytes.Contains(body, []byte(`"`+f+`"`)) {
			return true
		}
	}
	return false
}

// walkJSONForAnyKey walks the JSON value at body[i] and reports whether any
// member names one of the keys in fields. It stops at the first hit.
//
// It reports ok=false when the body is not one complete JSON value.
func walkJSONForAnyKey(body []byte, i int, fields map[string]bool) (found bool, ok bool, end int) {
	i = skipJSONSpace(body, i)
	if i >= len(body) {
		return false, false, 0
	}
	switch body[i] {
	case '{':
		i++
		for {
			i = skipJSONSpace(body, i)
			if i >= len(body) {
				return false, false, 0
			}
			if body[i] == '}' {
				return false, true, i + 1
			}
			if body[i] != '"' {
				return false, false, 0
			}
			keyEnd, good := scanJSONString(body, i)
			if !good {
				return false, false, 0
			}
			isField, good := anyFieldMatches(body, i, keyEnd, fields)
			if !good {
				return false, false, 0
			}
			i = skipJSONSpace(body, keyEnd)
			if i >= len(body) || body[i] != ':' {
				return false, false, 0
			}
			i = skipJSONSpace(body, i+1)
			if isField {
				return true, true, 0
			}
			hit, good, valEnd := walkJSONForAnyKey(body, i, fields)
			if !good {
				return false, false, 0
			}
			if hit {
				return true, true, 0
			}
			i = skipJSONSpace(body, valEnd)
			if i >= len(body) {
				return false, false, 0
			}
			switch body[i] {
			case ',':
				i++
			case '}':
				return false, true, i + 1
			default:
				return false, false, 0
			}
		}
	case '[':
		i++
		for {
			i = skipJSONSpace(body, i)
			if i >= len(body) {
				return false, false, 0
			}
			if body[i] == ']' {
				return false, true, i + 1
			}
			hit, good, valEnd := walkJSONForAnyKey(body, i, fields)
			if !good {
				return false, false, 0
			}
			if hit {
				return true, true, 0
			}
			i = skipJSONSpace(body, valEnd)
			if i >= len(body) {
				return false, false, 0
			}
			switch body[i] {
			case ',':
				i++
			case ']':
				return false, true, i + 1
			default:
				return false, false, 0
			}
		}
	default:
		valEnd, good := scanJSONValue(body, i)
		return false, good, valEnd
	}
}

// findJSONKeys walks the document once and returns the members whose key is
// in fields, in document order. It reports false when the body is not one
// complete JSON value.
func findJSONKeys(body []byte, fields map[string]bool) ([]jsonKeyHit, bool) {
	var hits []jsonKeyHit
	end, ok := walkJSONForKeys(body, 0, fields, &hits)
	if !ok || skipJSONSpace(body, end) != len(body) {
		return nil, false
	}
	return hits, true
}

// walkJSONForKeys walks the JSON value starting at body[i], recording the
// members whose key is in fields, and returns the offset just past it. It
// fails on anything that is not one complete JSON value.
func walkJSONForKeys(body []byte, i int, fields map[string]bool, hits *[]jsonKeyHit) (int, bool) {
	i = skipJSONSpace(body, i)
	if i >= len(body) {
		return 0, false
	}
	switch body[i] {
	case '{':
		i++
		for {
			i = skipJSONSpace(body, i)
			if i >= len(body) {
				return 0, false
			}
			if body[i] == '}' {
				return i + 1, true
			}
			if body[i] != '"' {
				return 0, false
			}
			keyStart := i
			keyEnd, ok := scanJSONString(body, i)
			if !ok {
				return 0, false
			}
			isField, ok := anyFieldMatches(body, keyStart, keyEnd, fields)
			if !ok {
				return 0, false
			}
			key, kok := jsonKeyName(body[keyStart+1 : keyEnd-1])
			if !kok {
				return 0, false
			}
			i = skipJSONSpace(body, keyEnd)
			if i >= len(body) || body[i] != ':' {
				return 0, false
			}
			i = skipJSONSpace(body, i+1)
			var valEnd int
			if isField {
				// The member is recorded and its value skipped, so a deleted
				// subtree records no nested members of its own.
				end, ok := scanJSONValue(body, i)
				if !ok {
					return 0, false
				}
				valEnd = end
				*hits = append(*hits, jsonKeyHit{Key: key, Start: keyStart, End: valEnd})
			} else {
				end, ok := walkJSONForKeys(body, i, fields, hits)
				if !ok {
					return 0, false
				}
				valEnd = end
			}
			i = skipJSONSpace(body, valEnd)
			if i >= len(body) {
				return 0, false
			}
			switch body[i] {
			case ',':
				i++
			case '}':
				return i + 1, true
			default:
				return 0, false
			}
		}
	case '[':
		i++
		for {
			i = skipJSONSpace(body, i)
			if i >= len(body) {
				return 0, false
			}
			if body[i] == ']' {
				return i + 1, true
			}
			end, ok := walkJSONForKeys(body, i, fields, hits)
			if !ok {
				return 0, false
			}
			i = skipJSONSpace(body, end)
			if i >= len(body) {
				return 0, false
			}
			switch body[i] {
			case ',':
				i++
			case ']':
				return i + 1, true
			default:
				return 0, false
			}
		}
	default:
		return scanJSONValue(body, i)
	}
}
