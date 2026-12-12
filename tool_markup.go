package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

const QUOTE = "\""

// Leaked tool-call markup scrubbing.
//
// Some upstream models emit their tool calls as Hermes-style XML in the
// plain content field instead of as structured tool_calls deltas: an
// opening tag naming the function, a parameter tag carrying the name
// either bare or as a quoted attribute, and their closers.
//
// When that happens the tags reach the client as ordinary text, which
// renders as garbage in the chat and is never executed. The scrubber
// below rescues it: a complete, parseable block is re-emitted as a
// regular tool call (the same rescue the dots patch performs).
//
// The scrubber never removes text it did not turn into a call. A complete
// block that names no function, and a stray closer with nothing to close,
// both reach the client exactly as the upstream sent them: dropping them
// left clients parsing a half-written tool call, which is worse than the
// leak the scrubber was meant to fix. (A block the stream never closes is
// markup, not prose, and is dropped with its text -- see scrubMarkupTail.)
//
// The vocabulary is deliberately narrow, so ordinary prose, code samples
// and markdown are left untouched.

const (
	markerFunctionClose  = "</function>"
	markerParameterClose = "</parameter>"
	markerToolCallOpen   = "<tool_call>"
	markerToolCallClose  = "</tool_call>"
)

var markupOpeners = []string{
	"<tool_call>",
	"<function=",
	"<function>",
	"<invoke>",
	"<invoke >",
	"<invoke ",
	"<function >",
	"<parameter=",
	"<parameter >",
}

var markupTags = []string{
	"</parameter>",
	"</tool_call>",
	"<tool_call>",
	"<function=",
	"<function>",
	"</function>",
	"<invoke>",
	"<invoke ",
	"</invoke>",
	"<parameter",
}

var markupClosers = []string{
	"</function>",
	"</parameter>",
	"</invoke>",
	"</tool_call>",
}

// markupMarkerBytes is the byte form of both vocabularies, built once:
// the per-event gate used to allocate []byte(marker) per check.
var markupMarkerBytes [][]byte

func init() {
	for _, m := range markupOpeners {
		markupMarkerBytes = append(markupMarkerBytes, []byte(m))
	}
	for _, m := range markupClosers {
		markupMarkerBytes = append(markupMarkerBytes, []byte(m))
	}
}

func classifyMarkupTag(s string) (isMarkup bool, closer bool) {
	for _, t := range markupTags {
		if strings.HasPrefix(s, t) {
			return true, strings.HasPrefix(t, "</")
		}
	}
	return false, false
}

// payloadMarkupPossible reports whether markup scrubbing could change
// payload: it carries a complete vocabulary marker, or a fragment held
// from an earlier chunk could complete one here. A bare '<' (HTML, generics,
// comparisons) is not markup and must not force a decode: the completion
// and per-chunk scrubbers decode the whole body just to read two fields.
//
// One '<' sweep serves every marker: the old per-marker bytes.Contains
// re-scanned the whole payload once per vocabulary entry (13 passes per
// event) and rebuilt []byte(marker) on every fragment check.
func payloadMarkupPossible(payload []byte, held bool) bool {
	if held {
		return true
	}
	for from := 0; ; {
		i := bytes.IndexByte(payload[from:], '<')
		if i < 0 {
			return false
		}
		i += from
		if markupAt(payload, i) {
			return true
		}
		from = i + 1
	}
}

// markupAt reports whether the '<' at payload[i] begins a complete marker,
// or a fragment that could still grow into one (the payload is JSON, so the
// fragment ends at the string's closing quote or an escape).
func markupAt(payload []byte, i int) bool {
	rest := payload[i:]
	for _, m := range markupMarkerBytes {
		if bytes.HasPrefix(rest, m) {
			return true
		}
	}
	// Fragment check: truncate at the JSON string end before comparing.
	// Every '<' is checked, not just the last: one field's prose '<' must
	// not mask another field's held-back fragment. Decode now so the
	// scrubber can hold it instead of leaking it.
	frag := rest
	for j := 1; j < len(frag); j++ {
		if frag[j] == '"' || frag[j] == '\\' {
			frag = frag[:j]
			break
		}
	}
	for _, m := range markupMarkerBytes {
		if len(frag) < len(m) && bytes.HasPrefix(m, frag) {
			return true
		}
	}
	return false
}

// markupFieldState holds the scrubbing state for one streamed field.
// Text is held back only while a trailing '<' could still grow into a
// marker token; everything else is emitted or dropped as it arrives.
type markupFieldState struct {
	inBlock  bool // inside an open tool_call/function block
	block    strings.Builder
	blockTag string // tag that opened the block
	fin      string
}

// markupStreamState scrubs the content and reasoning_content fields of
// one stream. Each field keeps its own state: a fragment held back in
// one must never be resolved by text arriving in the other.
type markupStreamState struct {
	content   markupFieldState
	reasoning markupFieldState
	pending   []hermesToolCall
	callNo    int
}

func newMarkupStreamState() *markupStreamState { return &markupStreamState{} }

// holdsFragment reports whether a field is holding back a fragment that
// only the next chunk's text can resolve.
func (s *markupStreamState) holdsFragment() bool {
	return s.content.fin != "" || s.reasoning.fin != ""
}

// scrubMarkupStream removes leaked markup from the content field's text
// delta, returning the text safe to show the client. Complete parseable
// blocks are turned into tool calls (stashed) and never emitted.
func (s *markupStreamState) scrubMarkupStream(text string) string {
	return s.scrubField(&s.content, text)
}

// scrubReasoningStream does the same for the reasoning_content field.
func (s *markupStreamState) scrubReasoningStream(text string) string {
	return s.scrubField(&s.reasoning, text)
}

func (s *markupStreamState) scrubField(f *markupFieldState, text string) string {
	f.fin += text
	var out strings.Builder
	for {
		idx := strings.IndexByte(f.fin, 60)
		if idx < 0 {
			// No markup in sight: everything left is safe to emit.
			s.discharge(f, &out, f.fin)
			f.fin = ""
			break
		}
		isTag, closer := classifyMarkupTag(f.fin[idx:])
		if !isTag {
			if markupCouldStillStart(f.fin[idx:]) {
				// A prefix of a vocabulary tag: it might still grow into
				// one, so hold it until the next delta resolves it. Only the
				// fragment stays held: the prefix ahead of it was just
				// emitted, and holding that too re-emits it on the next
				// delta.
				s.discharge(f, &out, f.fin[:idx])
				f.fin = f.fin[idx:]
				break
			}
			s.discharge(f, &out, f.fin[:idx+1])
			f.fin = f.fin[idx+1:]
			continue
		}
		// A vocabulary tag. Find its end, so the whole tag leaves the
		// stream either way.
		end := strings.IndexByte(f.fin[idx:], 62)
		if end < 0 {
			// Tag still streaming in: hold the fragment, with the text
			// ahead of it consumed so it is not emitted twice.
			s.discharge(f, &out, f.fin[:idx])
			f.fin = f.fin[idx:]
			break
		}
		tag := f.fin[idx : idx+end+1]
		s.discharge(f, &out, f.fin[:idx])
		f.fin = f.fin[idx+end+1:]
		// A vocabulary tag never reaches the client: it is consumed here,
		// and whatever it wrapped is either dropped or parsed into a call.
		if f.inBlock {
			f.block.WriteString(tag)
			// The block ends at the closer that matches its opener, not at
			// the first closer to arrive: the vocabulary nests, so an inner
			// parameter or function closer is block text. Closing on any
			// closer truncated the parse at the first one and left the
			// opener's own closer to come back out as stray text -- exactly
			// the leaked tag this scrubber exists to remove.
			if closer && closesMarkupTag(f.blockTag, tag) {
				// A parseable block becomes a tool call and its text never
				// reaches the client; anything else is text the client is
				// entitled to, so it goes back verbatim.
				f.inBlock = false
				out.WriteString(s.closeBlock(&f.block))
				f.block.Reset()
				f.blockTag = ""
			}
			continue
		}
		if !closer {
			// An opener starts a suspected block. Its text is held until the
			// block closes, because only a complete, parseable block may be
			// replaced by a tool call; until then the client is owed that
			// text.
			f.inBlock = true
			f.block.Reset()
			f.block.WriteString(tag)
			f.blockTag = tag
			continue
		}
		// A stray closer closes nothing, so it is not markup this scrubber
		// may remove: the client gets it as the upstream sent it. Dropping
		// it left the opener it was written to close dangling, and a
		// client-side parser reading that pair saw a broken tool call.
		out.WriteString(tag)
	}
	return out.String()
}

// discharge routes text that is not markup: while a block is open it
// belongs to the block (the parameter values), otherwise it is emitted.
func (s *markupStreamState) discharge(f *markupFieldState, out *strings.Builder, text string) {
	if text == "" {
		return
	}
	if f.inBlock {
		f.block.WriteString(text)
		return
	}
	out.WriteString(text)
}

// markupCouldStillStart reports whether a trailing fragment could still
// grow into one of the openers, so it must be held back.
func markupCouldStillStart(s string) bool {
	for _, o := range markupOpeners {
		if len(s) < len(o) && strings.HasPrefix(o, s) {
			return true
		}
	}
	return false
}

// markupTagName is the element name of a tag, with the brackets, any
// leading slash and the attribute list removed.
func markupTagName(tag string) string {
	s := strings.TrimSpace(tag)
	s = strings.TrimPrefix(s, "<")
	s = strings.TrimPrefix(s, "/")
	// The tag ends at '>' even when it carries an attribute list, so cut
	// there first; only then does the attribute matter.
	if i := strings.IndexByte(s, 62); i >= 0 {
		s = s[:i]
	}
	if i := strings.IndexAny(s, " \t="); i >= 0 {
		s = s[:i]
	}
	return strings.TrimSpace(s)
}

// closesMarkupTag reports whether tag is the closer that ends a block opened
// by opener.
func closesMarkupTag(opener, tag string) bool {
	if opener == "" || tag == "" {
		return false
	}
	opener = strings.TrimSpace(opener)
	tag = strings.TrimSpace(tag)
	if !strings.HasPrefix(opener, "<") || !strings.HasPrefix(tag, "<") {
		return false
	}
	if !strings.HasPrefix(tag, "</") {
		return false
	}
	return markupTagName(opener) == markupTagName(tag)
}

// closeBlock assembles the tool call a completed block describes.
//
// A block that does not name a function is not a tool call, and its text
// belongs to the client: closeBlock returns it so the caller can put it back
// exactly where it came from. Nothing the upstream sent is ever removed
// unless it became a call.
func (s *markupStreamState) closeBlock(block *strings.Builder) string {
	inner := block.String()
	name, args := parseHermesCall(inner)
	if name == "" {
		return inner
	}
	s.callNo++
	s.pending = append(s.pending, hermesToolCall{
		ID:        fmt.Sprintf("call_hermes_%d", s.callNo),
		Name:      name,
		Arguments: args,
	})
	return ""
}

// takeCalls returns the tool calls found since the last call.
func (s *markupStreamState) takeCalls() []hermesToolCall {
	if len(s.pending) == 0 {
		return nil
	}
	out := s.pending
	s.pending = nil
	return out
}

// hermesToolCall is one tool call rescued from leaked markup.
type hermesToolCall struct {
	ID        string
	Name      string
	Arguments string
}

// parseHermesCall extracts the function name and its parameters from a
// completed markup block. Parameters may be quoted or bare; their
// values are the text between the tags.
//
// A block that names a function but carries no parameter tag is a
// complete call with an empty argument object, not a broken one: the
// dots patch makes the same distinction, and a parameterless function
// (a listing, a clock, a no-argument search) is ordinary.
func parseHermesCall(block string) (name string, args string) {
	name = hermesFunctionName(block)
	if name == "" {
		return "", ""
	}
	return name, hermesParamsJSON(parseHermesParams(block))
}

// hermesFunctionName finds the function name in the block: the short
// <function=name> or <function name> spelling, or the invoke form
// <invoke name="name"> under a wrapper tag.
func hermesFunctionName(block string) string {
	for _, o := range []string{"<function=", "<function ", "<invoke "} {
		i := strings.Index(block, o)
		if i < 0 {
			continue
		}
		if o == "<invoke " {
			if name, _, ok := hermesAttr(block[i+len("<invoke"):]); ok {
				return name
			}
			continue
		}
		rest := block[i+len(o):]
		j := strings.IndexByte(rest, 62)
		if j < 0 {
			continue
		}
		if name := strings.Trim(strings.TrimSpace(rest[:j]), QUOTE); name != "" {
			return name
		}
	}
	return ""
}

// hermesParamsJSON encodes the parameter map as a JSON object string.
// A call with no parameters gets an empty object, never an empty string:
// an empty arguments field is not a valid tool call, and the client
// parser rejects it.
func hermesParamsJSON(params map[string]string) string {
	if len(params) == 0 {
		return "{}"
	}
	b, err := json.Marshal(params)
	if err != nil {
		return "{}"
	}
	return string(b)
}

// parseHermesParams extracts name/value pairs from the parameter tags
// in a block, accepting both the quoted and the bare attribute form.
func parseHermesParams(block string) map[string]string {
	params := make(map[string]string)
	rest := block
	for {
		i := strings.Index(rest, "parameter")
		if i < 0 {
			break
		}
		rest = rest[i+len("parameter"):]
		key, after, ok := hermesAttr(rest)
		if !ok {
			continue
		}
		close := strings.Index(after, "</parameter")
		if close < 0 {
			params[key] = strings.TrimSpace(after)
			break
		}
		params[key] = strings.TrimSpace(after[:close])
		rest = after[close:]
	}
	return params
}

// hermesAttr reads the key from an attribute list that begins right
// after a tag name, accepting name=KEY and the short <parameter=KEY>
// spelling the openers already admit.
// It returns the key, the text after the tag, and whether a key was
// found at all.
func hermesAttr(s string) (key string, rest string, ok bool) {
	i := 0
	for i < len(s) && (s[i] == ' ' || s[i] == '\t') {
		i++
	}
	if i < len(s) && s[i] == '=' {
		// The short spelling: the key follows the equals sign directly.
		// Only the long name= form fell through to the reader below, so a
		// vocabulary opener in this shape parsed with no parameters and
		// the whole block was dropped as unparseable.
		j := strings.IndexByte(s[i:], 62)
		if j < 0 {
			return "", s, false
		}
		key = strings.Trim(strings.TrimSpace(s[i+1:i+j]), QUOTE)
		return key, s[i+j+1:], key != ""
	}
	if i >= len(s) || s[i] != 'n' {
		// No attribute: skip to the tag end.
		j := strings.IndexByte(s, 62)
		if j < 0 {
			return "", s, false
		}
		return "", s[j+1:], false
	}
	s = s[i:]
	if !strings.HasPrefix(s, "name") {
		j := strings.IndexByte(s, 62)
		if j < 0 {
			return "", s, false
		}
		return "", s[j+1:], false
	}
	s = s[len("name"):]
	for len(s) > 0 && (s[0] == ' ' || s[0] == '\t') {
		s = s[1:]
	}
	if len(s) == 0 || s[0] != '=' {
		j := strings.IndexByte(s, 62)
		if j < 0 {
			return "", s, false
		}
		return "", s[j+1:], false
	}
	s = s[1:]
	j := strings.IndexByte(s, 62)
	if j < 0 {
		return "", s, false
	}
	key = strings.Trim(strings.TrimSpace(s[:j]), QUOTE)
	return key, s[j+1:], key != ""
}

// scrubMarkupChunk rewrites one chat-completions SSE payload, dropping
// leaked markup from the content and reasoning_content fields and
// returning any tool calls it rescued. The payload is returned unchanged
// when nothing was dropped.
func scrubMarkupChunk(st *markupStreamState, payload []byte) ([]byte, []hermesToolCall) {
	if st == nil || !bytes.Contains(payload, []byte("content")) {
		return payload, nil
	}
	if !payloadMarkupPossible(payload, st.holdsFragment()) {
		// No complete marker in this chunk and nothing held back from an
		// earlier chunk: the common case stays untouched. A held fragment
		// overrides the gate: its '<' is in the state, not in this chunk,
		// so a lone "/parameter>" closer still has to be decoded.
		return payload, nil
	}
	if out, calls, ok := scrubMarkupChunkSpan(st, payload); ok {
		return out, calls
	}
	return scrubMarkupChunkDecode(st, payload)
}

// scrubMarkupChunkSpan is scrubMarkupChunk against byte spans: the text
// fields are located and replaced in place, leaving every other member
// byte-identical. ok=false declines to the map decode below.
func scrubMarkupChunkSpan(st *markupStreamState, payload []byte) ([]byte, []hermesToolCall, bool) {
	delta, fields, ok := deltaFields(payload)
	if !ok {
		return nil, nil, false
	}
	// A completion (non-streaming) chunk nests its message under the
	// delta; the fields then live there. A message member the walk
	// cannot take over declines to the decode.
	if msgSpan, has := findJSONMember(delta, "message"); has {
		if countJSONMember(delta, "message") != 1 || msgSpan.Start >= len(payload) || payload[msgSpan.Start] != '{' {
			return nil, nil, false
		}
		msgObj, mok := scanJSONObjectAt(payload, msgSpan.Start, nil)
		if !mok || hasEscapedKey(payload, msgObj) {
			return nil, nil, false
		}
		delta = msgObj
		fields = make(map[string]jsonSpan, 2)
		for _, name := range []string{"content", "reasoning_content"} {
			if span, found := findJSONMember(msgObj, name); found {
				if _, sok := spanStringValue(payload, span); !sok {
					return nil, nil, false
				}
				fields[name] = span
			}
		}
	}
	scrub := func(name string, fn func(string) string) (string, bool) {
		span, found := fields[name]
		if !found {
			return "", false
		}
		text, _ := spanStringValue(payload, span)
		if text == "" {
			return "", false
		}
		if cleaned := fn(text); cleaned != text {
			return cleaned, true
		}
		return "", false
	}
	cleanedContent, contentChanged := scrub("content", st.scrubMarkupStream)
	cleanedReasoning, reasoningChanged := scrub("reasoning_content", st.scrubReasoningStream)
	// A held-back fragment is a change too: the text the client sees this
	// chunk is not the text the upstream sent, even though no tag was
	// consumed yet. gating on tag consumption alone returned the raw
	// payload, prefix included.
	if !contentChanged && !reasoningChanged && len(st.pending) == 0 {
		return payload, nil, true
	}
	var edits []jsonEdit
	if contentChanged {
		span := fields["content"]
		edits = append(edits, jsonEdit{Start: span.Start, End: span.End, Replacement: encodeJSONString(cleanedContent)})
	}
	if reasoningChanged {
		span := fields["reasoning_content"]
		edits = append(edits, jsonEdit{Start: span.Start, End: span.End, Replacement: encodeJSONString(cleanedReasoning)})
	}
	return applyJSONEdits(payload, edits), st.takeCalls(), true
}

// scrubMarkupChunkDecode is the map decode this replaced, kept for every
// payload shape the span walk declines.
func scrubMarkupChunkDecode(st *markupStreamState, payload []byte) ([]byte, []hermesToolCall) {
	var doc map[string]any
	if err := json.Unmarshal(payload, &doc); err != nil {
		return payload, nil
	}
	choices, _ := doc["choices"].([]any)
	if len(choices) == 0 {
		return payload, nil
	}
	choice, _ := choices[0].(map[string]any)
	if choice == nil {
		return payload, nil
	}
	delta, _ := choice["delta"].(map[string]any)
	if delta == nil {
		return payload, nil
	}
	var fields map[string]any
	if msg, ok := delta["message"].(map[string]any); ok {
		// A completion (non-streaming) chunk, not a delta.
		fields = msg
	} else {
		fields = delta
	}
	changed := false
	for _, f := range []struct {
		name  string
		scrub func(string) string
	}{
		{"content", st.scrubMarkupStream},
		{"reasoning_content", st.scrubReasoningStream},
	} {
		text, ok := fields[f.name].(string)
		if !ok || text == "" {
			continue
		}
		if cleaned := f.scrub(text); cleaned != text {
			fields[f.name] = cleaned
			changed = true
		}
	}
	// A held-back fragment is a change too: the text the client sees this
	// chunk is not the text the upstream sent, even though no tag was
	// consumed yet. gating on tag consumption alone returned the raw
	// payload, prefix included.
	if !changed && len(st.pending) == 0 {
		return payload, nil
	}
	out, err := json.Marshal(doc)
	if err != nil {
		return payload, nil
	}
	return out, st.takeCalls()
}

// markupTail is what the scrubber held back at the end of a stream: the
// visible text of each field and any call rescued while flushing.
type markupTail struct {
	content   string
	reasoning string
	calls     []hermesToolCall
}

// scrubMarkupTail releases the text held back at the end of a stream so no
// visible text is lost, and reports any call rescued while flushing.
//
// A fragment held inside an unterminated block is dropped with the block:
// it is markup, not prose. A fragment held outside one is ordinary text
// the upstream sent (a trailing "<", say), and the client is entitled to
// it: dropping it truncates the answer.
func (s *markupStreamState) scrubMarkupTail() markupTail {
	var tail markupTail
	if !s.content.inBlock {
		tail.content = s.content.fin
	}
	if !s.reasoning.inBlock {
		tail.reasoning = s.reasoning.fin
	}
	s.content.fin = ""
	s.reasoning.fin = ""
	tail.calls = s.takeCalls()
	return tail
}

// ScrubMarkupBody removes leaked markup from a completed
// chat-completions response body, returning the cleaned body and any tool
// calls it rescued. The calls are re-emitted on their choice's message, the
// same rescue the dots patch performs: a call the client cannot see is no
// rescue at all.
func ScrubMarkupBody(body []byte) ([]byte, []hermesToolCall) {
	if !payloadMarkupPossible(body, false) {
		// The same gate as the stream scrubber, for the same reason.
		return body, nil
	}
	var doc map[string]any
	if err := json.Unmarshal(body, &doc); err != nil {
		return body, nil
	}
	choices, _ := doc["choices"].([]any)
	var rescued []hermesToolCall
	changed := false
	for _, ch := range choices {
		choice, _ := ch.(map[string]any)
		if choice == nil {
			continue
		}
		msg, _ := choice["message"].(map[string]any)
		if msg == nil {
			continue
		}
		// One state per choice: each message has its own content field, and a
		// held-back fragment or an open block belongs to the choice it
		// arrived on, never to its siblings.
		st := newMarkupStreamState()
		var calls []hermesToolCall
		for _, f := range []struct {
			name  string
			scrub func(string) string
		}{
			{"content", st.scrubMarkupStream},
			{"reasoning_content", st.scrubReasoningStream},
		} {
			text, _ := msg[f.name].(string)
			if text == "" {
				continue
			}
			if cleaned := f.scrub(text); cleaned != text {
				msg[f.name] = cleaned
				changed = true
			}
			calls = append(calls, st.takeCalls()...)
		}
		if len(calls) == 0 {
			continue
		}
		changed = true
		existing, _ := msg["tool_calls"].([]any)
		for i := range calls {
			c := calls[i]
			// Number across the body, not the choice: each choice's state
			// restarts its own counter and would collide on call_hermes_1.
			c.ID = fmt.Sprintf("call_hermes_%d", len(rescued)+1)
			rescued = append(rescued, c)
			existing = append(existing, map[string]any{
				"id":   c.ID,
				"type": "function",
				"function": map[string]any{
					"name":      c.Name,
					"arguments": c.Arguments,
				},
			})
		}
		msg["tool_calls"] = existing
	}
	if !changed {
		return body, nil
	}
	out, err := json.Marshal(doc)
	if err != nil {
		return body, nil
	}
	return out, rescued
}
