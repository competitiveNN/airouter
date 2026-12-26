package main

import (
	"encoding/json"
	"strings"
	"unicode/utf8"
)

// Span-translation fast path for the Responses inbound shape (R69).
//
// The oracle (responsesInboundTranslate in responses_translate.go) decodes
// the request, decodes the input items again, builds []ChatCompletionMessage
// and re-encodes the body: three decodes and a full re-encode of a request
// that is already valid JSON. This file translates by scanning the client's
// own spans instead: each input item becomes a chat message whose content
// segments are the item's text strings verbatim, so the only string decoding
// is the short control fields (type, role, call_id, name) and the text
// concatenation the oracle also performs (multiple text parts join without a
// separator, so a multi-part message is rebuilt as one string). The chat
// body is then re-encoded from the translated messages by buildChatBody, so
// the wire bytes are the oracle's; what the fast path removes is only the
// two decodes (the request and its input items) that produced the same
// messages by the slow way around.
//
// The path is deliberately strict. It runs only when every shape is fully
// understood, and it declines anything the oracle would treat differently:
//
//   - the top-level object must scan cleanly with exactly one input member,
//     and no declared member (model, instructions, stream, the sampling
//     pointers, reasoning_effort, and the ignored previous_response_id,
//     store, metadata, reasoning, text) may be duplicated;
//   - a member may not be spelled with a different case than the struct
//     field: encoding/json folds field names, so "MODEL" and "model" are
//     the same field and the last one wins -- the span walk sees two
//     distinct members and cannot know which one the oracle kept;
//   - each member must have exactly the type the struct field expects
//     (model/instructions/previous_response_id strings; the pointers
//     numbers or null; stream a bool or null; store a bool or null;
//     reasoning_effort a string or null) -- anything else declines, and the
//     oracle answers the same 400 the decode used to;
//   - item and content-part objects must carry only known members, none
//     duplicated, none case-folded, none carrying escaped keys, and every
//     member the structs read must already have its expected type. The
//     oracle decodes ALL of an item's members for EVERY item type, so a
//     mistyped id or content is a decode error there whatever the item is;
//   - a message's content must be null/absent or an array of parts (the
//     oracle's item.Content is a slice, so a bare string content errors
//     there and declines here); each part is an object whose only members
//     are type/text/image_url (plus url/detail inside an image_url object);
//     the part TYPE value is free, because the oracle stores it as-is and
//     only uses a known set of values to pick images;
//   - a function_call's arguments must be a string (the oracle's field) or
//     null; function_call_output's output the same; reasoning items are
//     dropped as the oracle drops them, but only when no member the decode
//     reads is mistyped.
//
// Anything declined falls back to the oracle unchanged, which reproduces the
// exact error the current path produces. The fast path therefore never
// changes the client-visible behaviour; it only makes the common shapes
// cheaper.

// respTopKnownNames are the top-level members the responsesRequest struct
// declares. encoding/json matches a declared member case-insensitively
// (it folds the field name), so a case-folded spelling decodes into the
// same field: two spellings of one member then collide and the last one
// wins, which the span walk cannot reproduce without guessing. Any such
// spelling declines the request.
var respTopKnownNames = []string{
	"model", "input", "instructions", "temperature", "top_p",
	"presence_penalty", "frequency_penalty", "max_output_tokens",
	"stream", "previous_response_id", "store", "metadata",
	"reasoning", "text", "reasoning_effort", "thinking",
}

// respItemKnownNames are the members an item object may carry and keep the
// fast path.
var respItemKnownNames = map[string]bool{
	"type": true, "id": true, "role": true, "content": true,
	"call_id": true, "name": true, "arguments": true, "output": true,
}

// respPartKnownNames are the members a content part may carry.
var respPartKnownNames = map[string]bool{
	"type": true, "text": true, "image_url": true,
}

// respTopNameSet is respTopKnownNames as a set, for the exact-name lookup.
var respTopNameSet = func() map[string]bool {
	m := make(map[string]bool, len(respTopKnownNames))
	for _, n := range respTopKnownNames {
		m[n] = true
	}
	return m
}()

// respTopExactName reports whether key is spelled exactly like a declared
// top-level member.
func respTopExactName(key string) bool { return respTopNameSet[key] }

// spanTranslateResponses attempts to build the translated chat body for raw
// without the oracle's decodes. ok=false means "declined: run the oracle".
//
// The returned chat request mirrors toChatCompletionRequest exactly; tokens
// mirrors estimateTokens(chat).
func spanTranslateResponses(raw []byte) (model string, body []byte, chat *ChatCompletionRequest, tokens int, ok bool) {
	root, sOK := scanJSONObject(raw)
	if !sOK || countJSONMember(root, "input") != 1 {
		return "", nil, nil, 0, false
	}
	// A declared member may appear at most once. encoding/json reports a
	// type error on a mistyped earlier duplicate even though the last value
	// would win, so a duplicate is not safe to read here.
	for _, name := range respTopKnownNames {
		if countJSONMember(root, name) > 1 {
			return "", nil, nil, 0, false
		}
	}
	// A case-folded spelling of a declared member (MODEL, Model, ...) folds
	// into the same struct field in the oracle, so it collides with the
	// exact spelling and the last one wins. The span walk sees two distinct
	// members and cannot know which one the oracle kept: decline.
	for _, s := range root.Spans {
		k := string(s.Key)
		if respTopExactName(k) {
			continue
		}
		for _, name := range respTopKnownNames {
			if strings.EqualFold(k, name) {
				return "", nil, nil, 0, false
			}
		}
	}

	chat = &ChatCompletionRequest{}
	// Model (required for IsValidModel by the caller).
	modelSpan, _, modelFound := memberOf(raw, root, "model")
	if !modelFound {
		// Missing model: IsValidModel("") fails in the oracle and in the
		// caller, so declining here changes nothing.
		return "", nil, nil, 0, false
	}
	ms, isStr := jsonStringValue(raw, modelSpan, true)
	if !isStr {
		return "", nil, nil, 0, false
	}
	chat.Model = ms
	model = chat.Model
	// Head scalars, types checked exactly as the struct decode would.
	// Numbers supplied to pointer fields keep their raw literal so the
	// re-encode is byte-identical to the oracle's marshal.
	if span, _, found := memberOf(raw, root, "temperature"); found {
		v, good := floatSpan(raw, span)
		if !good {
			return "", nil, nil, 0, false
		}
		chat.Temperature = v
	}
	if span, _, found := memberOf(raw, root, "top_p"); found {
		v, good := floatSpan(raw, span)
		if !good {
			return "", nil, nil, 0, false
		}
		chat.TopP = v
	}
	if span, _, found := memberOf(raw, root, "presence_penalty"); found {
		v, good := floatSpan(raw, span)
		if !good {
			return "", nil, nil, 0, false
		}
		chat.PresencePenalty = v
	}
	if span, _, found := memberOf(raw, root, "frequency_penalty"); found {
		v, good := floatSpan(raw, span)
		if !good {
			return "", nil, nil, 0, false
		}
		chat.FrequencyPenalty = v
	}
	if span, _, found := memberOf(raw, root, "max_output_tokens"); found {
		v, good := intSpan(raw, span)
		if !good {
			return "", nil, nil, 0, false
		}
		chat.MaxTokens = v
	}
	if span, _, found := memberOf(raw, root, "stream"); found {
		v, good := boolSpan(raw, span)
		if !good {
			return "", nil, nil, 0, false
		}
		chat.Stream = v
	}
	if span, _, found := memberOf(raw, root, "reasoning_effort"); found {
		if isNullSpan(raw, span) {
			// null pointer: unset.
		} else {
			s, isStr := jsonStringValue(raw, span, true)
			if !isStr {
				return "", nil, nil, 0, false
			}
			v := s
			chat.ReasoningEffort = &v
		}
	}
	// The `reasoning` object (Responses-native form) may carry an
	// `effort` field that maps to reasoning_effort. The oracle extracts it;
	// the span path declines when `reasoning` is present so the oracle
	// handles the extraction (and any other members it may carry).
	if span, _, found := memberOf(raw, root, "reasoning"); found && !isNullSpan(raw, span) {
		return "", nil, nil, 0, false
	}
	if span, _, found := memberOf(raw, root, "thinking"); found {
		if isNullSpan(raw, span) {
			// null pointer: unset.
		} else {
			v := jsonLiteralValue(raw, span, true)
			if len(v) == 0 {
				return "", nil, nil, 0, false
			}
			chat.Thinking = nonNullRawMessage(raw[span.Start:span.End])
		}
	}

	// Instructions, emitted as the leading system message.
	var instructions string
	if span, _, found := memberOf(raw, root, "instructions"); found {
		if isNullSpan(raw, span) {
			// null decodes to "" in the oracle.
		} else {
			s, isStr := spanRawString(raw, span)
			if !isStr {
				return "", nil, nil, 0, false
			}
			instructions = s
		}
	}

	// previous_response_id is a string and store a *bool in the struct. The
	// values are ignored upstream, but a mistyped one is a DECODE ERROR in
	// the oracle (the whole request is rejected), so the fast path has to
	// decline it rather than silently accept a body the oracle refuses.
	if _, _, ok := requiredSpanString(raw, root, "previous_response_id"); !ok {
		return "", nil, nil, 0, false
	}
	if span, _, found := memberOf(raw, root, "store"); found && !isNullSpan(raw, span) {
		if _, ok := boolSpan(raw, span); !ok {
			return "", nil, nil, 0, false
		}
	}

	// Input: splice item translations.
	inputSpan, _, _ := memberOf(raw, root, "input")
	msgs, mOK := spanTranslateInput(raw, inputSpan, instructions)
	if !mOK {
		return "", nil, nil, 0, false
	}
	chat.Messages = msgs

	// Re-encode byte-for-byte like the oracle: same struct, same marshal.
	body, err := buildChatBody(chat)
	if err != nil {
		return "", nil, nil, 0, false
	}
	return model, body, chat, estimateTokens(chat), true
}

// spanRawString decodes the JSON string at span with the same semantics as
// jsonStringValue (responses fast path only): a plain string (no escapes,
// valid UTF-8, no control bytes) is returned as its raw interior bytes with
// no allocation beyond the string itself; anything else takes the decoder
// and declines on error. It exists because jsonStringValue's >64B path
// decodes through encoding/json, which allocates several buffers per long
// text part -- the dominant cost of the inbound translation on large
// conversations.
func spanRawString(body []byte, span jsonSpan) (string, bool) {
	if span.Start < 0 || span.End > len(body) || span.End-span.Start < 2 || body[span.Start] != '"' || body[span.End-1] != '"' {
		return "", false
	}
	inner := body[span.Start+1 : span.End-1]
	if !hasEscapeOrControl(inner) && utf8.Valid(inner) {
		return string(inner), true
	}
	return jsonStringValue(body, span, true)
}

// memberOf returns the span of the member named key, its position, and
// whether it was found. findJSONMember resolves duplicates last-wins, which
// matches the decoder, so callers must count first where duplicates matter.
func memberOf(body []byte, obj jsonObject, key string) (jsonSpan, int, bool) {
	span, found := findJSONMember(obj, key)
	if !found {
		return jsonSpan{}, 0, false
	}
	for i, s := range obj.Spans {
		if spanKeyEq(s.Key, key) && s.Start == span.Start {
			return span, i, true
		}
	}
	return span, 0, true
}

func isNullSpan(body []byte, span jsonSpan) bool {
	return span.Start >= 0 && span.End <= len(body) && span.End-span.Start == 4 &&
		string(body[span.Start:span.End]) == "null"
}

// floatSpan decodes a pointer float member, mirroring the struct decode:
// null means unset (nil pointer), a JSON number gives the value, anything
// else (string, bool, container) declines. The raw literal is re-encoded by
// marshal exactly as the oracle's marshal would encode the float.
func floatSpan(body []byte, span jsonSpan) (*float64, bool) {
	if isNullSpan(body, span) {
		return nil, true
	}
	if span.Start < 0 || span.End > len(body) || span.Start >= span.End {
		return nil, false
	}
	c := body[span.Start]
	if !(c == '-' || (c >= '0' && c <= '9')) {
		return nil, false
	}
	var f float64
	if err := json.Unmarshal(body[span.Start:span.End], &f); err != nil {
		return nil, false
	}
	return &f, true
}

// intSpan decodes a pointer int member (max_output_tokens). The oracle
// decodes into *int: a fractional literal errors, which declines here.
func intSpan(body []byte, span jsonSpan) (*int, bool) {
	if isNullSpan(body, span) {
		return nil, true
	}
	if span.Start < 0 || span.End > len(body) || span.Start >= span.End {
		return nil, false
	}
	c := body[span.Start]
	if !(c == '-' || (c >= '0' && c <= '9')) {
		return nil, false
	}
	var n int
	if err := json.Unmarshal(body[span.Start:span.End], &n); err != nil {
		return nil, false
	}
	return &n, true
}

// boolSpan decodes a strict bool member (stream): null is the oracle's zero
// value; anything other than true/false declines.
func boolSpan(body []byte, span jsonSpan) (bool, bool) {
	if isNullSpan(body, span) {
		return false, true
	}
	if span.Start < 0 || span.End > len(body) || span.End-span.Start < 2 {
		return false, false
	}
	switch string(body[span.Start:span.End]) {
	case "true":
		return true, true
	case "false":
		return false, true
	}
	return false, false
}

// requiredSpanString reads a member the item shapes require: it must be a
// string or null (null decodes to ""). found reports presence; ok reports
// the type was acceptable. A missing member is ok with (found=false).
func requiredSpanString(body []byte, obj jsonObject, key string) (val string, found, ok bool) {
	span, f := findJSONMember(obj, key)
	if !f {
		return "", false, true
	}
	if isNullSpan(body, span) {
		return "", true, true
	}
	s, isStr := spanRawString(body, span)
	if !isStr {
		return "", true, false
	}
	return s, true, true
}

// spanTranslateInput translates the Responses input value (and the
// instructions system message) into chat messages.
func spanTranslateInput(body []byte, input jsonSpan, instructions string) ([]ChatCompletionMessage, bool) {
	var msgs []ChatCompletionMessage
	if instructions != "" {
		msgs = append(msgs, ChatCompletionMessage{Role: "system", Content: instructions})
	}
	if input.Start < 0 || input.End > len(body) || input.Start >= input.End {
		return msgs, true
	}
	c := body[input.Start]
	switch {
	case c == '"' || (c == 'n' && input.End-input.Start == 4):
		// Bare string input, or null (decodes to no items in the oracle).
		if c == 'n' {
			return msgs, true
		}
		s, isStr := spanRawString(body, input)
		if !isStr {
			return nil, false
		}
		msgs = append(msgs, ChatCompletionMessage{Role: "user", Content: s})
		return msgs, true
	case c == '[':
		elems, eOK := jsonArrayElements(body, input)
		if !eOK {
			return nil, false
		}
		return spanItems(body, elems, msgs)
	default:
		// A number/bool/object input: the oracle decodes it into an error
		// (bad_input), so decline and let the oracle answer.
		return nil, false
	}
}

// spanPart is one validated content part: the fields the contentPart struct
// reads, decoded exactly as the oracle decodes them.
type spanPart struct {
	typ      string
	text     string
	imageURL string
}

// spanItems translates every input item, following toChatMessages exactly:
// an assistant message is accumulated from consecutive function_call items
// (and flushed before any non-function_call item), reasoning is dropped,
// unknown types are dropped.
func spanItems(body []byte, elems []jsonSpan, msgs []ChatCompletionMessage) ([]ChatCompletionMessage, bool) {
	var scratch []jsonSpan
	// scratchParts backs the content-part object walks: reused across every
	// item so a long conversation grows it once, not once per turn.
	var scratchParts []jsonSpan
	// Pending assistant tool calls (function_call items seen since the last
	// flush). Text never accumulates here: the oracle's pendingOutput is
	// only ever reset, never written, so flushes key on tool calls only.
	var pending []ChatCompletionToolCall
	flush := func() {
		if len(pending) > 0 {
			msgs = append(msgs, ChatCompletionMessage{
				Role:      "assistant",
				Content:   "",
				ToolCalls: pending,
			})
			pending = nil
		}
	}
	for _, el := range elems {
		if el.Start < 0 || el.End > len(body) || el.Start >= el.End || body[el.Start] != '{' {
			return nil, false
		}
		obj, scr, eOK := jsonObjectAtScratch(body, el, scratch)
		scratch = scr
		if !eOK || hasCaseFoldedKey(body, obj) || respObjHasEscapedKey(body, el, obj) {
			return nil, false
		}
		// Every member must be known and appear exactly once.
		for _, s := range obj.Spans {
			if !respItemKnownNames[string(s.Key)] {
				return nil, false
			}
		}
		for name := range respItemKnownNames {
			if countJSONMember(obj, name) > 1 {
				return nil, false
			}
		}
		// The oracle decodes EVERY member of the item struct for EVERY
		// item, whatever its type: a mistyped one is a decode error there
		// and must decline here. id, role, call_id, name, arguments and
		// output are strings; content is a list of content parts.
		typ, _, tOK := requiredSpanString(body, obj, "type")
		if !tOK {
			return nil, false
		}
		for _, name := range []string{"id", "role", "call_id", "name", "arguments", "output"} {
			if _, _, ok := requiredSpanString(body, obj, name); !ok {
				return nil, false
			}
		}
		// Content: absent or null decodes to no parts; an array decodes to
		// the part list (validated for every item, since the oracle decodes
		// it whatever the item's type); any other shape errors there.
		var parts []spanPart
		if contentSpan, cFound := findJSONMember(obj, "content"); cFound && !isNullSpan(body, contentSpan) {
			if body[contentSpan.Start] != '[' {
				return nil, false
			}
			p, ps, pOK := spanParseParts(body, contentSpan, scratchParts)
			scratchParts = ps
			if !pOK {
				return nil, false
			}
			parts = p
		}
		switch typ {
		case "message":
			flush()
			role, _, rOK := requiredSpanString(body, obj, "role")
			if !rOK {
				return nil, false
			}
			if role == "" {
				role = "user"
			}
			// A message carrying image parts keeps array content (the
			// oracle's ImageURLs form); text-only stays a bare string.
			// The text is the concatenation of EVERY part's text (the
			// oracle's itemText), and the images are the parts whose type
			// the oracle's imageParts accepts.
			var sb strings.Builder
			var images []string
			for _, p := range parts {
				sb.WriteString(p.text)
				if p.imageURL == "" {
					continue
				}
				switch p.typ {
				case "input_image", "image", "image_url", "":
					images = append(images, p.imageURL)
				}
			}
			m := ChatCompletionMessage{Role: role, Content: sb.String()}
			if len(images) > 0 {
				m.ImageURLs = images
			}
			msgs = append(msgs, m)
		case "function_call":
			callID, _, cOK := requiredSpanString(body, obj, "call_id")
			name, _, nOK := requiredSpanString(body, obj, "name")
			args, _, aOK := requiredSpanString(body, obj, "arguments")
			if !cOK || !nOK || !aOK {
				return nil, false
			}
			var tc ChatCompletionToolCall
			tc.ID = callID
			tc.Type = "function"
			tc.Function.Name = name
			tc.Function.Arguments = args
			pending = append(pending, tc)
		case "function_call_output":
			flush()
			callID, _, cOK := requiredSpanString(body, obj, "call_id")
			output, _, oOK := requiredSpanString(body, obj, "output")
			if !cOK || !oOK {
				return nil, false
			}
			msgs = append(msgs, ChatCompletionMessage{
				Role:    "tool",
				Content: output,
				Name:    callID,
			})
		case "reasoning":
			// Dropped, as the oracle drops it.
		default:
			// Unknown type, dropped as the oracle drops it.
		}
	}
	flush()
	return msgs, true
}

// spanParseParts decodes the content parts of an item. Every part is
// validated against the contentPart struct exactly as the oracle decodes it:
// an object with at most one of each known member (type, text, image_url),
// type and text strings (or null), and image_url a string or a {url[,detail]}
// object. The part TYPE value is free: the oracle stores it without
// complaint and only uses a known set of values to pick images.
//
// scratch is the caller-owned member-span buffer of the part objects: it is
// grown once per request instead of once per item, and it is never retained
// (every part is decoded to strings before the walk moves on).
func spanParseParts(body []byte, content jsonSpan, scratch []jsonSpan) ([]spanPart, []jsonSpan, bool) {
	lpart, eOK := jsonArrayElements(body, content)
	if !eOK {
		return nil, scratch, false
	}
	parts := make([]spanPart, 0, len(lpart))
	for _, pel := range lpart {
		if pel.Start < 0 || pel.End > len(body) || pel.Start >= pel.End || body[pel.Start] != '{' {
			return nil, scratch, false
		}
		pobj, scr, pOK := jsonObjectAtScratch(body, pel, scratch)
		scratch = scr
		if !pOK || hasCaseFoldedKey(body, pobj) || respObjHasEscapedKey(body, pel, pobj) {
			return nil, scratch, false
		}
		for _, s := range pobj.Spans {
			if !respPartKnownNames[string(s.Key)] {
				return nil, scratch, false
			}
		}
		for name := range respPartKnownNames {
			if countJSONMember(pobj, name) > 1 {
				return nil, scratch, false
			}
		}
		typ, _, tOK := requiredSpanString(body, pobj, "type")
		ptext, _, xOK := requiredSpanString(body, pobj, "text")
		if !tOK || !xOK {
			return nil, scratch, false
		}
		url, uOK := spanImageURL(body, pobj)
		if !uOK {
			return nil, scratch, false
		}
		parts = append(parts, spanPart{typ: typ, text: ptext, imageURL: url})
	}
	return parts, scratch, true
}

// spanImageURL reads a part's image_url value: a bare string or an object
// {"url": "...", "detail": "..."}. The object may carry detail (ignored by
// imageRef), but no other member; a number/duplicate url declines.
func spanImageURL(body []byte, pobj jsonObject) (string, bool) {
	span, found := findJSONMember(pobj, "image_url")
	if !found || isNullSpan(body, span) {
		return "", true
	}
	if body[span.Start] == '"' {
		return jsonStringValue(body, span, true)
	}
	if body[span.Start] != '{' {
		return "", false
	}
	uobj, uOK := jsonObjectAt(body, span)
	if !uOK || hasCaseFoldedKey(body, uobj) || respObjHasEscapedKey(body, span, uobj) {
		return "", false
	}
	for _, s := range uobj.Spans {
		switch string(s.Key) {
		case "url", "detail":
		default:
			return "", false
		}
	}
	if countJSONMember(uobj, "url") > 1 || countJSONMember(uobj, "detail") > 1 {
		return "", false
	}
	url, _, rOK := requiredSpanString(body, uobj, "url")
	if !rOK {
		return "", false
	}
	if _, _, dOK := requiredSpanString(body, uobj, "detail"); !dOK {
		return "", false
	}
	return url, true
}

// hasCaseFoldedKey reports whether any member key differs from a known name
// only by case. encoding/json folds field-name case, so a "TYPE" member
// decodes as Type in the oracle while the span walk would miss it.
func hasCaseFoldedKey(body []byte, obj jsonObject) bool {
	for _, s := range obj.Spans {
		k := string(s.Key)
		low := strings.ToLower(k)
		if low == k {
			continue
		}
		for known := range respItemKnownNames {
			if known == low {
				return true
			}
		}
		for known := range respPartKnownNames {
			if known == low {
				return true
			}
		}
		// url/detail case-folding matters inside an image_url object too.
		if low == "url" || low == "detail" {
			return true
		}
	}
	return false
}

// respObjHasEscapedKey reports whether any member key of the object at elem
// is spelled with a JSON escape in the raw bytes. scanJSONObjectAt decodes
// escaped keys into their plain names (so "ty\u0070e" spans as "type"), and
// jsonspan's hasEscapedKey reads the stored (decoded) Key bytes, which
// therefore never show the escape. The fast path declines escaped keys
// because the oracle decodes them, and the span walk must not have to
// guess whether a decoded name round-trips. The raw key strings are
// re-walked between the braces, so one backslash anywhere in a key span
// declines.
func respObjHasEscapedKey(body []byte, elem jsonSpan, obj jsonObject) bool {
	for _, s := range obj.Spans {
		// The key's closing quote sits just before the colon preceding the
		// value: walk back from the value start over whitespace and ':',
		// then the closing quote. The opening quote is located with the
		// backward string scan (jsonJSONStringStartBack), which handles
		// escaped quotes in the key interior.
		ks := s.Start
		for ks > elem.Start && (body[ks-1] == ' ' || body[ks-1] == '\t' || body[ks-1] == '\n' || body[ks-1] == '\r') {
			ks--
		}
		if ks <= elem.Start || body[ks-1] != ':' {
			return true // cannot locate the key: decline by ambiguity
		}
		ks--
		for ks > elem.Start && (body[ks-1] == ' ' || body[ks-1] == '\t' || body[ks-1] == '\n' || body[ks-1] == '\r') {
			ks--
		}
		if ks <= elem.Start || body[ks-1] != '"' {
			return true
		}
		open, ok := jsonJSONStringStartBack(body, ks-1)
		if !ok || open < elem.Start {
			return true
		}
		for i := open + 1; i < ks-1; i++ {
			if body[i] == '\\' {
				return true
			}
		}
	}
	return false
}
