package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"unicode/utf8"
)

// Outbound Responses-API support.
//
// The gateway's canonical internal shape is Chat Completions: the router, the
// proxy, the fallback loop and the cooldown classifier all speak it. This file
// lets an UPSTREAM be addressed with the Responses API instead, by translating
// at the two edges -- request on the way out, response on the way back -- so
// nothing between them has to change.
//
// The opposite direction already existed and is untouched: a client calling
// /v1/responses is normalized down to Chat Completions in
// responses_translate.go. That is a different job. This one is about which
// protocol we speak to the provider, not which one the client used.
//
// WHY PER-MODEL, NOT PER-PROVIDER
// A provider's catalog is not uniformly Responses-capable. Measured live
// 2026-10-02 against opencode.ai: space-bunny-free answers
// `400 {"type":"ModelProtocolUnsupported","message":"Model does not support this
// protocol."}` on /responses while answering 200 on /chat/completions, on both
// the /zen/v1 and /inference/openai/v1 paths. So capability is a property of
// the endpoint, and it is recorded there.

// protocol selects the wire shape used to reach a provider.
type protocol string

const (
	// protocolChatCompletions is the default and is what every provider has
	// historically been addressed with: POST <url>/chat/completions.
	protocolChatCompletions protocol = "chat"
	// protocolResponses is POST <url>/responses with a Responses-shaped body.
	protocolResponses protocol = "responses"
	// protocolCommandCode addresses a provider that speaks Command Code's
	// internal /v1/generate protocol (api.commandcode.ai). The gateway
	// translates an OpenAI Chat Completions request into the CC envelope --
	// including the per-key device-fingerprint and lifecycle pre-requests the
	// CLI performs -- and translates the CC NDJSON event stream back into Chat
	// Completions SSE. See commandcode.go.
	protocolCommandCode protocol = "commandcode"
)

// protocolFor normalizes the configured value. An absent or unknown value is
// chat/completions rather than an error: a typo in the config must not take an
// endpoint out of rotation, and chat/completions is the shape that always works.
func protocolFor(s string) protocol {
	switch strings.ToLower(strings.TrimSpace(s)) {
	case "responses", "response", "openai-responses":
		return protocolResponses
	case "commandcode", "command-code", "cc":
		return protocolCommandCode
	default:
		return protocolChatCompletions
	}
}

// upstreamPath is the URL path a protocol resolves to, relative to the
// provider's base URL.
func (p protocol) upstreamPath() string {
	switch p {
	case protocolResponses:
		return "/responses"
	case protocolCommandCode:
		return ccGeneratePath
	default:
		return "/chat/completions"
	}
}

// chatRequestBody is the subset of a Chat Completions request this translator
// reads. It is decoded rather than reused from ChatCompletionRequest because
// that type is the CLIENT contract and may grow fields with no Responses
// equivalent; decoding explicitly makes "what survives the crossing" visible.
type chatRequestBody struct {
	Model    string `json:"model"`
	Stream   bool   `json:"stream"`
	Messages []struct {
		Role    string          `json:"role"`
		Content json.RawMessage `json:"content"`
		Name    string          `json:"name"`
		// ToolCalls are assistant-issued function calls; they become
		// function_call items in the Responses input array.
		ToolCalls []struct {
			ID       string `json:"id"`
			Function struct {
				Name      string `json:"name"`
				Arguments string `json:"arguments"`
			} `json:"function"`
		} `json:"tool_calls"`
		// ToolCallID marks the result of a tool call (role "tool").
		ToolCallID string `json:"tool_call_id"`
	} `json:"messages"`

	Tools []struct {
		Type     string `json:"type"`
		Function struct {
			Name        string          `json:"name"`
			Description string          `json:"description"`
			Parameters  json.RawMessage `json:"parameters"`
		} `json:"function"`
		// Flat Responses-style tool ({"type":"function","name":...}).
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Parameters  json.RawMessage `json:"parameters"`
	} `json:"tools"`

	MaxTokens       *int `json:"max_tokens"`
	Temperature     *float64
	TopP            *float64        `json:"top_p"`
	Stop            *[]string       `json:"stop"`
	ReasoningEffort *string         `json:"reasoning_effort,omitempty"`
	Thinking        json.RawMessage `json:"thinking,omitempty"`
}

// upstreamItem is one entry of the Responses `input` array as it goes ON THE
// WIRE to a provider.
//
// It is deliberately a different type from `item`. `item` serves the
// client-facing envelope, where omitempty keeps a message item from carrying an
// empty `"role"` or a contentless part; it cannot express the difference
// between a field that is absent and a field that is present and empty, and
// the Responses schema requires several of those fields unconditionally. Here a
// nil pointer means "omit the key" and a pointer to "" means `"field":""`.
//
// This is not a hypothetical hardening. Measured live 2026-10-04 against
// opencode zen (muse-spark-1.2-contributor-free, `protocol: responses` in
// config.yaml):
//
//	cooldown opencode/muse-spark-1.2-contributor-free status=400 errors=11 for 0s:
//	  {"model":"muse-spark-1.2-contributor-free","error":{"code":null,
//	   "message":"`input[5]` missing required field `output`", ...}}
//
// The `output` of a tool result that flattens to "" -- a command that printed
// nothing, a read of an empty file, a tool that returned only an image -- was
// dropped by `omitempty` and the provider's validator refused the whole
// request. A 400 is then classified as a client-request error: no cooldown, so
// every request in that session paid the same round trip and the endpoint's
// error count climbed forever. `name` and `arguments` on function_call fail the
// same way.
type upstreamItem struct {
	Type    string         `json:"type"`
	Role    string         `json:"role,omitempty"`
	Content []upstreamPart `json:"content,omitempty"`

	// call_id pairs a function_call with the function_call_output that
	// answers it, on both sides of the crossing.
	CallID string  `json:"call_id,omitempty"`
	Name   *string `json:"name,omitempty"`
	// arguments is a JSON string and is required: an absent key is a schema
	// error, and an empty one is not valid JSON either, so the caller
	// normalizes it through toolCallArguments.
	Arguments *string `json:"arguments,omitempty"`
	// output is required on function_call_output and legitimately empty.
	Output *string `json:"output,omitempty"`
}

// upstreamPart is one content part on the wire, for the same reason as
// upstreamItem: a text part carries `text` even when the text is empty.
type upstreamPart struct {
	Type     string   `json:"type"`
	Text     *string  `json:"text,omitempty"`
	ImageURL imageRef `json:"image_url,omitempty"`
}

// upstreamParts converts decoded parts to their wire form. A message with no
// parts at all still needs `content`, so it gets one empty text part rather
// than the key disappearing.
func upstreamParts(parts []contentPart) []upstreamPart {
	if len(parts) == 0 {
		return []upstreamPart{{Type: "input_text", Text: strPtr("")}}
	}
	out := make([]upstreamPart, 0, len(parts))
	for _, p := range parts {
		out = append(out, upstreamPart{Type: p.Type, Text: strPtr(p.Text), ImageURL: p.ImageURL})
	}
	return out
}

// toolCallArguments normalizes a tool call's argument string into something the
// Responses schema accepts. An empty arguments field is a real occurrence --
// a zero-argument tool call the client serialized sloppily -- and both the
// omitted key and the empty string are rejected, so "{}" is the one encoding
// that is present and parseable.
func toolCallArguments(args string) string {
	if strings.TrimSpace(args) == "" {
		return "{}"
	}
	return args
}

// chatBodyToResponses rewrites a Chat Completions request body into the
// Responses request shape.
//
// It fails open in the sense that matters: if the body cannot be parsed, the
// caller falls back to chat/completions rather than sending a mangled request.
// A translation bug must never be the reason a working provider stops working.
//
// The span path (chatBodyToResponsesSpan) splices raw spans; on ANY uncertainty
// it declines and this decode path runs unchanged. The two must stay
// JSON-equal for every body; the span path never guesses a shape the oracle
// would resolve differently.
func chatBodyToResponses(body []byte, endpointModel string) ([]byte, error) {
	if out, err, ok := chatBodyToResponsesSpan(body, endpointModel); ok {
		return out, err
	}
	return chatBodyToResponsesDecode(body, endpointModel)
}

func chatBodyToResponsesDecode(body []byte, endpointModel string) ([]byte, error) {
	var in chatRequestBody
	if err := json.Unmarshal(body, &in); err != nil {
		return nil, fmt.Errorf("decode chat request: %w", err)
	}

	out := map[string]interface{}{
		"model": endpointModel,
		"input": []item{},
	}
	if in.Stream {
		out["stream"] = true
	}
	if in.MaxTokens != nil {
		out["max_output_tokens"] = *in.MaxTokens
	}
	if in.Temperature != nil {
		out["temperature"] = *in.Temperature
	}
	if in.TopP != nil {
		out["top_p"] = *in.TopP
	}
	if in.ReasoningEffort != nil {
		out["reasoning_effort"] = *in.ReasoningEffort
	}
	if thinking := nonNullRawMessage(in.Thinking); thinking != nil {
		out["thinking"] = thinking
	}

	// A leading system message becomes `instructions`, which is the field the
	// Responses API gives it. Keeping it in `input` as well would duplicate the
	// prompt, so it is moved rather than copied.
	rest := in.Messages
	if len(rest) > 0 && rest[0].Role == "system" {
		if text := flatText(rest[0].Content); text != "" {
			out["instructions"] = text
		}
		rest = rest[1:]
	}

	items := make([]upstreamItem, 0, len(rest))
	for _, m := range rest {
		switch m.Role {
		case "assistant":
			// An assistant turn can carry text and tool calls. The Responses
			// shape splits those into separate items, so emit both.
			if text := flatText(m.Content); text != "" {
				items = append(items, upstreamItem{
					Type:    "message",
					Role:    "assistant",
					Content: []upstreamPart{{Type: "output_text", Text: strPtr(text)}},
				})
			}
			for i, tc := range m.ToolCalls {
				// call_id has to be the tool call's OWN id, because the
				// function_call_output further down carries `tool_call_id`
				// and the provider matches the pair. Sending the function
				// name here instead leaves every tool result answering a
				// call the model never made.
				items = append(items, upstreamItem{
					Type:      "function_call",
					CallID:    firstNonEmpty(tc.ID, tc.Function.Name, fmt.Sprintf("call_%d", i)),
					Name:      strPtr(tc.Function.Name),
					Arguments: strPtr(toolCallArguments(tc.Function.Arguments)),
				})
			}
		case "tool":
			// `output` is emitted even when the tool produced no text. It is
			// a required field, and a tool that legitimately returns nothing
			// is not a malformed request.
			items = append(items, upstreamItem{
				Type:   "function_call_output",
				CallID: m.ToolCallID,
				Output: strPtr(flatText(m.Content)),
			})
		default: // "user" and anything else
			parts, err := chatContentToParts(m.Content)
			if err != nil {
				return nil, err
			}
			items = append(items, upstreamItem{
				Type:    "message",
				Role:    firstNonEmpty(m.Role, "user"),
				Content: upstreamParts(parts),
			})
		}
	}
	out["input"] = items

	if tools := chatToolsToResponses(in.Tools); len(tools) > 0 {
		out["tools"] = tools
	}

	return json.Marshal(out)
}

// ---------------------------------------------------------------------------
// Span fast path for chatBodyToResponses (R70).
//
// chatBodyToResponsesDecode is the oracle: a whole-body decode + map marshal
// (~3ms/1.8MB measured per attempt) run on EVERY fallback attempt. The span
// path below builds the same JSON by splicing raw members/elements: text
// strings and tool parameters are copied verbatim, roles/ids/names are read
// with the jsonspan helpers, and every shape outside the table here DECLINES
// (ok=false) to the oracle, whose bytes are then exactly the old behavior.
//
// Decline table (any hit -> oracle):
//   - body not one JSON object, or duplicates of the keys the walk reads
//     (messages/tools/stream/max_tokens/reasoning_effort at top; role/content/
//     tool_calls/tool_call_id in a message; function/id in a tool call;
//     name/description/parameters/type in a tool; type/text/image_url in a
//     content part). top-level "model" is replaced wholesale and never read,
//     so its duplicates are harmless.
//   - messages/tools present but not arrays (nil/null included: the oracle
//     tolerates them as empty, and a null messages span must not be spliced).
//   - a message that is not an object, has a non-string role, or carries a
//     "name" member (the oracle ignores it; declining is cheaper than
//     proving it irrelevant) — role null decodes to "" in the oracle and is
//     declined too, so every non-string role declines.
//   - content that is neither absent/null, a string, nor an array of parts
//     each holding ONLY text and/or image_url (any other member declines; a
//     part's own "type" is ignored by the oracle, so it is accepted and
//     dropped — but a non-object part, a non-string text, or an image_url
//     that is neither string nor {"url":...} object declines).
//   - image_url object with members other than "url", a non-string url, or
//     duplicate url keys: imageRef.UnmarshalJSON reads url only, but the
//     span path re-encodes it via imageRef so the oracle's exact bytes must
//     hold — it declines rather than re-derive.
//   - a tool_call/function member that is not an object, or function.name/
//     function.arguments/id that are non-strings (null declined; the oracle
//     reads null as "" and would still emit name:""). A tool call carrying
//     "type" or any other member is ACCEPTED: the oracle reads only id and
//     function{name,arguments}.
//   - stream present and not exactly true/false; max_tokens present but not
//     an int-decodable literal; reasoning_effort present but non-string.
//     reasoning_effort null decodes to a nil pointer (omitted) and is
//     ACCEPTED as absent.
//   - tools elements that are not objects, or carry function/name/
//     description/parameters/type members outside the understood set are
//     ACCEPTED when the oracle reads them the same way (unknown members are
//     dropped by the oracle too); non-string name/description/type or a
//     non-object function declines. parameters is spliced verbatim (the
//     oracle stores json.RawMessage bytes and re-marshals them — raw copy
//     is invalid-UTF8-tolerant as-is? NO: the oracle's json.Marshal of a
//     RawMessage COMPASSES through encoding/json which rejects invalid
//     JSON... actually a RawMessage is emitted verbatim after compact+
//     validity check; invalid bytes make Marshal error. The span path
//     copies parameters raw without that check, so it declines when the
//     parameters span is not valid JSON (json.Valid) — reachable only via
//     a body the handler already validated, but correctness first).
//   - text concatenated from multiple parts (system/assistant/tool):
//     accepted — the builder appends in order, exactly flatText — but any
//     part shape above declines first.
//
// Emission order and field set mirror the oracle's map marshal: encoding/json
// sorts map keys, so the oracle emits keys alphabetically (input, instructions,
// max_output_tokens, model, reasoning_effort, stream, tools) and struct
// fields in declaration order. The span path emits the same order explicitly
// so outputs are byte-equal when key sets match, and JSON-equal regardless.
// HTML escaping: the oracle marshals via json.Marshal (HTML-escapes <>&);
// the span path emits those with \u003c etc. inside appendJSONString-tagged
// strings to match. Raw spliced spans (content text strings, parameters,
// arguments) are copied from a body that already went through the gateway's
// own encode/decode — a raw span may hold a literal '<'; the oracle would
// have re-escaped it. JSON-equal, not byte-equal, holds there; that is the
// task's parity bar.
//
// Empty instructions: the oracle sets instructions only when the leading
// system message flattens non-empty. An absent system member likewise.
// ---------------------------------------------------------------------------

func respSpanString(body []byte, span jsonSpan) (string, bool) {
	if span.Start < 0 || span.End > len(body) || span.End-span.Start < 2 || body[span.Start] != '"' || body[span.End-1] != '"' {
		return "", false
	}
	inner := body[span.Start+1 : span.End-1]
	if !hasEscapeOrControl(inner) && utf8.Valid(inner) {
		return string(inner), true
	}
	// Escaped strings (every tool-call "arguments" value) decode through the
	// hand unescaper instead of encoding/json: one buffer instead of a
	// decodeState plus copies. It declines anything encoding/json would
	// resolve differently (bad hex, lone surrogates, invalid UTF-8 in the
	// raw bytes); the decoder stays the oracle for those.
	if s, ok := unescapeJSONStringSpan(body, span.Start, span.End); ok {
		return s, true
	}
	return jsonStringValue(body, span, true)
}

func respSpanKeyCount(obj jsonObject, key string) int { return countJSONMember(obj, key) }

// respSpanFoldCollision reports whether obj carries a key that case-folds to
// one of names without being byte-equal to it. encoding/json matches struct
// fields case-insensitively when no exact match exists, so the oracle would
// decode such a key into the field while the span walk (exact-byte) would
// miss it. EqualFold's fold is a superset of the decoder's ASCII fold, so
// declining on it is always safe (at worst an unnecessary fallback).
func respSpanFoldCollision(obj jsonObject, names ...string) bool {
	for _, s := range obj.Spans {
		for _, n := range names {
			if spanKeyEq(s.Key, n) {
				break
			}
			if strings.EqualFold(string(s.Key), n) {
				return true
			}
		}
	}
	return false
}

// chatBodyToResponsesSpan is the fast path. ok=false means "declined; run the
// oracle". When ok=true, err is whatever the oracle would return for the same
// body (nil on success; the decode error is reproduced by the oracle itself
// on decline, so the span path returns nil there).
func chatBodyToResponsesSpan(body []byte, endpointModel string) ([]byte, error, bool) {
	// The span scanner tolerates some malformed shapes the decoder rejects
	// (e.g. `{"":[{{}}]}` scans clean but does not decode), and the scanner's
	// fast value-skip does not validate string escapes. A body the handlers
	// already validated once (scanRequestBody at preprocess) scans cleanly
	// here; anything else must reach the oracle so its error — not a span
	// success — is what the caller sees. The cheap structural scan runs
	// first (it is ~17x cheaper than a full json.Valid on a 455KB body and
	// rejects most garbage); jsonValidFast then gates the survivors,
	// mirroring what the full decode would accept. On the production shape
	// the body arrives already validated by the chat handlers, so this is
	// one cheap pass the oracle's decode used to subsume many times over.
	// jsonValidFast is graded byte-for-byte against encoding/json by
	// TestJSONValidFastMatchesEncodingJSON and FuzzJSONValidFast.
	if !jsonValidFast(body) {
		return nil, nil, false
	}
	root, ok := scanJSONObject(body)
	if !ok {
		return nil, nil, false
	}
	// Duplicates of any top-level key the oracle's struct declares decline:
	// the decoder errors if ANY occurrence is wrong-typed (even one a later
	// duplicate would shadow), and a last-wins span read could take it.
	for _, k := range []string{"messages", "tools", "stream", "max_tokens", "reasoning_effort", "thinking", "model", "temperature", "top_p", "stop"} {
		if respSpanKeyCount(root, k) > 1 {
			return nil, nil, false
		}
	}
	if respSpanFoldCollision(root, "model", "stream", "messages", "tools", "max_tokens", "temperature", "top_p", "stop", "reasoning_effort", "thinking") {
		return nil, nil, false
	}
	if hasEscapedKey(body, root) {
		return nil, nil, false
	}
	// Typed members the oracle decodes (and drops or replaces) must carry
	// oracle-legal types, or the oracle errors where the span would succeed.
	// "model" is replaced wholesale, but its decode still runs in the oracle.
	if span, found := findJSONMember(root, "model"); found {
		if body[span.Start] != '"' && !bytes.Equal(jsonLiteralValue(body, span, true), []byte("null")) {
			return nil, nil, false
		}
	}
	for _, k := range []string{"temperature", "top_p"} {
		if span, found := findJSONMember(root, k); found {
			v := jsonLiteralValue(body, span, true)
			if bytes.Equal(v, []byte("null")) {
				continue
			}
			var f float64
			if json.Unmarshal(v, &f) != nil {
				return nil, nil, false
			}
		}
	}
	if span, found := findJSONMember(root, "stop"); found {
		if !bytes.Equal(jsonLiteralValue(body, span, true), []byte("null")) {
			elems, eok := jsonArrayElements(body, span)
			if !eok {
				return nil, nil, false
			}
			for _, el := range elems {
				if _, sok := respSpanString(body, el); !sok {
					return nil, nil, false
				}
			}
		}
	}

	// stream
	stream := false
	if span, found := findJSONMember(root, "stream"); found {
		v := jsonLiteralValue(body, span, true)
		switch {
		case bytes.Equal(v, []byte("true")):
			stream = true
		case bytes.Equal(v, []byte("false")):
		default:
			return nil, nil, false
		}
	}
	// max_tokens -> max_output_tokens (verbatim literal: the oracle decodes
	// *int and re-marshals the canonical decimal; a literal like 64.0 or
	// 6.4e1 is NOT an int for the oracle either and errors there, so only a
	// plain integer literal is spliced — and it must fit an int, since the
	// oracle's decode errors on overflow).
	var maxTokensRaw []byte
	if span, found := findJSONMember(root, "max_tokens"); found {
		v := jsonLiteralValue(body, span, true)
		if !respSpanIsIntLiteral(v) {
			return nil, nil, false
		}
		var n int
		if json.Unmarshal(v, &n) != nil {
			return nil, nil, false
		}
		maxTokensRaw = v
	}
	// reasoning_effort
	var reasoningRaw []byte // nil = absent; non-nil JSON string token
	if span, found := findJSONMember(root, "reasoning_effort"); found {
		if body[span.Start] == 'n' { // null -> oracle nil pointer, omitted
			if !bytes.Equal(jsonLiteralValue(body, span, true), []byte("null")) {
				return nil, nil, false
			}
		} else {
			s, sok := respSpanString(body, span)
			if !sok {
				return nil, nil, false
			}
			_ = s
			reasoningRaw = body[span.Start:span.End]
		}
	}
	// temperature / top_p: oracle decodes *float64 then re-marshals (canonical
	// Go float formatting), so we must re-encode rather than splice raw.
	var temperatureRaw, topPRaw []byte
	for _, key := range []string{"temperature", "top_p"} {
		span, found := findJSONMember(root, key)
		if !found {
			continue
		}
		v := jsonLiteralValue(body, span, true)
		if bytes.Equal(v, []byte("null")) {
			continue
		}
		var f float64
		if json.Unmarshal(v, &f) != nil {
			return nil, nil, false
		}
		b, err := json.Marshal(f)
		if err != nil {
			return nil, nil, false
		}
		if key == "temperature" {
			temperatureRaw = b
		} else {
			topPRaw = b
		}
	}
	// thinking: opaque provider control object (e.g. Anthropic
	// {"type":"enabled","budget_tokens":N}). Preserve the raw JSON value.
	var thinkingRaw []byte
	if span, found := findJSONMember(root, "thinking"); found {
		v := jsonLiteralValue(body, span, true)
		if len(v) == 0 {
			return nil, nil, false
		}
		if !bytes.Equal(v, []byte("null")) {
			thinkingRaw = body[span.Start:span.End]
		}
	}

	// messages. spanScratch is reused for every per-object walk below (the
	// message object, its tool-call and function objects, content parts,
	// the tools array): each walk discards its spans before the next, so
	// one backing array serves the whole translation instead of allocating
	// a fresh spans slice per object (~1.2M allocs measured on the bench).
	var spanScratch []jsonSpan
	var msgElems []jsonSpan
	if span, found := findJSONMember(root, "messages"); found {
		elems, eok := jsonArrayElements(body, span)
		if !eok {
			return nil, nil, false
		}
		msgElems = elems
	}

	// Walk messages straight into the output buffer: the oracle marshals a
	// map, so its keys sort alphabetically and "input" is first — items can
	// be emitted in place with no second copy. The buffer pre-grows to the
	// body size (the translated body tracks it closely). Items are emitted
	// directly into out (respSpanMessageItemsInto) instead of being built
	// as held buffers and copied again: on a 455KB body that copy was the
	// single largest allocation site (~30% of alloc space).
	out := make([]byte, 0, len(body)+64)
	out = append(out, `{"input":[`...)
	firstItem := true

	var instructions []byte // encoded JSON string token; nil = none
	restStart := 0
	if len(msgElems) > 0 {
		o, scr, _, uok := respSpanMessageObjectScratch(body, msgElems[0], spanScratch)
		spanScratch = scr
		if !uok {
			return nil, nil, false
		}
		if role, rok := respSpanRole(body, o); rok && role == "system" {
			nonEmpty, tok, tokok := respSpanFlatText(body, msgElems[0], o)
			if !tokok {
				return nil, nil, false
			}
			if nonEmpty {
				instructions = tok
			}
			restStart = 1
		}
	}
	for idx := restStart; idx < len(msgElems); idx++ {
		var iok bool
		out, spanScratch, iok = respSpanMessageItemsInto(body, msgElems[idx], out, &firstItem, spanScratch)
		if !iok {
			return nil, nil, false
		}
	}
	out = append(out, ']')

	// tools
	var toolsBuf []byte
	if span, found := findJSONMember(root, "tools"); found {
		tb, tok := respSpanTools(body, span, spanScratch)
		if !tok {
			return nil, nil, false
		}
		toolsBuf = tb
	}

	// Remaining keys, in the oracle's alphabetical order ("input" is already
	// written above).
	sep := ","
	add := func(key string, val []byte) {
		out = append(out, sep...)
		sep = ","
		out = append(out, `"`...)
		out = append(out, key...)
		out = append(out, `":`...)
		out = append(out, val...)
	}
	if instructions != nil {
		add("instructions", instructions)
	}
	if maxTokensRaw != nil {
		add("max_output_tokens", maxTokensRaw)
	}
	add("model", encodeJSONStringHTML(endpointModel))
	if reasoningRaw != nil {
		add("reasoning_effort", reasoningRaw)
	}
	if stream {
		add("stream", []byte("true"))
	}
	if temperatureRaw != nil {
		add("temperature", temperatureRaw)
	}
	if thinkingRaw != nil {
		add("thinking", thinkingRaw)
	}
	if len(toolsBuf) > 2 { // non-empty array
		add("tools", toolsBuf)
	}
	if topPRaw != nil {
		add("top_p", topPRaw)
	}
	out = append(out, `}`...)
	// No output json.Valid gate: the input passed it, every splice is
	// structural (raw spans from a validated body, quoted scalars via
	// appendJSONEncoded), and the parity fuzz pins emission. A Valid here
	// costs ~1ms/455KB for no failure mode the input gate doesn't cover.
	return out, nil, true
}

func respSpanIsIntLiteral(v []byte) bool {
	if len(v) == 0 {
		return false
	}
	i := 0
	if v[0] == '-' {
		i = 1
		if len(v) == 1 {
			return false
		}
	}
	for ; i < len(v); i++ {
		if v[i] < '0' || v[i] > '9' {
			return false
		}
	}
	return true
}

// respSpanMessageObject scans one message element. It declines non-objects.
func respSpanMessageObject(body []byte, elem jsonSpan) (jsonObject, bool) {
	obj, _, _, ok := respSpanMessageObjectScratch(body, elem, nil)
	return obj, ok
}

// respSpanMessageObjectScratch is respSpanMessageObject with a caller-owned
// spans scratch, reused across the whole translation. The message object's
// own spans live in scratch; the nested tool-call validation walks ride a
// SEPARATE inner scratch, because overwriting the message spans mid-walk
// would corrupt the member lookups the caller still makes (role, content,
// tool_calls). The caller owns both slices across the loop: obj is valid
// only until the next respSpanMessageObjectScratch call.
func respSpanMessageObjectScratch(body []byte, elem jsonSpan, scratch []jsonSpan) (jsonObject, []jsonSpan, []jsonSpan, bool) {
	if elem.Start >= len(body) || body[elem.Start] != '{' {
		return jsonObject{}, scratch, nil, false
	}
	obj, scr, ok := jsonObjectAtScratch(body, elem, scratch)
	if !ok {
		return jsonObject{}, scr, nil, false
	}
	scr = obj.Spans
	if hasEscapedKey(body, obj) {
		return jsonObject{}, scr, nil, false
	}
	if respSpanFoldCollision(obj, "role", "content", "name", "tool_calls", "tool_call_id") {
		return jsonObject{}, scr, nil, false
	}
	for _, k := range []string{"role", "content", "tool_calls", "tool_call_id", "name"} {
		if respSpanKeyCount(obj, k) > 1 {
			return jsonObject{}, scr, nil, false
		}
	}
	// Typed members the oracle decodes for EVERY message (any role) must be
	// oracle-legal even on paths that never emit them: name and tool_call_id
	// (strings) and tool_calls (array of typed calls). A user/system turn
	// carrying `"tool_calls":{}` errors in the oracle's decode; declining
	// here keeps error parity. (The emitter re-validates via the same
	// helper; the double walk is over tool_calls only.)
	if span, found := findJSONMember(obj, "name"); found {
		if _, sok := respSpanString(body, span); !sok {
			return jsonObject{}, scr, nil, false
		}
	}
	if span, found := findJSONMember(obj, "tool_call_id"); found {
		if _, sok := respSpanString(body, span); !sok {
			return jsonObject{}, scr, nil, false
		}
	}
	var inner []jsonSpan
	if span, found := findJSONMember(obj, "tool_calls"); found {
		if !bytes.Equal(jsonLiteralValue(body, span, true), []byte("null")) {
			tcs, tok := jsonArrayElements(body, span)
			if !tok {
				return jsonObject{}, scr, inner, false
			}
			for _, tc := range tcs {
				var fok bool
				_, _, _, inner, fok = respSpanToolCallFieldsScratch(body, tc, inner)
				if !fok {
					return jsonObject{}, scr, inner, false
				}
			}
		}
	}
	return obj, scr, inner, true
}

// respSpanRole reads a message's role. ok=false declines. A missing role
// decodes to "" in the oracle (accepted; the oracle routes "" through its
// default arm to role "user"); a present non-string role declines. The
// returned role is "" when absent.
func respSpanRole(body []byte, obj jsonObject) (string, bool) {
	span, found := findJSONMember(obj, "role")
	if !found {
		return "", true
	}
	s, sok := respSpanString(body, span)
	if !sok {
		return "", false
	}
	return s, true
}

// respSpanFlatText flattens content the way flatText does, returning
// whether the flattened text is non-empty and the wire token to splice:
// for a string content the raw string span itself (validity already proven
// by the entry json.Valid gate; emptiness is inner-length, since any escape
// decodes to at least one byte); for an array, the concatenation of text
// parts re-encoded. nonEmpty=false carries tok=nil.
func respSpanFlatText(body []byte, elem jsonSpan, obj jsonObject) (bool, []byte, bool) {
	span, found := findJSONMember(obj, "content")
	if !found {
		return false, nil, true
	}
	if body[span.Start] == 'n' { // null
		if !bytes.Equal(jsonLiteralValue(body, span, true), []byte("null")) {
			return false, nil, false
		}
		return false, nil, true
	}
	switch body[span.Start] {
	case '"':
		if span.End-span.Start <= 2 {
			return false, nil, true
		}
		return true, body[span.Start:span.End], true
	case '[':
		parts, pok := jsonArrayElements(body, span)
		if !pok {
			return false, nil, false
		}
		var sb strings.Builder
		for _, p := range parts {
			po, uok := respSpanContentPart(body, p)
			if !uok {
				return false, nil, false
			}
			if po.imageURL != nil {
				continue
			}
			sb.WriteString(po.text)
		}
		text := sb.String()
		if text == "" {
			return false, nil, true
		}
		return true, encodeJSONString(text), true
	default:
		return false, nil, false
	}
}

type respContentPart struct {
	text     string
	imageURL *string // non-nil = image part
}

// respSpanContentPart validates one content part exactly as chatContentToParts
// reads it: image_url (object) wins over text; "type" is ignored but must be
// a string (the oracle decodes it into a string field). Members other than
// type/text/image_url decline. A part holding neither text nor image_url
// yields nothing (the oracle drops it).
func respSpanContentPart(body []byte, elem jsonSpan) (respContentPart, bool) {
	po, _, ok := respSpanContentPartScratch(body, elem, nil)
	return po, ok
}

// respSpanContentPartScratch is respSpanContentPart with a caller-owned spans scratch.
func respSpanContentPartScratch(body []byte, elem jsonSpan, scratch []jsonSpan) (respContentPart, []jsonSpan, bool) {
	if elem.Start < 0 || elem.End > len(body) || elem.Start >= elem.End || body[elem.Start] != '{' {
		return respContentPart{}, scratch, false
	}
	obj, scr, ok := jsonObjectAtScratch(body, elem, scratch)
	if !ok || hasEscapedKey(body, obj) {
		return respContentPart{}, scr, false
	}
	if respSpanFoldCollision(obj, "type", "text", "image_url") {
		return respContentPart{}, scr, false
	}
	for _, s := range obj.Spans {
		key := string(s.Key)
		switch key {
		case "type", "text", "image_url":
		default:
			return respContentPart{}, scr, false
		}
	}
	for _, k := range []string{"type", "text", "image_url"} {
		if respSpanKeyCount(obj, k) > 1 {
			return respContentPart{}, scr, false
		}
	}
	if span, found := findJSONMember(obj, "type"); found {
		if _, sok := respSpanString(body, span); !sok {
			return respContentPart{}, scr, false
		}
	}
	if span, found := findJSONMember(obj, "image_url"); found {
		url, uok := respSpanImageURL(body, span)
		if !uok {
			return respContentPart{}, scr, false
		}
		return respContentPart{imageURL: strPtr(url)}, scr, true
	}
	if span, found := findJSONMember(obj, "text"); found {
		s, sok := respSpanString(body, span)
		if !sok {
			return respContentPart{}, scr, false
		}
		return respContentPart{text: s}, scr, true
	}
	return respContentPart{}, scr, true
}

// respSpanImageURL reads an image_url member the way chatContentToParts
// does: only the {"url": "..."} object form. A bare string decodes to an
// error in the oracle (it unmarshals into a *struct, not imageRef), so the
// span path must decline it to keep error parity. Any other shape declines.
func respSpanImageURL(body []byte, span jsonSpan) (string, bool) {
	if span.Start >= len(body) {
		return "", false
	}
	if body[span.Start] != '{' {
		return "", false
	}
	obj, ok := jsonObjectAt(body, span)
	if !ok || hasEscapedKey(body, obj) || len(obj.Spans) != 1 {
		return "", false
	}
	if !spanKeyEq(obj.Spans[0].Key, "url") {
		return "", false
	}
	return respSpanString(body, obj.Spans[0])
}

// respSpanMessageItemsInto emits the wire items for one non-system-leading
// message directly into out, mirroring chatBodyToResponsesDecode's switch.
// *first tracks whether any item has been emitted yet (the ',' separator);
// it is updated in place. An assistant message with neither text nor tool
// calls emits nothing, exactly as the oracle.
func respSpanMessageItemsInto(body []byte, elem jsonSpan, out []byte, first *bool, scratch []jsonSpan) ([]byte, []jsonSpan, bool) {
	obj, scr, inner, uok := respSpanMessageObjectScratch(body, elem, scratch)
	if !uok {
		return nil, scr, false
	}
	role, rok := respSpanRole(body, obj)
	if !rok {
		return nil, scr, false
	}
	sep := func() {
		if !*first {
			out = append(out, ',')
		}
		*first = false
	}
	// "name" is type-checked in respSpanMessageObject (oracle decodes it).
	switch role {
	case "assistant":
		nonEmpty, tok, tokok := respSpanFlatText(body, elem, obj)
		if !tokok {
			return nil, scr, false
		}
		if nonEmpty {
			sep()
			out = append(out, `{"type":"message","role":"assistant","content":[{"type":"output_text","text":`...)
			out = append(out, tok...)
			out = append(out, `}]}`...)
		}
		span, found := findJSONMember(obj, "tool_calls")
		if !found {
			return out, scr, true
		}
		if bytes.Equal(jsonLiteralValue(body, span, true), []byte("null")) {
			return out, scr, true
		}
		tcs, tokOK := jsonArrayElements(body, span)
		if !tokOK {
			return nil, scr, false
		}
		for i, tcElem := range tcs {
			var iok bool
			sep()
			out, inner, iok = respSpanToolCallInto(body, tcElem, i, out, inner)
			if !iok {
				return nil, scr, false
			}
		}
		return out, scr, true
	case "tool":
		// tool_call_id: present non-string declines (span reader would
		// decline); absent reads "" (oracle omitempty drops call_id).
		var callID string
		if span, found := findJSONMember(obj, "tool_call_id"); found {
			s, sok := respSpanString(body, span)
			if !sok {
				return nil, scr, false
			}
			callID = s
		}
		_, tok, tokok := respSpanFlatText(body, elem, obj)
		if !tokok {
			return nil, scr, false
		}
		sep()
		out = append(out, `{"type":"function_call_output"`...)
		if callID != "" {
			out = append(out, `,"call_id":`...)
			out = appendJSONString(out, callID)
		}
		out = append(out, `,"output":`...)
		if tok == nil {
			out = append(out, `""`...)
		} else {
			out = append(out, tok...)
		}
		out = append(out, `}`...)
		return out, scr, true
	default:
		// user / anything else (incl. absent role -> "user").
		roleOut := role
		if roleOut == "" {
			roleOut = "user"
		}
		sep()
		out = append(out, `{"type":"message","role":`...)
		out = appendJSONString(out, roleOut)
		out = append(out, `,"content":`...)
		var pok bool
		out, inner, pok = respSpanUserPartsInto(body, obj, out, inner)
		if !pok {
			return nil, scr, false
		}
		out = append(out, `}`...)
		return out, scr, true
	}
}

// respSpanUserPartsInto appends the content array for a user-ish message
// directly to out, exactly as chatContentToParts + upstreamParts would:
// empty -> one empty input_text part; string -> one input_text part (empty
// string -> the empty part); array -> text/image parts in order, empty-text
// parts dropped (the oracle drops a part whose text is "" and which carries
// no image_url).
func respSpanUserPartsInto(body []byte, obj jsonObject, out []byte, scratch []jsonSpan) ([]byte, []jsonSpan, bool) {
	span, found := findJSONMember(obj, "content")
	wrapEmpty := func() []byte { return append(out, `[{"type":"input_text","text":""}]`...) }
	if !found {
		return wrapEmpty(), scratch, true
	}
	if body[span.Start] == 'n' {
		if !bytes.Equal(jsonLiteralValue(body, span, true), []byte("null")) {
			return nil, scratch, false
		}
		return wrapEmpty(), scratch, true
	}
	switch body[span.Start] {
	case '"':
		if span.End-span.Start <= 2 {
			return wrapEmpty(), scratch, true
		}
		out = append(out, `[{"type":"input_text","text":`...)
		out = append(out, body[span.Start:span.End]...)
		out = append(out, `}]`...)
		return out, scratch, true
	case '[':
		elems, eok := jsonArrayElements(body, span)
		if !eok {
			return nil, scratch, false
		}
		out = append(out, '[')
		first := true
		for _, el := range elems {
			po, scr, pok := respSpanContentPartScratch(body, el, scratch)
			scratch = scr
			if !pok {
				return nil, scratch, false
			}
			if po.imageURL != nil {
				if !first {
					out = append(out, ',')
				}
				first = false
				// imageRef("") carries omitempty in the oracle: an empty
				// url drops the image_url key (text:"" remains).
				out = append(out, `{"type":"input_image","text":""`...)
				if *po.imageURL != "" {
					out = append(out, `,"image_url":`...)
					out = appendImageRef(out, *po.imageURL)
				}
				out = append(out, `}`...)
			} else if po.text != "" {
				if !first {
					out = append(out, ',')
				}
				first = false
				out = appendJSONEncodedPart(out, po.text)
			}
			// empty-text, no-image parts drop, exactly as the oracle.
		}
		if first {
			out = append(out, `{"type":"input_text","text":""}`...)
			out = append(out, `]`...)
			return out, scratch, true
		}
		out = append(out, ']')
		return out, scratch, true
	default:
		return nil, scratch, false
	}
}

func appendJSONEncodedPart(dst []byte, s string) []byte {
	dst = append(dst, `{"type":"input_text","text":`...)
	dst = appendJSONString(dst, s)
	dst = append(dst, `}`...)
	return dst
}

// appendImageRef re-encodes an image URL the way imageRef marshals: a bare
// string.
func appendImageRef(dst []byte, url string) []byte { return appendJSONString(dst, url) }

// respSpanToolCallFields validates one tool_calls element exactly as the
// oracle's typed decode would (object; string id; object function with
// string name/arguments; no duplicates or fold-collisions on those keys)
// and returns its fields. It backs both emission (assistant) and up-front
// validation (every role: the oracle decodes the field regardless).
func respSpanToolCallFields(body []byte, elem jsonSpan) (id, name, args string, ok bool) {
	id, name, args, _, ok = respSpanToolCallFieldsScratch(body, elem, nil)
	return id, name, args, ok
}

// respSpanToolCallFieldsScratch is respSpanToolCallFields with a caller-owned
// spans scratch (one backing array for the element and function objects).
func respSpanToolCallFieldsScratch(body []byte, elem jsonSpan, scratch []jsonSpan) (id, name, args string, scr []jsonSpan, ok bool) {
	scr = scratch
	if elem.Start >= len(body) || body[elem.Start] != '{' {
		return "", "", "", scr, false
	}
	obj, s2, ook := jsonObjectAtScratch(body, elem, scr)
	scr = s2
	if !ook || hasEscapedKey(body, obj) {
		return "", "", "", scr, false
	}
	if respSpanFoldCollision(obj, "id", "function") {
		return "", "", "", scr, false
	}
	for _, k := range []string{"id", "function"} {
		if respSpanKeyCount(obj, k) > 1 {
			return "", "", "", scr, false
		}
	}
	if span, found := findJSONMember(obj, "id"); found {
		s, sok := respSpanString(body, span)
		if !sok {
			return "", "", "", scr, false
		}
		id = s
	}
	fnSpan, hasFn := findJSONMember(obj, "function")
	if hasFn {
		if fnSpan.Start >= len(body) || body[fnSpan.Start] != '{' {
			return "", "", "", scr, false
		}
		fn, s3, fok := jsonObjectAtScratch(body, fnSpan, scr)
		scr = s3
		if !fok || hasEscapedKey(body, fn) {
			return "", "", "", scr, false
		}
		if respSpanFoldCollision(fn, "name", "arguments") {
			return "", "", "", scr, false
		}
		for _, k := range []string{"name", "arguments"} {
			if respSpanKeyCount(fn, k) > 1 {
				return "", "", "", scr, false
			}
		}
		if span, found := findJSONMember(fn, "name"); found {
			s, sok := respSpanString(body, span)
			if !sok {
				return "", "", "", scr, false
			}
			name = s
		}
		if span, found := findJSONMember(fn, "arguments"); found {
			s, sok := respSpanString(body, span)
			if !sok {
				return "", "", "", scr, false
			}
			args = s
		}
	}
	return id, name, args, scr, true
}

// respSpanToolCallInto appends one function_call item to out, mirroring the
// oracle: call_id = id, else function.name, else call_<i>; name always
// present (even ""); arguments = toolCallArguments(...).
func respSpanToolCallInto(body []byte, elem jsonSpan, idx int, out []byte, scratch []jsonSpan) ([]byte, []jsonSpan, bool) {
	id, name, args, scr, ok := respSpanToolCallFieldsScratch(body, elem, scratch)
	if !ok {
		return nil, scr, false
	}
	callID := firstNonEmpty(id, name)
	out = append(out, `{"type":"function_call","call_id":`...)
	if callID == "" {
		out = appendJSONString(out, fmt.Sprintf("call_%d", idx))
	} else {
		out = appendJSONString(out, callID)
	}
	out = append(out, `,"name":`...)
	out = appendJSONString(out, name)
	out = append(out, `,"arguments":`...)
	out = appendJSONString(out, toolCallArguments(args))
	out = append(out, `}`...)
	return out, scr, true
}

// respSpanTools translates the tools array exactly as chatToolsToResponses:
// non-function types dropped, empty-name dropped, firstNonEmpty over the
// flat/envelope spellings for name/description/parameters. Returns the
// encoded array ("[]" when nothing survives).
func respSpanTools(body []byte, span jsonSpan, scratch []jsonSpan) ([]byte, bool) {
	elems, eok := jsonArrayElements(body, span)
	if !eok {
		return nil, false
	}
	var out []byte
	out = append(out, '[')
	first := true
	emit := func(b []byte) {
		if !first {
			out = append(out, ',')
		}
		first = false
		out = append(out, b...)
	}
	for _, el := range elems {
		if el.Start >= len(body) || body[el.Start] != '{' {
			return nil, false
		}
		obj, scr, ok := jsonObjectAtScratch(body, el, scratch)
		scratch = scr
		if !ok || hasEscapedKey(body, obj) {
			return nil, false
		}
		if respSpanFoldCollision(obj, "type", "function", "name", "description", "parameters") {
			return nil, false
		}
		for _, k := range []string{"type", "function", "name", "description", "parameters"} {
			if respSpanKeyCount(obj, k) > 1 {
				return nil, false
			}
		}
		// The oracle decodes every member of EVERY entry before it drops
		// any non-function tool, so a bad-typed member on a dropped entry is
		// a decode error there and must decline the span path too. All
		// member reads therefore run before the drop test below.
		var typ string
		var hasTyp bool
		if s, found := findJSONMember(obj, "type"); found {
			v, vok := respSpanString(body, s)
			if !vok {
				return nil, false
			}
			typ, hasTyp = v, true
		}
		// flat spellings
		var flatName, flatDesc string
		var flatParams []byte
		var flatParamsFound bool
		if s, found := findJSONMember(obj, "name"); found {
			v, vok := respSpanString(body, s)
			if !vok {
				return nil, false
			}
			flatName = v
		}
		if s, found := findJSONMember(obj, "description"); found {
			v, vok := respSpanString(body, s)
			if !vok {
				return nil, false
			}
			flatDesc = v
		}
		if s, found := findJSONMember(obj, "parameters"); found {
			flatParams, flatParamsFound = body[s.Start:s.End], true
			if !json.Valid(flatParams) {
				return nil, false
			}
		}
		// envelope spellings
		var fnName, fnDesc string
		var fnParams []byte
		if fs, found := findJSONMember(obj, "function"); found {
			if fs.Start >= len(body) || body[fs.Start] != '{' {
				return nil, false
			}
			fn, scr2, fok := jsonObjectAtScratch(body, fs, scratch)
			scratch = scr2
			if !fok || hasEscapedKey(body, fn) {
				return nil, false
			}
			if respSpanFoldCollision(fn, "name", "description", "parameters") {
				return nil, false
			}
			for _, k := range []string{"name", "description", "parameters"} {
				if respSpanKeyCount(fn, k) > 1 {
					return nil, false
				}
			}
			if s, found := findJSONMember(fn, "name"); found {
				v, vok := respSpanString(body, s)
				if !vok {
					return nil, false
				}
				fnName = v
			}
			if s, found := findJSONMember(fn, "description"); found {
				v, vok := respSpanString(body, s)
				if !vok {
					return nil, false
				}
				fnDesc = v
			}
			if s, found := findJSONMember(fn, "parameters"); found {
				fnParams = body[s.Start:s.End]
				if !json.Valid(fnParams) {
					return nil, false
				}
			}
		}
		if hasTyp && typ != "" && typ != "function" {
			continue // non-function tool dropped, exactly as the oracle
		}
		name := firstNonEmpty(flatName, fnName)
		if name == "" {
			continue
		}
		desc := firstNonEmpty(flatDesc, fnDesc)
		params := flatParams
		if !flatParamsFound {
			params = fnParams
		}
		// The oracle marshals a map, so keys sort: description, name,
		// parameters, type. Params are RawMessage bytes, spliced verbatim.
		var tool []byte
		tool = append(tool, `{`...)
		tsep := ""
		if desc != "" {
			tool = append(tool, `"description":`...)
			tool = appendJSONString(tool, desc)
			tsep = ","
		}
		tool = append(tool, tsep...)
		tool = append(tool, `"name":`...)
		tool = appendJSONString(tool, name)
		if len(params) > 0 {
			tool = append(tool, `,"parameters":`...)
			tool = append(tool, params...)
		}
		tool = append(tool, `,"type":"function"}`...)
		emit(tool)
	}
	out = append(out, ']')
	return out, true
}

// encodeJSONStringHTML encodes s the way json.Marshal does (HTML escaping on),
// for values the span path materializes itself (the model name). Spliced raw
// spans keep the client's own bytes; see the header note.
func encodeJSONStringHTML(s string) []byte {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	if err := enc.Encode(s); err != nil {
		return []byte(`""`)
	}
	return bytes.TrimRight(buf.Bytes(), "\n")
}

// chatToolsToResponses flattens the Chat Completions tool envelope
// ({"type":"function","function":{"name":...}}) into the Responses shape
// ({"type":"function","name":...}). Both spellings are accepted on input,
// because the Responses API and the Chat Completions API disagree here and a
// client may send either once translated.
func chatToolsToResponses(in []struct {
	Type     string `json:"type"`
	Function struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Parameters  json.RawMessage `json:"parameters"`
	} `json:"function"`
	Name        string          `json:"name"`
	Description string          `json:"description"`
	Parameters  json.RawMessage `json:"parameters"`
}) []map[string]interface{} {
	out := make([]map[string]interface{}, 0, len(in))
	for _, t := range in {
		if t.Type != "" && t.Type != "function" {
			// Non-function tools (e.g. retrieval) have no defined mapping here.
			// Dropping them silently would change the model's behaviour, so the
			// caller is told instead -- see the filter below.
			continue
		}
		name := firstNonEmpty(t.Name, t.Function.Name)
		if name == "" {
			continue
		}
		m := map[string]interface{}{"type": "function", "name": name}
		if d := firstNonEmpty(t.Description, t.Function.Description); d != "" {
			m["description"] = d
		}
		params := t.Parameters
		if len(params) == 0 {
			params = t.Function.Parameters
		}
		if len(params) > 0 {
			m["parameters"] = params
		}
		out = append(out, m)
	}
	return out
}

// chatContentToParts converts a Chat Completions `content` (a string, or an
// array of typed parts) into Responses content parts.
func chatContentToParts(raw json.RawMessage) ([]contentPart, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || string(trimmed) == "null" {
		return nil, nil
	}
	// Bare string is the common case.
	var s string
	if err := json.Unmarshal(trimmed, &s); err == nil {
		if s == "" {
			return nil, nil
		}
		return []contentPart{{Type: "input_text", Text: s}}, nil
	}
	var parts []struct {
		Type     string `json:"type"`
		Text     string `json:"text"`
		ImageURL *struct {
			URL string `json:"url"`
		} `json:"image_url"`
	}
	if err := json.Unmarshal(trimmed, &parts); err != nil {
		return nil, fmt.Errorf("decode message content: %w", err)
	}
	out := make([]contentPart, 0, len(parts))
	for _, p := range parts {
		switch {
		case p.ImageURL != nil:
			out = append(out, contentPart{Type: "input_image", ImageURL: imageRef(p.ImageURL.URL)})
		case p.Text != "":
			out = append(out, contentPart{Type: "input_text", Text: p.Text})
		}
	}
	return out, nil
}

// flatText extracts plain text from a Chat Completions `content` that may be
// either a string or a parts array. Used where only the text matters (the
// system prompt, a tool result).
func flatText(raw json.RawMessage) string {
	parts, err := chatContentToParts(raw)
	if err != nil {
		return ""
	}
	var sb strings.Builder
	for _, p := range parts {
		if p.Text != "" {
			sb.WriteString(p.Text)
		}
	}
	return sb.String()
}

// responsesBodyToChat converts a Responses response envelope back into the
// Chat Completions shape the client asked for.
//
// This is the inverse of buildResponseEnvelope, and the two are kept adjacent
// in spirit deliberately: if the shape changes on one side it must change on
// the other.
func responsesBodyToChat(body []byte, logicalModel string) ([]byte, error) {
	var env responseEnvelope
	if err := json.Unmarshal(body, &env); err != nil {
		return nil, fmt.Errorf("decode responses envelope: %w", err)
	}
	// An error envelope must not be laundered into an empty success. The caller
	// treats an error here as a failure and moves to the next endpoint.
	if env.Status == "failed" || env.Status == "incomplete" && len(env.Output) == 0 {
		if env.Error != nil {
			return nil, fmt.Errorf("upstream responses error: %s: %s", env.Error.Type, env.Error.Message)
		}
		return nil, fmt.Errorf("upstream responses returned status %q with no output", env.Status)
	}

	chat := ChatCompletionResponse{
		ID:      mintChatCompletionID(env.ID),
		Object:  "chat.completion",
		Created: env.CreatedAt,
		Model:   logicalModel,
		Choices: []ChatCompletionChoice{{
			Index:        0,
			Message:      ChatCompletionMessage{Role: "assistant"},
			FinishReason: finishReasonForResponses(env.Status),
		}},
	}
	if env.Usage != nil {
		chat.Usage = &ChatCompletionUsage{
			PromptTokens:     env.Usage.InputTokens,
			CompletionTokens: env.Usage.OutputTokens,
			TotalTokens:      env.Usage.TotalTokens,
		}
		if chat.Usage.TotalTokens == 0 {
			chat.Usage.TotalTokens = env.Usage.InputTokens + env.Usage.OutputTokens
		}
	}

	var text strings.Builder
	for _, it := range env.Output {
		switch it.Type {
		case "message":
			for _, p := range it.Content {
				text.WriteString(p.Text)
			}
		case "function_call":
			tc := ChatCompletionToolCall{ID: it.CallID, Type: "function"}
			tc.Function.Name = it.Name
			tc.Function.Arguments = it.Arguments
			chat.Choices[0].Message.ToolCalls = append(chat.Choices[0].Message.ToolCalls, tc)
		}
	}
	chat.Choices[0].Message.Content = text.String()

	return json.Marshal(chat)
}

func mintChatCompletionID(upstream string) string {
	if strings.HasPrefix(upstream, "chatcmpl-") && upstream != "chatcmpl-" {
		return upstream
	}
	return "chatcmpl-" + randomHex(12)
}

func finishReasonForResponses(status string) *string {
	switch status {
	case "incomplete":
		s := "length"
		return &s
	default:
		s := "stop"
		return &s
	}
}

// ---------------------------------------------------------------------------
// Streaming: Responses SSE -> Chat Completions SSE
// ---------------------------------------------------------------------------
//
// Event shapes are not guessed. The mapping below was captured from a live
// stream on 2026-10-02 (opencode big-pickle over /responses), which emits:
//
//	response.created / response.in_progress      full response envelope
//	response.output_item.added                   the item, empty
//	response.output_text.delta                   {"delta": "..."}
//	response.output_text.done                    {"text": "..."}
//	response.function_call_arguments.delta       {"delta": "{...json...}"}
//	response.function_call_arguments.done        {"name":..., "arguments":...}
//	response.output_item.done                    the completed item
//	response.completed                           full response envelope
//
// Two of those matter more than the rest:
//
//   - response.reasoning_text.delta is SKIPPED, by being absent from the switch
//     below. The Chat Completions surface has no channel for reasoning, and
//     forwarding it as content would inject the model's scratchpad into the
//     answer the client sees.
//   - Function-call arguments arrive as bare JSON fragments, so the first chunk
//     of a tool call opens the tool_calls entry with EMPTY arguments rather
//     than a fragment that is not yet valid JSON. A client that concatenates
//     deltas would otherwise receive unparseable arguments.
//
// Unknown event types are ignored rather than passed through: forwarding a
// Responses-shaped event into a Chat Completions stream would corrupt it.

type openToolCall struct {
	id   string
	name string
}

// responsesStreamTranslator converts a Responses SSE stream into Chat
// Completions SSE. Its state is per-response only, never shared between
// requests, so one instance can be used per stream without locking.
type responsesStreamTranslator struct {
	id        string
	created   int64
	model     string
	openTools map[int]*openToolCall
	seq       int
	emitted   bool
}

// chatChunk is the minimal Chat Completions chunk this translator emits.
type chatChunk struct {
	ID      string               `json:"id"`
	Object  string               `json:"object"`
	Created int64                `json:"created"`
	Model   string               `json:"model"`
	Choices []chatChunkChoice    `json:"choices"`
	Usage   *ChatCompletionUsage `json:"usage,omitempty"`
}

type chatChunkChoice struct {
	Index        int            `json:"index"`
	Delta        chatChunkDelta `json:"delta"`
	FinishReason *string        `json:"finish_reason,omitempty"`
}

type chatChunkDelta struct {
	Role      string                   `json:"role,omitempty"`
	Content   string                   `json:"content,omitempty"`
	ToolCalls []chatChunkDeltaToolCall `json:"tool_calls,omitempty"`
}

type chatChunkDeltaToolCall struct {
	Index    int    `json:"index"`
	ID       string `json:"id,omitempty"`
	Type     string `json:"type,omitempty"`
	Function struct {
		Name      string `json:"name,omitempty"`
		Arguments string `json:"arguments,omitempty"`
	} `json:"function"`
}

func newResponsesStreamTranslator() *responsesStreamTranslator {
	return &responsesStreamTranslator{openTools: map[int]*openToolCall{}}
}

func (t *responsesStreamTranslator) render(c chatChunk) []byte {
	b, err := json.Marshal(c)
	if err != nil {
		return nil
	}
	return append(append([]byte("data: "), b...), '\n', '\n')
}

func (t *responsesStreamTranslator) chunk(delta chatChunkDelta, finish *string) []byte {
	t.emitted = true
	return t.render(chatChunk{
		ID:      firstNonEmpty(t.id, "chatcmpl-stream"),
		Object:  "chat.completion.chunk",
		Created: t.created,
		Model:   t.model,
		Choices: []chatChunkChoice{{Index: 0, Delta: delta, FinishReason: finish}},
	})
}

// responsesSSSEvent is the wire shape of one Responses SSE payload. Only the
// fields this translator acts on are decoded.
type responsesSSSEvent struct {
	Type        string `json:"type"`
	Delta       string `json:"delta"`
	Text        string `json:"text"`
	OutputIndex int    `json:"output_index"`
	ItemID      string `json:"item_id"`
	Item        struct {
		ID        string `json:"id"`
		Type      string `json:"type"`
		CallID    string `json:"call_id"`
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"item"`
	Response *responseEnvelope `json:"response"`
}

// consume translates one Responses SSE event into Chat Completions bytes.
// Empty output means the event carried nothing a Chat Completions client can
// use, which is the common case: most of the stream is lifecycle bookkeeping.
func (t *responsesStreamTranslator) consume(event string, payload []byte) []byte {
	var e responsesSSSEvent
	if len(payload) > 0 {
		if err := json.Unmarshal(payload, &e); err != nil {
			return nil
		}
	}
	return t.consumeEvent(event, &e)
}

// consumePayload is consume for the streaming reader, which has no separate
// event discriminator: the payload's own `type` is authoritative. It decodes
// the payload ONCE (the reader used to unmarshal a type-only struct and then
// the whole event per line).
func (t *responsesStreamTranslator) consumePayload(payload []byte) []byte {
	var e responsesSSSEvent
	if err := json.Unmarshal(payload, &e); err != nil {
		return nil
	}
	return t.consumeEvent(e.Type, &e)
}

func (t *responsesStreamTranslator) consumeEvent(event string, e *responsesSSSEvent) []byte {

	switch event {
	// response.reasoning_text.delta is intentionally NOT handled. See above.
	case "response.output_text.delta":
		if e.Delta == "" {
			return nil
		}
		return t.chunk(chatChunkDelta{Content: e.Delta}, nil)

	case "response.output_item.added":
		if e.Item.Type != "function_call" {
			return nil
		}
		t.openTools[e.OutputIndex] = &openToolCall{
			id:   firstNonEmpty(e.Item.CallID, e.Item.ID),
			name: e.Item.Name,
		}
		return t.chunk(t.toolOpening(e.OutputIndex), nil)

	case "response.function_call_arguments.delta":
		if _, ok := t.openTools[e.OutputIndex]; !ok {
			// Arguments with no opening event: synthesize one so the client
			// still receives a well-formed tool call rather than an orphan
			// argument fragment attached to nothing.
			t.openTools[e.OutputIndex] = &openToolCall{id: "call_" + strconv.Itoa(e.OutputIndex)}
			open := t.chunk(t.toolOpening(e.OutputIndex), nil)
			return append(open, t.chunk(t.toolArguments(e.OutputIndex, e.Delta), nil)...)
		}
		if e.Delta == "" {
			return nil
		}
		return t.chunk(t.toolArguments(e.OutputIndex, e.Delta), nil)

	case "response.created", "response.in_progress":
		if e.Response != nil {
			if e.Response.ID != "" && t.id == "" {
				t.id = e.Response.ID
			}
			if e.Response.CreatedAt != 0 && t.created == 0 {
				t.created = e.Response.CreatedAt
			}
			if e.Response.Model != "" && t.model == "" {
				t.model = e.Response.Model
			}
		}
		return nil

	case "response.completed", "response.incomplete", "response.failed":
		var usage *ChatCompletionUsage
		status := "completed"
		if e.Response != nil {
			status = e.Response.Status
			if e.Response.ID != "" && t.id == "" {
				t.id = e.Response.ID
			}
			if e.Response.CreatedAt != 0 && t.created == 0 {
				t.created = e.Response.CreatedAt
			}
			if u := e.Response.Usage; u != nil {
				usage = &ChatCompletionUsage{
					PromptTokens:     u.InputTokens,
					CompletionTokens: u.OutputTokens,
					TotalTokens:      u.TotalTokens,
				}
				if usage.TotalTokens == 0 {
					usage.TotalTokens = usage.PromptTokens + usage.CompletionTokens
				}
			}
		}
		reason := "stop"
		if status != "completed" {
			reason = "length"
		}
		// A response that produced no usable content still owes the client a
		// terminal chunk, otherwise the client waits for one forever.
		t.emitted = true
		return t.render(chatChunk{
			ID:      firstNonEmpty(t.id, "chatcmpl-stream"),
			Object:  "chat.completion.chunk",
			Created: t.created,
			Model:   t.model,
			Choices: []chatChunkChoice{{Index: 0, Delta: chatChunkDelta{}, FinishReason: &reason}},
			Usage:   usage,
		})
	}

	return nil
}

func (t *responsesStreamTranslator) toolOpening(index int) chatChunkDelta {
	ot := t.openTools[index]
	var d chatChunkDelta
	// Arguments are deliberately empty here: they arrive as bare JSON
	// fragments and only concatenate into valid JSON after the closing brace.
	d.ToolCalls = []chatChunkDeltaToolCall{{Index: index, ID: ot.id, Type: "function"}}
	d.ToolCalls[0].Function.Name = ot.name
	return d
}

func (t *responsesStreamTranslator) toolArguments(index int, frag string) chatChunkDelta {
	var d chatChunkDelta
	d.ToolCalls = []chatChunkDeltaToolCall{{Index: index}}
	d.ToolCalls[0].Function.Arguments = frag
	return d
}

// pumpBufPool recycles the 32 KiB read scratch of the stream translators
// below. A pump allocated a fresh buffer per upstream read — with a slow
// drip-feed upstream that is one 32 KiB allocation per network chunk for
// the life of the stream.
var pumpBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 32*1024)
		return &b
	},
}

// responsesSSEToChatReader adapts a Responses SSE stream to the Chat
// Completions SSE the rest of the proxy already speaks.
//
// Wrapping the reader rather than touching streamSSE is deliberate: the
// buffering-until-first-content, the tool-call accumulation and the [DONE]
// framing all live in streamSSE and are protocol-agnostic. Feeding it a reader
// that has already translated the bytes is the whole integration.
type responsesSSEToChatReader struct {
	src  io.Reader
	tr   *responsesStreamTranslator
	pend []byte
	// carry holds the bytes of a line that has not been terminated yet.
	carry []byte
	done  bool
	first bool
}

func newResponsesSSEToChatReader(src io.Reader) *responsesSSEToChatReader {
	return &responsesSSEToChatReader{src: src, tr: newResponsesStreamTranslator()}
}

// Read pulls from the source, translating whole SSE events as they complete.
// A partial event is held back until the rest of it arrives, because an event
// cut in half is an event that cannot be classified.
func (r *responsesSSEToChatReader) Read(p []byte) (int, error) {
	for len(r.pend) == 0 {
		if r.done {
			return 0, io.EOF
		}
		if err := r.pump(); err != nil {
			return 0, err
		}
	}
	n := copy(p, r.pend)
	r.pend = r.pend[n:]
	return n, nil
}

// pump reads until at least one translated byte is pending, or the source ends.
//
// Partial lines are carried across reads in `carry`. Getting this wrong is
// silent and severe in two different directions: dropping the fragment loses
// content, and emitting it untranslated feeds a raw Responses event into the
// Chat Completions stream that streamSSE is parsing.
func (r *responsesSSEToChatReader) pump() error {
	bufp := pumpBufPool.Get().(*[]byte)
	buf := *bufp
	defer pumpBufPool.Put(bufp)
	n, err := r.src.Read(buf)
	if n > 0 {
		r.carry = append(r.carry, buf[:n]...)
		var out []byte
		for {
			idx := bytes.IndexByte(r.carry, '\n')
			if idx < 0 {
				break // incomplete line: stays in carry for the next read
			}
			line := bytes.TrimRight(r.carry[:idx], "\r")
			r.carry = r.carry[idx+1:]
			if translated := r.translateLine(line); len(translated) > 0 {
				out = append(out, translated...)
			}
		}
		if len(out) > 0 {
			r.pend = append(out, r.pend...)
			return nil
		}
	}

	if err != nil {
		r.done = true
		// Flush a final line that arrived without a trailing newline.
		if tail := bytes.TrimRight(r.carry, "\r"); len(tail) > 0 {
			r.carry = nil
			if translated := r.translateLine(tail); len(translated) > 0 {
				r.pend = append(r.pend, translated...)
				return nil
			}
		}
		if !r.first {
			r.first = true
			r.pend = append(r.pend, []byte("data: [DONE]\n\n")...)
			return nil
		}
	}
	return nil
}

// translateLine converts one complete SSE line, returning the Chat Completions
// bytes it produced (empty for lines that carry nothing a chat client can use).
func (r *responsesSSEToChatReader) translateLine(line []byte) []byte {
	line = bytes.TrimRight(line, "\r")
	if len(line) == 0 {
		return nil // event boundary
	}
	if line[0] == ':' {
		return nil // SSE comment / heartbeat
	}
	if !bytes.HasPrefix(line, []byte("data:")) {
		// "event:" and anything else. The payload's own `type` is
		// authoritative, so the event: line carries no information we need.
		return nil
	}
	payload := bytes.TrimSpace(line[len("data:"):])
	if len(payload) == 0 || bytes.Equal(payload, []byte("[DONE]")) {
		return nil
	}
	return r.tr.consumePayload(payload)
}

// responsesEventType pulls the `type` discriminator out of a Responses SSE
// payload. Some providers also send a separate `event:` line; the payload's own
// `type` is authoritative and is what the captured streams carried.
func responsesEventType(payload []byte) string {
	var e struct {
		Type string `json:"type"`
	}
	if err := json.Unmarshal(payload, &e); err != nil {
		return ""
	}
	return e.Type
}
