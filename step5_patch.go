package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"strconv"
	"strings"
)

// Ad-hoc Step-5-Preview tool-call rescue for stepfun-ai/step-5-preview
// served by the NVIDIA NIM API (https://integrate.api.nvidia.com/v1).
//
// On vLLM/SGLang the model needs `--tool-call-parser step5` (which is
// the Qwen3-Coder XML grammar) plus `--reasoning-parser step5`; NVIDIA's
// hosted NIM does not run that pair reliably, so the raw XML the model
// emits leaks into message.content and the client never executes it:
//
//	<tool_call>
//	<function=example_function_name>
//	<parameter=example_parameter_1>
//	value_1
//	</parameter>
//	</function>
//	</tool_call>
//
// The gateway already has a generic Hermes scrubber for this shape, but
// it is wrong for Step-5 in four ways this patch fixes:
//
//  1. Reasoning: Step-5 always reasons first and its template opens a
//     <think> block. A <tool_call> written inside an unclosed <think>
//     block must END the reasoning and open the call (the SGLang/vLLM
//     step5 reasoning parser rule); the scrubber treats reasoning text
//     as prose and the call is lost. Likewise a literal <think> block
//     in content is reasoning: it is diverted to reasoning_content,
//     never emitted as answer text.
//  2. Typed arguments: every parameter value is text. vLLM's step5
//     parser coerces by the tool's declared schema (and so does
//     Qwen3-Coder upstream): "3" for an integer stays a string under
//     the scrubber and strict clients reject the call. This patch
//     coerces integer/number/boolean/object/array/null by schema.
//  3. Truncation: deep reasoning shares the output budget with the
//     call, so generation routinely stops mid-call (missing
//     </parameter>, </function> or </tool_call>). The scrubber only
//     rescues closed blocks and drops the tail silently; this patch
//     salvages a call whose function name and at least one complete
//     parameter (or a parameter closed by the next parameter/function
//     boundary) arrived before the stream ended.
//  4. Unescaped characters: a parameter value is code/HTML, so it can
//     contain '<', '>' and even vocabulary-looking text. A value ends
//     only at its own </parameter> (or the next <parameter= /
//     </function> / </tool_call> boundary); stray '<' inside a value
//     is value text, and a literal </parameter> inside a value is
//     indistinguishable from the closer -- as in vLLM -- so it ends
//     the value there.
//
// Delete the registry entry in modelPatches to retire this hotfix once
// NVIDIA serves parsed tool_calls for this model.
//
// Residual spurious tags: this model also emits orphan vocabulary
// (stray closers, a truncated opener at the token cap, an abandoned
// name-only stub) OUTSIDE any call. For this one model those fragments
// are never prose -- the vocabulary is its tool syntax, not English --
// so they are dropped, not restored: a stray closer reaching the
// client is broken markup, and restoring it is the leak. This cannot
// hurt prefix/context caching: caching keys on the REQUEST prompt the
// gateway forwards (unchanged), never on the response text it already
// rewrites (rescued calls, diverted thinking); the only history a
// later turn re-sends is the structured tool_calls this patch minted.

const (
	step5ToolCallOpen   = "<tool_call>"
	step5ToolCallClose  = "</tool_call>"
	step5FunctionOpen   = "<function="
	step5FunctionClose  = "</function>"
	step5ParameterOpen  = "<parameter="
	step5ParameterClose = "</parameter>"
	step5ThinkOpen      = "<think>"
	step5ThinkClose     = "</think>"
)

// step5ToolCallPatch rescues Step-5 XML tool calls. It implements
// ModelPatch plus SetToolSchemas, which hands it the client's tool
// definitions so arguments can be typed.
type step5ToolCallPatch struct {
	schemas *toolSchemaSet
}

func (p *step5ToolCallPatch) Matches(upstreamModel string) bool {
	return normalizePatchModel(upstreamModel) == "stepfun-ai/step-5-preview"
}

// SetToolSchemas records the schemas for later TransformCompletion
// calls. Streaming state carries its own copy (see BeginStream), so a
// concurrent non-streaming call cannot race a live stream.
func (p *step5ToolCallPatch) SetToolSchemas(s *toolSchemaSet) { p.schemas = s }

func (p *step5ToolCallPatch) BeginStream() PatchStreamState {
	return &step5StreamState{schemas: p.schemas}
}

// patchWithSchemas returns a patch primed with schemas for a
// TransformCompletion call. Patches that do not accept schemas are
// returned unchanged. The registry singles are shared, so the
// schema-carrying patches are copied, never mutated in place.
func patchWithSchemas(p ModelPatch, s *toolSchemaSet) ModelPatch {
	if sp, ok := p.(*step5ToolCallPatch); ok {
		cp := *sp
		cp.schemas = s
		return &cp
	}
	return p
}

// toolSchemaSet maps function name -> parameter name -> declared type
// ("integer", "number", "boolean", "object", "array", "string", ...).
type toolSchemaSet map[string]map[string]string

// toolDoc is one entry of a tools array: name plus its parameter
// properties, kept raw so schemaTypeName resolves each declared type.
type toolDoc struct {
	Function struct {
		Name       string `json:"name"`
		Parameters struct {
			Properties map[string]json.RawMessage `json:"properties"`
		} `json:"parameters"`
	} `json:"function"`
}

// toolSchemaSetFrom builds the schema set from a decoded tools array. It
// returns nil when no parameter carries a typed declaration, which is
// the signal the coercion path keeps strings.
func toolSchemaSetFrom(tools []toolDoc) *toolSchemaSet {
	out := make(toolSchemaSet, len(tools))
	any := false
	for _, t := range tools {
		name := t.Function.Name
		if name == "" {
			continue
		}
		props := make(map[string]string, len(t.Function.Parameters.Properties))
		for pname, pdef := range t.Function.Parameters.Properties {
			if typ := schemaTypeName(pdef); typ != "" {
				props[pname] = typ
				any = true
			}
		}
		out[name] = props
	}
	if !any {
		return nil
	}
	return &out
}

// parseToolSchemas extracts declared parameter types from a chat
// request body's tools array. It returns nil when the body carries no
// tools or does not parse; argument coercion then keeps strings.
func parseToolSchemas(body []byte) *toolSchemaSet {
	if !bytes.Contains(body, []byte(`"tools"`)) {
		return nil
	}
	var doc struct {
		Tools []toolDoc `json:"tools"`
	}
	if err := json.Unmarshal(body, &doc); err != nil {
		return nil
	}
	return toolSchemaSetFrom(doc.Tools)
}

// parseToolSchemasScanned is parseToolSchemas against a cached top-level
// scan: the tools member is located by span and resolved structurally
// without a decoder pass (schemaTypeNameSpan), instead of unmarshaling
// the tools bytes and re-unmarshaling every property raw. A request
// without a tools member answers nil without touching the conversation,
// and any shape the span walk declines -- malformed, a non-array tools,
// a non-string function name, or a schema the walk cannot judge --
// falls back to the whole-body parse, whose verdict is the oracle.
//
// The verdict is memoized on the scan (schemas/schemasDone): the fallback
// loops re-ask per attempt on the same original body, and the set never
// changes for a given scan. The memo is only consulted when the scan
// still describes body (ok, and the tools span in bounds); a scan built
// from other bytes answers through the fresh parse and never overwrites
// the memo, exactly like the span guard this replaces.
func parseToolSchemasScanned(body []byte, s *bodyScan) *toolSchemaSet {
	if s == nil || !s.ok {
		return parseToolSchemas(body)
	}
	span, found := findJSONMember(s.obj, "tools")
	if !found {
		if s.schemasDone {
			return s.schemas
		}
		s.schemasDone = true
		return nil
	}
	if span.Start < 0 || span.End > len(body) || span.Start >= span.End {
		return parseToolSchemas(body)
	}
	if s.schemasDone {
		return s.schemas
	}
	var set *toolSchemaSet
	if v, ok := toolSchemaSetFromSpan(body, span); ok {
		set = v
	} else {
		set = parseToolSchemas(body)
	}
	s.schemas, s.schemasDone = set, true
	return set
}

// toolSchemaSetFromSpan resolves a tools array span into the schema set
// structurally, mirroring toolSchemaSetFrom's verdicts over the decoded
// toolDoc slice: last duplicate wins at every member level, empty names
// are skipped, a tool with no typed property still appears (with an
// empty map), and the set is nil when no parameter carries a type. ok
// false means "decline": a non-array tools value, a non-object element,
// a non-string name, or a duplicate "function" member whose value the
// walk cannot look through -- the caller falls back to the decoder.
func toolSchemaSetFromSpan(body []byte, span jsonSpan) (*toolSchemaSet, bool) {
	if body[span.Start] != '[' {
		return nil, false
	}
	out := make(toolSchemaSet)
	any := false
	declined := false
	jsonArrayElementSpans(body, span, func(start, end int) bool {
		if start >= len(body) || body[start] != '{' {
			declined = true
			return false
		}
		var fnSpan jsonSpan
		var haveFn bool
		toolObj, tok := scanJSONObjectAt(body, start, nil)
		if !tok || toolObj.End+1 != end {
			declined = true
			return false
		}
		for _, sp := range toolObj.Spans {
			if spanKeyEq(sp.Key, "function") {
				fnSpan, haveFn = sp, true
			}
		}
		if !haveFn || fnSpan.Start >= len(body) || body[fnSpan.Start] != '{' {
			return true // no usable function object: skipped, as a nameless toolDoc
		}
		fnObj, fok := scanJSONObjectAt(body, fnSpan.Start, nil)
		if !fok || fnObj.End+1 != fnSpan.End {
			declined = true
			return false
		}
		var nameSpan, paramsSpan jsonSpan
		var haveName, haveParams bool
		for _, sp := range fnObj.Spans {
			switch {
			case spanKeyEq(sp.Key, "name"):
				nameSpan, haveName = sp, true
			case spanKeyEq(sp.Key, "parameters"):
				paramsSpan, haveParams = sp, true
			}
		}
		if !haveName {
			return true
		}
		name, nok := spanStringValue(body, nameSpan)
		if !nok {
			declined = true
			return false
		}
		if name == "" {
			return true
		}
		props := make(map[string]string)
		if haveParams && paramsSpan.Start < len(body) && body[paramsSpan.Start] == '{' {
			paramsObj, pok := scanJSONObjectAt(body, paramsSpan.Start, nil)
			if !pok || paramsObj.End+1 != paramsSpan.End {
				declined = true
				return false
			}
			var propsSpan jsonSpan
			var haveProps bool
			for _, sp := range paramsObj.Spans {
				if spanKeyEq(sp.Key, "properties") {
					propsSpan, haveProps = sp, true
				}
			}
			if haveProps && propsSpan.Start < len(body) && body[propsSpan.Start] == '{' {
				propsObj, ppok := scanJSONObjectAt(body, propsSpan.Start, nil)
				if !ppok || propsObj.End+1 != propsSpan.End {
					declined = true
					return false
				}
				for _, sp := range propsObj.Spans {
					if typ, tok := schemaTypeNameSpan(body, sp); tok && typ != "" {
						props[string(sp.Key)] = typ
						any = true
					} else if !tok {
						declined = true
						return false
					}
				}
			}
		}
		out[name] = props
		return true
	})
	if declined {
		return nil, false
	}
	if !any {
		return nil, true
	}
	return &out, true
}

// schemaTypeNameSpan is schemaTypeName against an already-scanned span:
// no decoder pass, no per-property re-unmarshal. ok false declines the
// whole resolution (the caller falls back to the decoder), which happens
// only on shapes the structural walk cannot judge: a nested member the
// object scan rejects, or a duplicated anyOf/oneOf/allOf/type member.
func schemaTypeNameSpan(body []byte, span jsonSpan) (string, bool) {
	if span.Start < 0 || span.Start >= len(body) {
		return "", false
	}
	return schemaTypeNameAt(body, span.Start, span.End)
}

func schemaTypeNameAt(body []byte, start, end int) (string, bool) {
	if start < 0 || end > len(body) || start >= end {
		return "", false
	}
	switch body[start] {
	case '"':
		s, ok := spanStringValue(body, jsonSpan{Start: start, End: end})
		if !ok {
			return "", false
		}
		return strings.ToLower(strings.TrimSpace(s)), true
	case '[':
		// Type array: first non-empty, non-"null" entry, string entries
		// only -- a non-string entry declines, as the decoder's []string
		// unmarshal would fail the whole property.
		var got string
		ok := true
		jsonArrayElementSpans(body, jsonSpan{Start: start, End: end}, func(es, ee int) bool {
			if got != "" {
				return false
			}
			s, sok := spanStringValue(body, jsonSpan{Start: es, End: ee})
			if !sok {
				ok = false
				return false
			}
			if t := strings.ToLower(strings.TrimSpace(s)); t != "" && t != "null" {
				got = t
			}
			return true
		})
		if !ok {
			return "", false
		}
		return got, true
	case '{':
		obj, ok := scanJSONObjectAt(body, start, nil)
		if !ok || obj.End+1 != end {
			return "", false
		}
		// Member precedence mirrors schemaTypeName: anyOf, oneOf, allOf,
		// then type, then $ref. A duplicated combinator or type member
		// declines (the decoder would have taken the last value's
		// elements; []RawMessage vs []string shape mismatches inside
		// those members are judged by the recursion's own declines).
		var typeSpan jsonSpan
		haveType := false
		for _, sp := range obj.Spans {
			switch {
			case spanKeyEq(sp.Key, "anyOf"), spanKeyEq(sp.Key, "oneOf"), spanKeyEq(sp.Key, "allOf"):
				if body[sp.Start] != '[' {
					return "", false
				}
				// Resolve in document order below; note the member.
			case spanKeyEq(sp.Key, "type"):
				typeSpan, haveType = sp, true
			}
		}
		for _, sp := range obj.Spans {
			if spanKeyEq(sp.Key, "anyOf") || spanKeyEq(sp.Key, "oneOf") || spanKeyEq(sp.Key, "allOf") {
				var got string
				inner := true
				jsonArrayElementSpans(body, sp, func(es, ee int) bool {
					if got != "" {
						return false
					}
					t, tok := schemaTypeNameAt(body, es, ee)
					if !tok {
						inner = false
						return false
					}
					got = t
					return true
				})
				if !inner {
					return "", false
				}
				if got != "" {
					return got, true
				}
			}
		}
		if haveType {
			if t, tok := schemaTypeNameAt(body, typeSpan.Start, typeSpan.End); tok && t != "null" && t != "" {
				return t, true
			} else if !tok {
				return "", false
			}
		}
		// $ref: any non-empty string ref resolves to "object", exactly as
		// the decoder's string field did; a non-string $ref made the
		// decoder fail the property, so it declines here too.
		for _, sp := range obj.Spans {
			if spanKeyEq(sp.Key, "$ref") {
				s, sok := spanStringValue(body, sp)
				if !sok {
					return "", false
				}
				if s != "" {
					return "object", true
				}
			}
		}
		return "", true
	}
	return "", true
}

// schemaTypeName resolves a whole property schema to its first
// non-null declared type: `"integer"` as a bare raw type, a type
// array `["integer","null"]`, or an object carrying type/anyOf/
// oneOf/allOf/$ref. It is handed the property object itself (as
// parseToolSchemas passes it), so anyOf members resolve here.
func schemaTypeName(raw json.RawMessage) string {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return ""
	}
	if raw[0] == '"' {
		var s string
		if err := json.Unmarshal(raw, &s); err == nil {
			return strings.ToLower(strings.TrimSpace(s))
		}
		return ""
	}
	if raw[0] == '[' {
		var arr []string
		if err := json.Unmarshal(raw, &arr); err == nil {
			for _, t := range arr {
				if t = strings.ToLower(strings.TrimSpace(t)); t != "" && t != "null" {
					return t
				}
			}
		}
		return ""
	}
	if raw[0] == '{' {
		var obj struct {
			AnyOf []json.RawMessage `json:"anyOf"`
			OneOf []json.RawMessage `json:"oneOf"`
			AllOf []json.RawMessage `json:"allOf"`
			Type  json.RawMessage   `json:"type"`
			Ref   string            `json:"$ref"`
		}
		if err := json.Unmarshal(raw, &obj); err != nil {
			return ""
		}
		for _, list := range [][]json.RawMessage{obj.AnyOf, obj.OneOf, obj.AllOf} {
			for _, sub := range list {
				if t := schemaTypeName(sub); t != "" {
					return t
				}
			}
		}
		if t := schemaTypeName(obj.Type); t != "null" && t != "" {
			return t
		}
		if obj.Ref != "" {
			// A $ref we cannot resolve: treat as object, matching
			// vLLM's Qwen3-Coder fallback for reference types.
			return "object"
		}
	}
	return ""
}

// coerceStep5Value converts one raw parameter text to the JSON value
// its declared schema type calls for. Unknown/missing types and failed
// conversions keep the string, exactly as vLLM degenerates.
func coerceStep5Value(text, typ string) any {
	trimmed := strings.TrimSpace(text)
	if strings.EqualFold(trimmed, "null") {
		return nil
	}
	switch strings.ToLower(strings.TrimSpace(typ)) {
	case "integer", "int", "uint", "uint64", "long", "short":
		if n, err := strconv.ParseInt(trimmed, 10, 64); err == nil {
			return n
		}
		if f, err := strconv.ParseFloat(trimmed, 64); err == nil && f == float64(int64(f)) {
			return int64(f)
		}
		return text
	case "number", "float", "double":
		if f, err := strconv.ParseFloat(trimmed, 64); err == nil {
			if f == float64(int64(f)) {
				return int64(f)
			}
			return f
		}
		return text
	case "boolean", "bool":
		switch strings.ToLower(trimmed) {
		case "true", "1":
			return true
		case "false", "0":
			return false
		}
		return text
	case "object", "array":
		if trimmed == "" {
			return text
		}
		var v any
		dec := json.NewDecoder(strings.NewReader(trimmed))
		dec.UseNumber()
		if err := dec.Decode(&v); err == nil {
			return normalizeJSONNumbers(v)
		}
		return text
	default:
		return text
	}
}

// normalizeJSONNumbers folds json.Number leaves into int64/float64 so
// re-marshalling does not emit Go's json.Number verbatim quirks.
func normalizeJSONNumbers(v any) any {
	switch t := v.(type) {
	case json.Number:
		if n, err := t.Int64(); err == nil {
			return n
		}
		if f, err := t.Float64(); err == nil {
			return f
		}
		return t.String()
	case []any:
		for i := range t {
			t[i] = normalizeJSONNumbers(t[i])
		}
		return t
	case map[string]any:
		for k := range t {
			t[k] = normalizeJSONNumbers(t[k])
		}
		return t
	default:
		return v
	}
}

// step5ArgsJSON encodes rescued parameters: typed by schema when a
// schema is known for the function, strings otherwise. A call with no
// parameters gets "{}" -- an empty arguments string is not valid.
func step5ArgsJSON(name string, params map[string]string, schemas *toolSchemaSet) string {
	if len(params) == 0 {
		return "{}"
	}
	out := make(map[string]any, len(params))
	var typed map[string]string
	if schemas != nil {
		typed = (*schemas)[name]
	}
	for k, v := range params {
		if t, ok := typed[k]; ok {
			out[k] = coerceStep5Value(v, t)
		} else {
			out[k] = v
		}
	}
	b, err := json.Marshal(out)
	if err != nil {
		return "{}"
	}
	return string(b)
}

// --- streaming state ---

type step5Mode int

const (
	step5Text step5Mode = iota
	step5Think
	step5Call
)

// step5FieldState holds one delta field's parse state. Content and
// reasoning are parsed independently, as in the generic scrubber: a
// fragment held in one must never be resolved by the other's text.
type step5FieldState struct {
	mode    step5Mode
	pending string // text not yet classified (a possible tag prefix)
	// Call accumulation (mode == step5Call):
	callBuf  strings.Builder // raw text inside <tool_call>..</tool_call>
	funcName string
	params   map[string]string
	curParam string // parameter currently collecting a value, "" outside one
	paramBuf strings.Builder
	inFunc   bool
}

type step5StreamState struct {
	schemas          *toolSchemaSet
	content          step5FieldState
	reasoning        step5FieldState
	reasoningContent step5FieldState
	nextID           int
}

func (s *step5StreamState) mint(name, args string) PatchToolCall {
	s.nextID++
	return PatchToolCall{
		ID:        fmt.Sprintf("call_step5_%d", s.nextID),
		Name:      name,
		Arguments: args,
	}
}

// feed consumes new text for one field and returns the text safe to
// emit for that field plus any calls it completed. Emitted text goes
// to the field's own channel: think text in content is diverted by the
// caller into reasoning.
func (f *step5FieldState) feed(text string, schemas *toolSchemaSet, mint func(name, args string) PatchToolCall) (emit, thinkEmit string, calls []PatchToolCall) {
	f.pending += text
	for {
		switch f.mode {
		case step5Text:
			i := strings.IndexByte(f.pending, '<')
			if i < 0 {
				emit += f.pending
				f.pending = ""
				return emit, thinkEmit, calls
			}
			rest := f.pending[i:]
			if tag, n, kind := step5TagAt(rest); kind == step5TagNone {
				if step5CouldStartTag(rest) {
					emit += f.pending[:i]
					f.pending = rest
					return emit, thinkEmit, calls
				}
				emit += f.pending[:i+1]
				f.pending = rest[1:]
				continue
			} else {
				emit += f.pending[:i]
				f.pending = rest[n:]
				switch kind {
				case step5TagThinkOpen:
					f.mode = step5Think
				case step5TagToolCallOpen:
					f.mode = step5Call
					f.resetCall()
					f.callBuf.WriteString(tag)
				default:
					// A stray opener-less function/parameter tag is held
					// back: opencode#13762 shows it arriving with its
					// wrapper missing, so treat it as a call start. A
					// stray vocabulary closer with nothing open is
					// debris for this model (its vocabulary is tool
					// syntax, never prose): dropped, not emitted.
					if kind == step5TagFunctionOpen || kind == step5TagParameterOpen {
						f.mode = step5Call
						f.resetCall()
						f.callBuf.WriteString(tag)
						f.absorbCallTag(tag, schemas, mint, &calls)
					}
				}
				continue
			}
		case step5Think:
			// </think> ends reasoning; <tool_call> inside an unclosed
			// think block ends reasoning AND opens the call.
			i := strings.Index(f.pending, "<")
			if i < 0 {
				thinkEmit += f.pending
				f.pending = ""
				return emit, thinkEmit, calls
			}
			rest := f.pending[i:]
			if strings.HasPrefix(rest, step5ThinkClose) {
				thinkEmit += f.pending[:i]
				f.pending = rest[len(step5ThinkClose):]
				f.mode = step5Text
				continue
			}
			if strings.HasPrefix(rest, step5ToolCallOpen) {
				thinkEmit += f.pending[:i]
				f.pending = rest[len(step5ToolCallOpen):]
				f.mode = step5Call
				f.resetCall()
				f.callBuf.WriteString(step5ToolCallOpen)
				continue
			}
			if len(rest) < len(step5ThinkClose) && (strings.HasPrefix(step5ThinkClose, rest) || strings.HasPrefix(step5ToolCallOpen, rest)) {
				thinkEmit += f.pending[:i]
				f.pending = rest
				return emit, thinkEmit, calls
			}
			if len(rest) < len(step5ToolCallOpen) && strings.HasPrefix(step5ToolCallOpen, rest) {
				thinkEmit += f.pending[:i]
				f.pending = rest
				return emit, thinkEmit, calls
			}
			thinkEmit += f.pending[:i+1]
			f.pending = rest[1:]
			continue
		case step5Call:
			emit2, calls2 := f.feedCall(schemas, mint)
			emit += emit2
			calls = append(calls, calls2...)
			if f.mode == step5Call {
				return emit, thinkEmit, calls
			}
			// The call ended; loop to classify what follows.
			continue
		}
	}
}

func (f *step5FieldState) resetCall() {
	f.callBuf.Reset()
	f.funcName = ""
	f.params = nil
	f.curParam = ""
	f.paramBuf.Reset()
	f.inFunc = false
}

type step5TagKind int

const (
	step5TagNone step5TagKind = iota
	step5TagThinkOpen
	step5TagToolCallOpen
	step5TagFunctionOpen
	step5TagParameterOpen
	step5TagOther // vocabulary tag needing re-emission verbatim
)

// step5TagAt reports whether s begins with a Step-5 vocabulary tag and,
// if so, the tag, its length, and its kind. Function/parameter openers
// carry `=name` and end at the next '>'.
func step5TagAt(s string) (tag string, n int, kind step5TagKind) {
	switch {
	case strings.HasPrefix(s, step5ThinkOpen):
		return step5ThinkOpen, len(step5ThinkOpen), step5TagThinkOpen
	case strings.HasPrefix(s, step5ToolCallOpen):
		return step5ToolCallOpen, len(step5ToolCallOpen), step5TagToolCallOpen
	case strings.HasPrefix(s, step5FunctionOpen):
		j := strings.IndexByte(s, '>')
		if j < 0 {
			return "", 0, step5TagNone
		}
		return s[:j+1], j + 1, step5TagFunctionOpen
	case strings.HasPrefix(s, step5ParameterOpen):
		j := strings.IndexByte(s, '>')
		if j < 0 {
			return "", 0, step5TagNone
		}
		return s[:j+1], j + 1, step5TagParameterOpen
	case strings.HasPrefix(s, step5ThinkClose), strings.HasPrefix(s, step5ToolCallClose),
		strings.HasPrefix(s, step5FunctionClose), strings.HasPrefix(s, step5ParameterClose):
		j := strings.IndexByte(s, '>')
		if j < 0 {
			return "", 0, step5TagNone
		}
		return s[:j+1], j + 1, step5TagOther
	}
	return "", 0, step5TagNone
}

var step5TagPrefixes = []string{
	step5ThinkOpen, step5ThinkClose, step5ToolCallOpen, step5ToolCallClose,
	step5FunctionOpen, step5FunctionClose, step5ParameterOpen, step5ParameterClose,
}

// step5TagPrefixBytes is the byte form of step5TagPrefixes, built once.
var step5TagPrefixBytes [][]byte

func init() {
	for _, p := range step5TagPrefixes {
		step5TagPrefixBytes = append(step5TagPrefixBytes, []byte(p))
	}
}

// step5IsVocabFragment reports whether text is a fragment of Step-5
// vocabulary: a prefix of a tag (beyond a bare "<", which is ordinary
// prose -- "2 < 3", a trailing "answer: 2 <"), a tag prefix with its
// '=' arrived ("<function=get_wea"), or a stray closer.
func step5IsVocabFragment(s string) bool {
	if len(s) < 2 || s[0] != '<' {
		return false
	}
	for _, p := range step5TagPrefixes {
		if strings.HasPrefix(p, s) || strings.HasPrefix(s, p) {
			return true
		}
	}
	if strings.HasPrefix(s, step5FunctionOpen) || strings.HasPrefix(s, step5ParameterOpen) {
		return !strings.Contains(s, ">")
	}
	return false
}

// step5CouldStartTag reports whether the trailing fragment s could
// still grow into a vocabulary tag, so it must be held back.
func step5CouldStartTag(s string) bool {
	for _, p := range step5TagPrefixes {
		if len(s) < len(p) && strings.HasPrefix(p, s) {
			return true
		}
	}
	// An opener whose '=' has arrived but whose '>' has not: the name
	// is still streaming in. Held until the tag completes.
	if strings.HasPrefix(s, step5FunctionOpen) || strings.HasPrefix(s, step5ParameterOpen) {
		return !strings.Contains(s, ">")
	}
	return false
}

// feedCall consumes text inside a <tool_call> block. It returns any
// prose that followed a completed call in the same delta and any calls
// completed here. Parameter values are collected verbatim: only the
// value's own closer, the next parameter opener, or a function/tool
// closer ends a value, so stray '<' in code/HTML survives.
func (f *step5FieldState) feedCall(schemas *toolSchemaSet, mint func(name, args string) PatchToolCall) (string, []PatchToolCall) {
	var calls []PatchToolCall
	for {
		if f.curParam != "" {
			// Inside a parameter value: scan for its terminators.
			s := f.pending
			end, termLen, term := step5ValueEnd(s)
			if term == "" {
				// No terminator yet: hold a trailing fragment that
				// could still become one, buffer the rest as value.
				hold := step5TrailingTagPrefixLen(s)
				f.paramBuf.WriteString(s[:len(s)-hold])
				f.pending = s[len(s)-hold:]
				return "", calls
			}
			f.paramBuf.WriteString(s[:end])
			f.finishParam()
			f.pending = s[end+termLen:]
			switch term {
			case step5ParameterClose:
				// Value closed; stay in the call.
			case step5ParameterOpen:
				// The next parameter's opener was consumed as the
				// terminator: reprocess it as an opener.
				if name, ok := step5TagAttrName(termTag(s, end)); ok {
					f.curParam = name
					f.paramBuf.Reset()
					f.ensureParams()
				}
			case step5FunctionClose:
				f.inFunc = false
			case step5ToolCallClose:
				if c, ok := f.completeCall(schemas, mint); ok {
					calls = append(calls, c)
				}
				f.mode = step5Text
				f.resetCall()
				return f.drainTextFollowingCall(schemas, mint, calls)
			}
			continue
		}
		// Between tags inside the call: find the next '<'.
		i := strings.IndexByte(f.pending, '<')
		if i < 0 {
			f.callBuf.WriteString(f.pending)
			f.pending = ""
			return "", calls
		}
		rest := f.pending[i:]
		tag, n, kind := step5TagAt(rest)
		if kind == step5TagNone {
			if step5CouldStartTag(rest) {
				f.callBuf.WriteString(f.pending[:i])
				f.pending = rest
				return "", calls
			}
			// Ordinary '<' inside the call (between tags): block text.
			f.callBuf.WriteString(f.pending[:i+1])
			f.pending = rest[1:]
			continue
		}
		f.callBuf.WriteString(f.pending[:i])
		f.pending = rest[n:]
		f.callBuf.WriteString(tag)
		switch kind {
		case step5TagFunctionOpen:
			if name, ok := step5TagAttrName(tag); ok && f.funcName == "" {
				f.funcName = name
			}
			f.inFunc = true
		case step5TagParameterOpen:
			if name, ok := step5TagAttrName(tag); ok {
				f.curParam = name
				f.paramBuf.Reset()
				f.ensureParams()
			}
		case step5TagToolCallOpen:
			// Nested opener: keep as block text (absorb does nothing);
			// the outer closer still ends the block.
		case step5TagOther:
			switch tag {
			case step5FunctionClose:
				f.inFunc = false
			case step5ToolCallClose:
				if c, ok := f.completeCall(schemas, mint); ok {
					calls = append(calls, c)
				}
				f.mode = step5Text
				f.resetCall()
				return f.drainTextFollowingCall(schemas, mint, calls)
			case step5ParameterClose:
				// Closer with no open value: block text.
			}
		case step5TagThinkOpen:
			// A think opener inside a call is block text.
		}
	}
}

// drainTextFollowingCall reclassifies text that arrived after a call
// closed in the same delta: it is ordinary prose (or a further call).
func (f *step5FieldState) drainTextFollowingCall(schemas *toolSchemaSet, mint func(name, args string) PatchToolCall, calls []PatchToolCall) (string, []PatchToolCall) {
	emit, _, more := f.feed("", schemas, mint)
	// feed("") with mode==text classifies f.pending.
	return emit, append(calls, more...)
}

func (f *step5FieldState) ensureParams() {
	if f.params == nil {
		f.params = make(map[string]string)
	}
}

func (f *step5FieldState) finishParam() {
	if f.curParam == "" {
		return
	}
	f.ensureParams()
	f.params[f.curParam] = trimStep5Value(f.paramBuf.String())
	f.curParam = ""
	f.paramBuf.Reset()
}

// completeCall mints the call if the block named a function. A block
// naming no function mints nothing; on the stream path its text is
// dropped when the block closes (this model's vocabulary is tool
// syntax, never prose -- see the file header). The completion path
// makes the same choice explicitly in step5ExtractText.
func (f *step5FieldState) completeCall(schemas *toolSchemaSet, mint func(name, args string) PatchToolCall) (PatchToolCall, bool) {
	if f.funcName == "" {
		return PatchToolCall{}, false
	}
	return mint(f.funcName, step5ArgsJSON(f.funcName, f.params, schemas)), true
}

// absorbCallTag handles a function/parameter opener found in text mode
// (wrapper missing): it records the name/parameter directly.
func (f *step5FieldState) absorbCallTag(tag string, schemas *toolSchemaSet, mint func(name, args string) PatchToolCall, calls *[]PatchToolCall) {
	if strings.HasPrefix(tag, step5FunctionOpen) {
		if name, ok := step5TagAttrName(tag); ok && f.funcName == "" {
			f.funcName = name
		}
		f.inFunc = true
		return
	}
	if strings.HasPrefix(tag, step5ParameterOpen) {
		if name, ok := step5TagAttrName(tag); ok {
			f.curParam = name
			f.paramBuf.Reset()
			f.ensureParams()
		}
	}
}

// step5ValueEnd finds the earliest terminator of a parameter value in
// s: its own closer, the next parameter opener, or a function/tool
// closer. It returns the byte index, the terminator length, and the
// terminator text ("" when none is present yet).
func step5ValueEnd(s string) (idx, length int, term string) {
	best := -1
	bestLen := 0
	bestTerm := ""
	for _, t := range []string{step5ParameterClose, step5ParameterOpen, step5FunctionClose, step5ToolCallClose} {
		if i := strings.Index(s, t); i >= 0 && (best < 0 || i < best) {
			best, bestTerm = i, t
			if t == step5ParameterOpen {
				j := strings.IndexByte(s[i:], '>')
				if j < 0 {
					continue
				}
				bestLen = j + 1
			} else {
				bestLen = len(t)
			}
		}
	}
	if best < 0 {
		return -1, 0, ""
	}
	return best, bestLen, bestTerm
}

// termTag returns the tag text at byte offset off in s (used to name
// the next parameter after a value ended at its opener).
func termTag(s string, off int) string {
	if off < 0 || off >= len(s) {
		return ""
	}
	j := strings.IndexByte(s[off:], '>')
	if j < 0 {
		return s[off:]
	}
	return s[:off+j+1][off:]
}

// step5TrailingTagPrefixLen returns the length of the longest suffix
// of s that is a proper prefix of a value terminator, so a terminator
// split across chunks is held back instead of consumed as value text.
func step5TrailingTagPrefixLen(s string) int {
	best := 0
	for _, t := range []string{step5ParameterClose, step5ParameterOpen, step5FunctionClose, step5ToolCallClose} {
		for k := 1; k < len(t) && k <= len(s); k++ {
			if strings.HasPrefix(t, s[len(s)-k:]) && k > best {
				best = k
			}
		}
	}
	return best
}

// trimStep5Value mirrors vLLM's parameter handling: exactly one
// leading and one trailing newline (the template's layout) come off;
// the rest is the value verbatim, inner newlines preserved.
func trimStep5Value(v string) string {
	v = strings.TrimPrefix(v, "\n")
	v = strings.TrimSuffix(v, "\n")
	return v
}

// step5TagAttrName reads the name from a <function=name> or
// <parameter=name> opener tag.
func step5TagAttrName(tag string) (string, bool) {
	i := strings.IndexByte(tag, '=')
	if i < 0 {
		return "", false
	}
	rest := tag[i+1:]
	j := strings.IndexByte(rest, '>')
	if j < 0 {
		return "", false
	}
	name := strings.Trim(strings.TrimSpace(rest[:j]), "\"'")
	return name, name != ""
}

// step5PayloadPossible reports whether a payload could contain Step-5
// vocabulary: a complete tag prefix, a split-tag fragment, or state held
// from an earlier chunk.
//
// One '<' sweep serves every prefix (the old gate re-scanned the whole
// payload once per prefix and rebuilt []byte(prefix) per check).
func step5PayloadPossible(payload []byte, held bool) bool {
	if held {
		return true
	}
	for from := 0; ; {
		i := bytes.IndexByte(payload[from:], '<')
		if i < 0 {
			return false
		}
		i += from
		if step5At(payload, i) {
			return true
		}
		from = i + 1
	}
}

func step5At(payload []byte, i int) bool {
	rest := payload[i:]
	for _, m := range step5TagPrefixBytes {
		if bytes.HasPrefix(rest, m) {
			return true
		}
	}
	frag := rest
	for j := 1; j < len(frag); j++ {
		if frag[j] == '"' || frag[j] == '\\' {
			frag = frag[:j]
			break
		}
	}
	for _, m := range step5TagPrefixBytes {
		if len(frag) < len(m) && bytes.HasPrefix(m, frag) {
			return true
		}
	}
	return false
}

// --- ModelPatch streaming surface ---

func (p *step5ToolCallPatch) TransformStreamChunk(st PatchStreamState, payload []byte) ([]byte, []PatchToolCall) {
	state, _ := st.(*step5StreamState)
	if state == nil {
		return payload, nil
	}
	held := state.content.pending != "" || state.content.mode != step5Text ||
		state.reasoning.pending != "" || state.reasoning.mode != step5Text ||
		state.reasoningContent.pending != "" || state.reasoningContent.mode != step5Text
	if !step5PayloadPossible(payload, held) {
		return payload, nil
	}
	delta, fields, ok := deltaFields(payload)
	if !ok {
		return p.transformStreamChunkDecode(state, payload)
	}
	textOf := func(name string) string {
		if span, found := fields[name]; found {
			s, _ := spanStringValue(payload, span)
			return s
		}
		return ""
	}
	content, reasoning, reasoningContent := textOf("content"), textOf("reasoning"), textOf("reasoning_content")

	emitContent, thinkFromContent, c1 := state.content.feed(content, state.schemas, state.mint)
	emitReasoning, thinkFromReasoning, c2 := state.reasoning.feed(reasoning, state.schemas, state.mint)
	emitRC, thinkFromRC, c3 := state.reasoningContent.feed(reasoningContent, state.schemas, state.mint)

	var calls []PatchToolCall
	calls = append(calls, c1...)
	calls = append(calls, c2...)
	calls = append(calls, c3...)

	// Think text diverted out of content/reasoning lands in
	// reasoning_content; the upstream's own reasoning fields keep
	// theirs. A field the upstream did not send stays absent unless
	// diverted text needs it.
	if emitContent == content && emitReasoning == reasoning && emitRC == reasoningContent &&
		thinkFromContent == "" && thinkFromReasoning == "" && thinkFromRC == "" && len(calls) == 0 {
		return payload, nil
	}
	mergedRC := emitRC + thinkFromContent + thinkFromReasoning + thinkFromRC
	var edits []jsonEdit
	var inserted [][]byte
	setField := func(name, emit string) {
		if span, found := fields[name]; found {
			if emit != textOf(name) {
				edits = append(edits, jsonEdit{Start: span.Start, End: span.End, Replacement: encodeJSONString(emit)})
			}
			return
		}
		if emit != "" {
			inserted = append(inserted, append([]byte(`"`+name+`":`), encodeJSONString(emit)...))
		}
	}
	setField("content", emitContent)
	setField("reasoning", emitReasoning)
	setField("reasoning_content", mergedRC)
	if len(inserted) > 0 {
		at, sep := jsonObjectInsertion(payload, delta)
		var repl []byte
		for i, member := range inserted {
			if i > 0 || sep == "," {
				repl = append(repl, ',')
			}
			repl = append(repl, member...)
		}
		edits = append(edits, jsonEdit{Start: at, End: at, Replacement: repl})
	}
	cleaned := applyJSONEdits(payload, edits)
	if len(calls) > 0 {
		log.Printf("[debug] step5 patch: extracted %d tool call(s) from markup", len(calls))
	}
	return cleaned, calls
}

// transformStreamChunkDecode is the map decode this replaced, kept for
// every payload shape the span walk declines.
func (p *step5ToolCallPatch) transformStreamChunkDecode(state *step5StreamState, payload []byte) ([]byte, []PatchToolCall) {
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
	content, _ := delta["content"].(string)
	reasoning, _ := delta["reasoning"].(string)
	reasoningContent, _ := delta["reasoning_content"].(string)

	emitContent, thinkFromContent, c1 := state.content.feed(content, state.schemas, state.mint)
	emitReasoning, thinkFromReasoning, c2 := state.reasoning.feed(reasoning, state.schemas, state.mint)
	emitRC, thinkFromRC, c3 := state.reasoningContent.feed(reasoningContent, state.schemas, state.mint)

	var calls []PatchToolCall
	calls = append(calls, c1...)
	calls = append(calls, c2...)
	calls = append(calls, c3...)

	// Think text diverted out of content/reasoning lands in
	// reasoning_content; the upstream's own reasoning fields keep
	// theirs. A field the upstream did not send stays absent unless
	// diverted text needs it.
	if emitContent == content && emitReasoning == reasoning && emitRC == reasoningContent &&
		thinkFromContent == "" && thinkFromReasoning == "" && thinkFromRC == "" && len(calls) == 0 {
		return payload, nil
	}
	if _, ok := delta["content"]; ok || emitContent != "" {
		delta["content"] = emitContent
	}
	if _, ok := delta["reasoning"]; ok || emitReasoning != "" {
		delta["reasoning"] = emitReasoning
	}
	mergedRC := emitRC + thinkFromContent + thinkFromReasoning + thinkFromRC
	if _, ok := delta["reasoning_content"]; ok || mergedRC != "" {
		delta["reasoning_content"] = mergedRC
	}
	cleaned, err := json.Marshal(doc)
	if err != nil {
		return payload, nil
	}
	if len(calls) > 0 {
		log.Printf("[debug] step5 patch: extracted %d tool call(s) from markup", len(calls))
	}
	return cleaned, calls
}

// FlushStream closes a stream. Text still held as a possible tag
// prefix is emitted to its field. Text held inside an unterminated
// <think> is reasoning and goes to reasoning_content. Text inside an
// unterminated call is salvaged: a function name plus at least one
// parameter (closed, or closed by end-of-stream) mints a call; a call
// with a name but no parameter mints "{}" only when it arrived via a
// full <tool_call> wrapper (a bare truncated wrapper with nothing
// after the function tag is a stub the model abandoned -- but the
// last parameter-less call in opencode#13762's shape is exactly a
// truncated wrapper, so salvage requires a parameter). A held
// fragment that never became a tag is emitted verbatim.
func (p *step5ToolCallPatch) FlushStream(st PatchStreamState) ([]byte, []PatchToolCall) {
	state, _ := st.(*step5StreamState)
	if state == nil {
		return nil, nil
	}
	delta := map[string]any{}
	var calls []PatchToolCall
	flush := func(f *step5FieldState, field string) {
		if f.mode == step5Call {
			if c, ok := state.salvageCall(f); ok {
				calls = append(calls, c)
			}
			f.resetCall()
			f.mode = step5Text
			f.pending = ""
			return
		}
		if f.pending == "" {
			return
		}
		text := f.pending
		f.pending = ""
		target := field
		if f.mode == step5Think {
			target = "reasoning_content"
			f.mode = step5Text
		} else if step5IsVocabFragment(text) {
			// A partial vocabulary tag held at end-of-stream
			// ("<function=get_wea", "<tool_ca"): the model ran out
			// of tokens mid-tag. Debris, never prose -- dropped.
			return
		}
		if cur, _ := delta[target].(string); cur != "" {
			delta[target] = cur + text
		} else {
			delta[target] = text
		}
	}
	flush(&state.content, "content")
	flush(&state.reasoning, "reasoning")
	flush(&state.reasoningContent, "reasoning_content")
	if len(delta) == 0 && len(calls) == 0 {
		return nil, nil
	}
	if len(delta) == 0 {
		return nil, calls
	}
	payload, err := json.Marshal(map[string]any{
		"choices": []any{map[string]any{"delta": delta}},
	})
	if err != nil {
		return nil, calls
	}
	return payload, calls
}

// salvageCall mints a call from an unterminated block at end of
// stream. The function name must be known and at least one parameter
// must have arrived (a parameter still collecting its value counts:
// its buffered text, with the held terminator prefix excluded, is the
// value). A name-only stub with no parameter is dropped: at a
// truncation boundary it is as likely an abandoned call as a real
// parameterless one, and executing invented arguments is worse than
// dropping the call (the generic parameterless rescue applies to
// CLOSED blocks, where the model finished the call).
func (s *step5StreamState) salvageCall(f *step5FieldState) (PatchToolCall, bool) {
	if f.funcName == "" {
		return PatchToolCall{}, false
	}
	params := make(map[string]string, len(f.params)+1)
	for k, v := range f.params {
		params[k] = v
	}
	if f.curParam != "" {
		hold := step5TrailingTagPrefixLen(f.pending)
		val := f.paramBuf.String()
		if hold < len(f.pending) {
			val += f.pending[:len(f.pending)-hold]
		}
		// The trailing newline the template puts before each closer
		// may not have arrived; trimStep5Value handles the one that did.
		params[f.curParam] = trimStep5Value(val)
	}
	if len(params) == 0 {
		return PatchToolCall{}, false
	}
	return s.mint(f.funcName, step5ArgsJSON(f.funcName, params, s.schemas)), true
}

// --- non-streaming completion ---

// TransformCompletion rewrites a complete chat-completions body:
// <think> blocks leave content for reasoning_content, and every
// <tool_call> block (closed, or truncated at end of body with a named
// function and a parameter) becomes a structured tool call. Stray
// vocabulary fragments outside any call (orphan closers, a truncated
// opener at the token cap, a nameless block) are dropped for this
// model -- its vocabulary is tool syntax, never prose. Ordinary text
// is preserved verbatim.
func (p *step5ToolCallPatch) TransformCompletion(body []byte) []byte {
	if !step5PayloadPossible(body, false) {
		return body
	}
	var doc map[string]any
	if err := json.Unmarshal(body, &doc); err != nil {
		return body
	}
	choices, _ := doc["choices"].([]any)
	changed := false
	nextID := 0
	for _, ch := range choices {
		choice, _ := ch.(map[string]any)
		if choice == nil {
			continue
		}
		msg, _ := choice["message"].(map[string]any)
		if msg == nil {
			continue
		}
		var calls []step5ParsedCall
		if text, _ := msg["content"].(string); text != "" {
			cleaned, diverted, extracted := step5ExtractText(text, p.schemas)
			if cleaned != text || diverted != "" {
				msg["content"] = cleaned
				if diverted != "" {
					cur, _ := msg["reasoning_content"].(string)
					msg["reasoning_content"] = cur + diverted
				}
				changed = true
			}
			calls = append(calls, extracted...)
		}
		for _, field := range []string{"reasoning_content", "reasoning"} {
			text, _ := msg[field].(string)
			if text == "" {
				continue
			}
			cleaned, _, extracted := step5ExtractText(text, p.schemas)
			if cleaned != text {
				msg[field] = cleaned
				changed = true
			}
			calls = append(calls, extracted...)
		}
		if len(calls) == 0 {
			continue
		}
		changed = true
		existing, _ := msg["tool_calls"].([]any)
		for _, c := range calls {
			nextID++
			id := fmt.Sprintf("call_step5_%d", nextID)
			existing = append(existing, map[string]any{
				"id":   id,
				"type": "function",
				"function": map[string]any{
					"name":      c.name,
					"arguments": step5ArgsJSON(c.name, c.params, p.schemas),
				},
			})
		}
		msg["tool_calls"] = existing
		if fr, _ := choice["finish_reason"].(string); fr == "stop" {
			choice["finish_reason"] = "tool_calls"
		}
	}
	if !changed {
		return body
	}
	out, err := json.Marshal(doc)
	if err != nil {
		return body
	}
	log.Printf("[debug] step5 patch: extracted tool call(s) from a completion")
	return out
}

type step5ParsedCall struct {
	name   string
	params map[string]string
}

// step5ExtractText scans one complete text field: <think>...</think>
// (or an unclosed <think> running to a <tool_call> or end) is diverted
// to reasoning; <tool_call> blocks become calls. Truncated blocks at
// end of text are salvaged under the same rule as the stream flush.
func step5ExtractText(text string, schemas *toolSchemaSet) (cleaned, diverted string, calls []step5ParsedCall) {
	var out, think strings.Builder
	s := text
	for {
		i := strings.IndexByte(s, '<')
		if i < 0 {
			out.WriteString(s)
			break
		}
		rest := s[i:]
		switch {
		case strings.HasPrefix(rest, step5ThinkOpen):
			out.WriteString(s[:i])
			body := rest[len(step5ThinkOpen):]
			if end := strings.Index(body, step5ThinkClose); end >= 0 {
				think.WriteString(body[:end])
				s = body[end+len(step5ThinkClose):]
				continue
			}
			// Unclosed think: runs to a <tool_call> or to the end.
			if tc := strings.Index(body, step5ToolCallOpen); tc >= 0 {
				think.WriteString(body[:tc])
				s = body[tc:]
				continue
			}
			think.WriteString(body)
			s = ""
			out.WriteString("")
			return out.String(), think.String(), calls
		case strings.HasPrefix(rest, step5ToolCallOpen):
			out.WriteString(s[:i])
			body := rest[len(step5ToolCallOpen):]
			if end := strings.Index(body, step5ToolCallClose); end >= 0 {
				inner := body[:end]
				if c, ok := parseStep5Block(inner, schemas); ok {
					calls = append(calls, c)
				}
				// A block naming no function parsed as nothing: for
				// this model its vocabulary is debris, dropped
				// (never restored into content).
				s = body[end+len(step5ToolCallClose):]
				continue
			}
			// Truncated at end of text: salvage a named call with a
			// parameter; anything else is this model's debris
			// (dropped, never restored -- see file header).
			if c, ok := parseStep5Block(body, schemas); ok && len(c.params) > 0 {
				calls = append(calls, c)
			}
			s = ""
			return out.String(), think.String(), calls
		case strings.HasPrefix(rest, step5FunctionOpen) || strings.HasPrefix(rest, step5ParameterOpen):
			// Wrapperless call (opencode#13762 shape): treat from the
			// opener to the next </tool_call> or end as the block.
			out.WriteString(s[:i])
			if end := strings.Index(rest, step5ToolCallClose); end >= 0 {
				inner := rest[:end]
				if c, ok := parseStep5Block(inner, schemas); ok {
					calls = append(calls, c)
				}
				s = rest[end+len(step5ToolCallClose):]
				continue
			}
			if c, ok := parseStep5Block(rest, schemas); ok && len(c.params) > 0 {
				calls = append(calls, c)
			}
			s = ""
			return out.String(), think.String(), calls
		default:
			// Ordinary '<' is prose. A stray vocabulary closer or a
			// truncated vocabulary opener is debris for this model:
			// dropped (prose before it survives). A partial prefix
			// ("<tool_ca" at end of text) is likewise debris; anything
			// else is kept verbatim. Note: break here exits only the
			// switch, so the fragment case advances s to end and
			// falls out of the loop.
			if _, n, kind := step5TagAt(rest); kind == step5TagOther {
				out.WriteString(s[:i])
				s = rest[n:]
				continue
			}
			if step5IsVocabFragment(rest) {
				out.WriteString(s[:i])
				s = ""
				break
			}
			out.WriteString(s[:i+1])
			s = rest[1:]
			continue
		}
	}
	return out.String(), think.String(), calls
}

// parseStep5Block parses the inside of one <tool_call> block (or a
// salvaged truncated tail): the function name from <function=name>,
// parameters from <parameter=name>value</parameter> with the same
// terminator rules as the streaming parser.
func parseStep5Block(inner string, schemas *toolSchemaSet) (step5ParsedCall, bool) {
	name := ""
	params := make(map[string]string)
	s := inner
	for {
		i := strings.IndexByte(s, '<')
		if i < 0 {
			break
		}
		rest := s[i:]
		switch {
		case strings.HasPrefix(rest, step5FunctionOpen):
			if n, ok := step5TagAttrName(rest[:step5TagEnd(rest)]); ok && name == "" {
				name = n
			}
			s = rest[step5TagEnd(rest):]
		case strings.HasPrefix(rest, step5ParameterOpen):
			tagEnd := step5TagEnd(rest)
			pname, ok := step5TagAttrName(rest[:tagEnd])
			if !ok {
				s = rest[tagEnd:]
				continue
			}
			valueText := rest[tagEnd:]
			end, termLen, term := step5ValueEnd(valueText)
			if term == "" {
				params[pname] = trimStep5Value(valueText)
				s = ""
			} else {
				params[pname] = trimStep5Value(valueText[:end])
				s = valueText[end+termLen:]
				if term == step5FunctionClose || term == step5ToolCallClose {
					s = ""
				}
			}
		default:
			j := strings.IndexByte(rest, '>')
			if j < 0 {
				s = ""
			} else {
				s = rest[j+1:]
			}
		}
		if s == "" {
			break
		}
	}
	if name == "" {
		return step5ParsedCall{}, false
	}
	return step5ParsedCall{name: name, params: params}, true
}

func step5TagEnd(s string) int {
	j := strings.IndexByte(s, '>')
	if j < 0 {
		return len(s)
	}
	return j + 1
}
