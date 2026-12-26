package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
)

// --- Pre-change oracle: verbatim copies of the original helpers ---
// (R68-era logic, before the R71 span fast path). These must produce
// byte-identical msgJSON/sysJSON/toolsJSON to ccPrepareEnvelope.

func ccOracleSystemBlocks(m ccClientMessage) []map[string]any {
	var blocks []map[string]any
	addBlock := func(text string, cacheControl any) {
		if text == "" && cacheControl == nil {
			return
		}
		blk := map[string]any{"type": "text", "text": text}
		if cacheControl != nil {
			blk["cache_control"] = cacheControl
		}
		blocks = append(blocks, blk)
	}
	if len(m.Content) == 0 {
		return blocks
	}
	var s string
	if err := json.Unmarshal(m.Content, &s); err == nil {
		if s != "" {
			addBlock(s, nil)
		}
		return blocks
	}
	var parts []map[string]any
	if err := json.Unmarshal(m.Content, &parts); err != nil {
		if string(m.Content) != "" {
			addBlock(string(m.Content), nil)
		}
		return blocks
	}
	for _, p := range parts {
		text, _ := p["text"].(string)
		if text == "" {
			if alt, _ := p["content"].(string); alt != "" {
				text = alt
			}
		}
		addBlock(text, p["cache_control"])
	}
	return blocks
}

func ccOracleReasoningFromContent(content json.RawMessage) string {
	var parts []map[string]any
	if err := json.Unmarshal(content, &parts); err != nil {
		return ""
	}
	for _, p := range parts {
		if t, _ := p["type"].(string); t == "reasoning" {
			if s, _ := p["text"].(string); s != "" {
				return s
			}
		}
	}
	return ""
}

func ccOracleUserContent(content json.RawMessage) []any {
	if len(content) == 0 {
		return []any{map[string]any{"type": "text", "text": ""}}
	}
	var s string
	if err := json.Unmarshal(content, &s); err == nil {
		return []any{map[string]any{"type": "text", "text": s}}
	}
	var parts []map[string]any
	if err := json.Unmarshal(content, &parts); err != nil {
		return []any{map[string]any{"type": "text", "text": ccOracleStringContent(content)}}
	}
	out := make([]any, 0, len(parts))
	for _, p := range parts {
		if p == nil {
			continue
		}
		if t, _ := p["type"].(string); t == "image_url" {
			url := ""
			if iu, ok := p["image_url"].(map[string]any); ok {
				url, _ = iu["url"].(string)
			}
			image := map[string]any{"type": "image", "image": url}
			if mt := ccDataURLMediaType(url); mt != "" {
				image["mimeType"] = mt
			}
			out = append(out, image)
			continue
		}
		out = append(out, p)
	}
	return out
}

func ccOracleAssistantContent(content json.RawMessage, hasReasoning bool) ([]any, bool) {
	if len(content) == 0 {
		return nil, false
	}
	var s string
	if err := json.Unmarshal(content, &s); err == nil {
		if s == "" {
			return nil, false
		}
		return []any{map[string]any{"type": "text", "text": s}}, true
	}
	var parts []map[string]any
	if err := json.Unmarshal(content, &parts); err != nil {
		return nil, false
	}
	out := make([]any, 0, len(parts))
	for _, p := range parts {
		if p == nil {
			continue
		}
		t, _ := p["type"].(string)
		if t == "text" {
			out = append(out, p)
		} else if t == "reasoning" && !hasReasoning {
			out = append(out, p)
		}
	}
	return out, true
}

func ccOracleToolOutputValue(content json.RawMessage) string {
	if len(content) == 0 {
		return ""
	}
	var s string
	if err := json.Unmarshal(content, &s); err == nil {
		return s
	}
	var parts []map[string]any
	if err := json.Unmarshal(content, &parts); err == nil {
		texts := make([]string, 0, len(parts))
		for _, p := range parts {
			if p != nil {
				if t, _ := p["type"].(string); t == "text" {
					if txt, _ := p["text"].(string); txt != "" {
						texts = append(texts, txt)
					}
				}
			}
		}
		return strings.Join(texts, "\n")
	}
	return string(content)
}

func ccOracleStringContent(content json.RawMessage) string {
	if len(content) == 0 {
		return ""
	}
	var s string
	if err := json.Unmarshal(content, &s); err == nil {
		return s
	}
	return string(content)
}

func ccOracleConvertMessage(m ccClientMessage, toolNameMap map[string]string) map[string]any {
	switch m.Role {
	case "user":
		return map[string]any{"role": "user", "content": ccOracleUserContent(m.Content)}
	case "assistant":
		reasoning := m.ReasoningContent
		if reasoning == "" {
			reasoning = m.Reasoning
		}
		if reasoning == "" {
			reasoning = m.ReasoningText
		}
		if reasoning == "" {
			reasoning = ccOracleReasoningFromContent(m.Content)
		}
		if reasoning == "" {
			reasoning = ccMissingReasoning
		}
		parts := []any{}
		parts = append(parts, map[string]any{"type": "reasoning", "text": reasoning})
		if content, ok := ccOracleAssistantContent(m.Content, true); ok {
			parts = append(parts, content...)
		}
		for _, tc := range m.ToolCalls {
			input := ccParseToolInput(tc.Function.Arguments)
			parts = append(parts, map[string]any{
				"type":       "tool-call",
				"toolCallId": tc.ID,
				"toolName":   tc.Function.Name,
				"input":      input,
			})
		}
		return map[string]any{"role": "assistant", "content": parts}
	case "tool":
		name := toolNameMap[m.ToolCallID]
		if name == "" {
			name = m.Name
		}
		return map[string]any{
			"role": "tool",
			"content": []any{map[string]any{
				"type":       "tool-result",
				"toolCallId": m.ToolCallID,
				"toolName":   name,
				"output":     map[string]any{"type": "text", "value": ccOracleToolOutputValue(m.Content)},
			}},
		}
	default:
		return map[string]any{"role": "user", "content": []any{map[string]any{"type": "text", "text": ccOracleStringContent(m.Content)}}}
	}
}

func ccOraclePrepare(clientBody []byte) (*ccEnvelopeParts, error) {
	var req ccClientRequest
	if err := json.Unmarshal(clientBody, &req); err != nil {
		return nil, fmt.Errorf("decode chat request: %w", err)
	}
	var systemBlocks []map[string]any
	var chatMessages []ccClientMessage
	for _, m := range req.Messages {
		if m.Role == "system" || m.Role == "developer" {
			systemBlocks = append(systemBlocks, ccOracleSystemBlocks(m)...)
			continue
		}
		chatMessages = append(chatMessages, m)
	}
	for i := 0; i < len(systemBlocks)-1; i++ {
		if text, _ := systemBlocks[i]["text"].(string); text != "" {
			systemBlocks[i]["text"] = text + "\n"
		}
	}
	toolNameMap := map[string]string{}
	for _, m := range chatMessages {
		if m.Role == "assistant" {
			for _, tc := range m.ToolCalls {
				if tc.ID != "" {
					toolNameMap[tc.ID] = tc.Function.Name
				}
			}
		}
	}
	ccMessages := make([]any, 0, len(chatMessages))
	for _, m := range chatMessages {
		ccMessages = append(ccMessages, ccOracleConvertMessage(m, toolNameMap))
	}
	hasCacheMarker := false
	for _, b := range systemBlocks {
		if _, ok := b["cache_control"]; ok {
			hasCacheMarker = true
			break
		}
	}
	if !hasCacheMarker {
		for _, m := range ccMessages {
			if msg, ok := m.(map[string]any); ok {
				if content, ok := msg["content"].([]any); ok {
					for _, p := range content {
						if part, ok := p.(map[string]any); ok {
							if _, ok := part["cache_control"]; ok {
								hasCacheMarker = true
							}
						}
					}
				}
			}
			if hasCacheMarker {
				break
			}
		}
	}
	if req.PromptCacheKey != "" && !hasCacheMarker && len(systemBlocks) > 0 {
		systemBlocks[len(systemBlocks)-1]["cache_control"] = map[string]any{"type": "ephemeral"}
	}
	parts := &ccEnvelopeParts{
		model:             req.Model,
		systemBlocks:      systemBlocks,
		ccMessages:        ccMessages,
		maxTokens:         ccMaxTokens(req.MaxTokens),
		temperature:       req.Temperature,
		reasoningEffort:   req.ReasoningEffort,
		thinking:          nonNullRawMessage(req.Thinking),
		tools:             ccConvertTools(req.Tools),
		toolChoice:        ccConvertToolChoice(req.ToolChoice),
		parallelToolCalls: req.ParallelToolCalls,
		promptCacheKey:    req.PromptCacheKey,
	}
	parts.msgJSON, _ = json.Marshal(ccMessages)
	if len(systemBlocks) > 0 {
		parts.sysJSON, _ = json.Marshal(systemBlocks)
	}
	if cleared, ok := parts.toolChoice.(bool); ok && !cleared {
		parts.toolsJSON = []byte("[]")
	} else if b, err := json.Marshal(parts.tools); err == nil {
		parts.toolsJSON = b
	} else {
		parts.toolsJSON = []byte("[]")
	}
	return parts, nil
}

func ccAssertParity(t *testing.T, name, body string) {
	t.Helper()
	got, err := ccPrepareEnvelope([]byte(body))
	if err != nil {
		t.Fatalf("%s: ccPrepareEnvelope: %v", name, err)
	}
	want, err := ccOraclePrepare([]byte(body))
	if err != nil {
		t.Fatalf("%s: oracle: %v", name, err)
	}
	if !bytes.Equal(got.msgJSON, want.msgJSON) {
		t.Fatalf("%s: msgJSON mismatch:\n got %s\nwant %s", name, got.msgJSON, want.msgJSON)
	}
	if !bytes.Equal(got.sysJSON, want.sysJSON) {
		t.Fatalf("%s: sysJSON mismatch:\n got %s\nwant %s", name, got.sysJSON, want.sysJSON)
	}
	if !bytes.Equal(got.toolsJSON, want.toolsJSON) {
		t.Fatalf("%s: toolsJSON mismatch:\n got %s\nwant %s", name, got.toolsJSON, want.toolsJSON)
	}
	if got.model != want.model || got.maxTokens != want.maxTokens || got.promptCacheKey != want.promptCacheKey {
		t.Fatalf("%s: scalars drift: got (%q,%d,%q) want (%q,%d,%q)", name, got.model, got.maxTokens, got.promptCacheKey, want.model, want.maxTokens, want.promptCacheKey)
	}
	if !bytes.Equal(got.thinking, want.thinking) {
		t.Fatalf("%s: thinking drift: got %s want %s", name, got.thinking, want.thinking)
	}
	// Session identity must match oracle trees via the lookup map. A
	// span-spliced parts (R74) carries no tree: derive through the fast
	// session inputs with the body's own model, exactly as assembly
	// would for that model.
	var sidGot string
	if got.fastSession != nil {
		sidGot = ccDeriveSessionIDFast(nil, ccTestAPIKey, got.model, got.fastSession)
	} else {
		params := map[string]any{"model": got.model, "messages": got.ccMessages}
		if len(got.systemBlocks) > 0 {
			params["system"] = got.systemBlocks
		}
		sidGot = ccSessionID(nil, ccTestAPIKey, params)
	}
	paramsW := map[string]any{"model": want.model, "messages": want.ccMessages}
	if len(want.systemBlocks) > 0 {
		paramsW["system"] = want.systemBlocks
	}
	sidWant := ccSessionID(nil, ccTestAPIKey, paramsW)
	if sidGot != sidWant {
		t.Fatalf("%s: session drift got %q want %q", name, sidGot, sidWant)
	}
	// Assembled envelope session must agree too.
	env, sidEnv, _ := ccAssembleEnvelope(got, "m", ccTestAPIKey, nil)
	if sidEnv != sidWant {
		// model differs ("m" vs body model) so only check non-empty here;
		// exact equality is covered above with matching model params.
		if sidEnv == "" {
			t.Fatalf("%s: assembled session empty", name)
		}
	}
	var envProbe struct {
		Params struct {
			Thinking json.RawMessage `json:"thinking"`
		} `json:"params"`
	}
	if err := json.Unmarshal(env, &envProbe); err != nil {
		t.Fatalf("%s: assembled envelope is not JSON: %v", name, err)
	}
	if !bytes.Equal(envProbe.Params.Thinking, got.thinking) {
		t.Fatalf("%s: envelope thinking = %s, want %s", name, envProbe.Params.Thinking, got.thinking)
	}
}

func TestCCSpanFastPathParity(t *testing.T) {
	cases := []struct{ name, body string }{
		{"plain user/assistant/tool", `{"model":"work","messages":[{"role":"system","content":"You are helpful."},{"role":"user","content":"hi there"},{"role":"assistant","content":"hello"},{"role":"user","content":"again"}],"max_tokens":100,"temperature":0.5}`},
		{"escaped plain strings decline", `{"model":"m","messages":[{"role":"user","content":"say \"hi\" now"},{"role":"user","content":"line\nbreak"},{"role":"user","content":"tab\there"}]}`},
		{"unicode escape", `{"model":"m","messages":[{"role":"user","content":"snowman ☃ and café"}]}`},
		{"empty and null content", `{"model":"m","messages":[{"role":"user","content":""},{"role":"assistant","content":""},{"role":"assistant","content":null},{},{"role":"user"}]}`},
		{"array text+image_url", `{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"look"},{"type":"image_url","image_url":{"url":"data:image/png;base64,AAA"}}]}]}`},
		{"array cache_control blocks", `{"model":"m","messages":[{"role":"system","content":[{"type":"text","text":"sys","cache_control":{"type":"ephemeral"}}]},{"role":"user","content":"hi"}]}`},
		{"reasoning_content spelling", `{"model":"m","messages":[{"role":"user","content":"q"},{"role":"assistant","reasoning_content":"think1","content":"ans"}]}`},
		{"reasoning spelling", `{"model":"m","messages":[{"role":"user","content":"q"},{"role":"assistant","reasoning":"think2","content":"ans"}]}`},
		{"reasoning_text spelling", `{"model":"m","messages":[{"role":"user","content":"q"},{"role":"assistant","reasoning_text":"think3","content":"ans"}]}`},
		{"reasoning precedence empty first", `{"model":"m","messages":[{"role":"user","content":"q"},{"role":"assistant","reasoning_content":"","reasoning":"think4","content":"ans"}]}`},
		{"missing reasoning placeholder", `{"model":"m","messages":[{"role":"user","content":"q"},{"role":"assistant","content":"ans"}]}`},
		{"reasoning part in array no field", `{"model":"m","messages":[{"role":"user","content":"q"},{"role":"assistant","content":[{"type":"reasoning","text":"think"},{"type":"text","text":"answer"}]}]}`},
		{"reasoning part + field no dup", `{"model":"m","messages":[{"role":"user","content":"q"},{"role":"assistant","reasoning_content":"think","content":[{"type":"reasoning","text":"think"},{"type":"text","text":"answer"}]}]}`},
		{"tool_calls + tool result", `{"model":"m","messages":[{"role":"user","content":"weather?"},{"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Paris\"}"}}]},{"role":"tool","tool_call_id":"call_1","name":"get_weather","content":"sunny"}]}`},
		{"tool array content", `{"model":"m","messages":[{"role":"assistant","tool_calls":[{"id":"c1","type":"function","function":{"name":"f","arguments":"{}"}}]},{"role":"tool","tool_call_id":"c1","content":[{"type":"text","text":"part1"},{"type":"text","text":"part2"}]}]}`},
		{"unknown role plain", `{"model":"m","messages":[{"role":"function","content":"legacy"}]}`},
		{"unknown role array", `{"model":"m","messages":[{"role":"function","content":[{"type":"text","text":"x"}]}]}`},
		{"developer system", `{"model":"m","messages":[{"role":"developer","content":"dev prompt"},{"role":"user","content":"hi"}]}`},
		{"multiple system newline join", `{"model":"m","messages":[{"role":"system","content":"one"},{"role":"system","content":"two"},{"role":"user","content":"hi"}]}`},
		{"prompt_cache_key marks last system", `{"model":"m","prompt_cache_key":"k1","messages":[{"role":"system","content":"sys"},{"role":"user","content":"hi"}]}`},
		{"prompt_cache_key with existing marker", `{"model":"m","prompt_cache_key":"k1","messages":[{"role":"system","content":[{"type":"text","text":"s","cache_control":{"type":"ephemeral"}}]},{"role":"user","content":"hi"}]}`},
		{"tools and tool_choice auto", `{"model":"m","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"f","description":"d","parameters":{"type":"object"}}}],"tool_choice":"auto"}`},
		{"tool_choice none clears", `{"model":"m","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"f"}}],"tool_choice":"none"}`},
		{"tool_choice required", `{"model":"m","messages":[{"role":"user","content":"hi"}],"tool_choice":"required"}`},
		{"tool_choice function obj", `{"model":"m","messages":[{"role":"user","content":"hi"}],"tool_choice":{"type":"function","function":{"name":"f"}}}`},
		{"bare tool shape", `{"model":"m","messages":[{"role":"user","content":"hi"}],"tools":[{"name":"f","description":"d","input_schema":{"type":"object"}}]}`},
		{"long plain strings", `{"model":"m","messages":[{"role":"user","content":"` + strings.Repeat("The quick brown fox. ", 200) + `"}]}`},
		{"numeric content user", `{"model":"m","messages":[{"role":"user","content":42}]}`},
		{"bool content assistant", `{"model":"m","messages":[{"role":"assistant","content":true}]}`},
		{"object content user", `{"model":"m","messages":[{"role":"user","content":{"a":1}}]}`},
		{"sparse message no role content", `{"model":"m","messages":[{}]}`},
		{"no messages", `{"model":"m"}`},
		{"null messages", `{"model":"m","messages":null}`},
		{"reasoning_effort + parallel", `{"model":"m","messages":[{"role":"user","content":"hi"}],"reasoning_effort":"high","parallel_tool_calls":true}`},
		{"thinking object", `{"model":"m","messages":[{"role":"user","content":"hi"}],"thinking":{"type":"enabled","budget_tokens":1024}}`},
		{"thinking null", `{"model":"m","messages":[{"role":"user","content":"hi"}],"thinking":null}`},
		{"explicit max_tokens zero", `{"model":"m","messages":[{"role":"user","content":"hi"}],"max_tokens":0}`},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) { ccAssertParity(t, c.name, c.body) })
	}
}

func TestCCSpanFastPathAcceptedPlain(t *testing.T) {
	body := `{"model":"work","messages":[{"role":"system","content":"sys"},{"role":"user","content":"hello world"},{"role":"assistant","content":"hi"}]}`
	if _, ok := ccPrepareEnvelopeFast([]byte(body)); !ok {
		t.Fatal("expected fast path to accept plain-string body")
	}
}

func TestCCSpanFastPathDeclinesArray(t *testing.T) {
	body := `{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"hi"}]}]}`
	if _, ok := ccPrepareEnvelopeFast([]byte(body)); ok {
		t.Fatal("expected fast path to decline array content (fallback)")
	}
	// Fallback output must still equal oracle.
	ccAssertParity(t, "declined-array", body)
}

func TestCCSpanDecodePlainString(t *testing.T) {
	good := []struct{ in, want string }{
		{`"hello"`, "hello"},
		{`""`, ""},
		{`"café ☃"`, "café ☃"},
	}
	for _, c := range good {
		s, ok := ccDecodePlainString(json.RawMessage(c.in))
		if !ok || s != c.want {
			t.Fatalf("ccDecodePlainString(%s) = %q,%v want %q,true", c.in, s, ok, c.want)
		}
	}
	bad := []string{`"a\nb"`, `"a\"b"`, `"a\\b"`, `42`, `null`, `["x"]`, `"unterminated`, ``, ` "spaced" `, "{\n}"}
	// Note: raw with invalid UTF-8 byte is covered via byte slice below.
	for _, in := range bad {
		if _, ok := ccDecodePlainString(json.RawMessage(in)); ok {
			t.Fatalf("ccDecodePlainString(%q) accepted, want decline", in)
		}
	}
	invalid := json.RawMessage([]byte{'"', 0xff, 0xfe, '"'})
	if _, ok := ccDecodePlainString(invalid); ok {
		t.Fatal("invalid UTF-8 accepted, want decline")
	}
	ctrl := json.RawMessage([]byte{'"', 'a', 0x01, 'b', '"'})
	if _, ok := ccDecodePlainString(ctrl); ok {
		t.Fatal("control byte accepted, want decline")
	}
}

// BenchmarkCCPreparePlainString isolates ccPrepareEnvelope on the
// plain-string 550KB fixture (largeChatBody): R71 fast path vs the
// whole-body decode it replaces.
func BenchmarkCCPreparePlainString(b *testing.B) {
	body := largeChatBody()
	if _, err := ccPrepareEnvelope(body); err != nil {
		b.Fatal(err)
	}
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := ccPrepareEnvelope(body); err != nil {
			b.Fatal(err)
		}
	}
}
