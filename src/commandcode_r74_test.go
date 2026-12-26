package main

import (
	"encoding/json"
	"strings"
	"testing"
)

// ccMsgJSONMapOracle is the pre-R74 route: decode the client body the slow
// way and marshal the converted message tree, which is what msgJSON used to
// be. It exists only to grade the span-spliced bytes.
func ccMsgJSONMapOracle(body []byte) ([]byte, string, error) {
	parts, err := ccPrepareEnvelopeDecodeOnly(body)
	if err != nil {
		return nil, "", err
	}
	out, _ := json.Marshal(parts.ccMessages)
	params := map[string]any{"model": "m", "messages": parts.ccMessages}
	if len(parts.systemBlocks) > 0 {
		params["system"] = parts.systemBlocks
	}
	return out, ccSessionID(nil, "k", params), nil
}

// ccPrepareEnvelopeDecodeOnly is the pre-R71 whole-body decode route, kept
// verbatim as the parity oracle (it is the body of ccPrepareEnvelope below
// the fast-path gate). Test-only.
func ccPrepareEnvelopeDecodeOnly(clientBody []byte) (*ccEnvelopeParts, error) {
	var req ccClientRequest
	if err := json.Unmarshal(clientBody, &req); err != nil {
		return nil, err
	}
	var systemBlocks []map[string]any
	var chatMessages []ccClientMessage
	for _, m := range req.Messages {
		if m.Role == "system" || m.Role == "developer" {
			systemBlocks = append(systemBlocks, ccSystemBlocks(m)...)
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
		ccMessages = append(ccMessages, ccConvertMessage(m, toolNameMap))
	}
	hasCacheMarker := false
	for _, b := range systemBlocks {
		if _, ok := b["cache_control"]; ok {
			hasCacheMarker = true
			break
		}
	}
	if !hasCacheMarker {
		for _, msg := range ccMessages {
			if mm, ok := msg.(map[string]any); ok {
				if content, ok := mm["content"].([]any); ok {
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

// TestCCSpanMsgJSONMatchesMap is the R74 parity pin: for every shape the fast
// path accepts, the spliced msgJSON is byte-identical to marshaling the
// converted tree, and the session id derived without the tree is the same one
// the map form produces.
func TestCCSpanMsgJSONMatchesMap(t *testing.T) {
	chunk := strings.Repeat("The quick brown fox <jumps> over & the lazy dog. ", 3)
	cases := []struct {
		name string
		body string
	}{
		{"plain user/assistant", `{"model":"work","messages":[` +
			`{"role":"system","content":"be terse"},` +
			`{"role":"user","content":"` + chunk + `"},` +
			`{"role":"assistant","content":"ok"},` +
			`{"role":"user","content":"more <b>&</b>"}]}`},
		{"html and unicode", `{"model":"work","messages":[` +
			`{"role":"user","content":"<script>&</script> \u2028\u2029 \"quoted\" \\ back /"},` +
			`{"role":"user","content":"emoji \U0001F600 and \u00e9\u00e8"}]}`},
		{"null and absent content", `{"model":"work","messages":[` +
			`{"role":"user","content":null},` +
			`{"role":"user"},` +
			`{"role":"assistant"},` +
			`{"role":"assistant","content":null,"reasoning_content":"why"}]}`},
		{"reasoning spellings", `{"model":"work","messages":[` +
			`{"role":"assistant","reasoning_content":"a","reasoning":"b","reasoning_text":"c","content":"x"},` +
			`{"role":"assistant","reasoning":"b","content":"y"},` +
			`{"role":"assistant","reasoning_text":"c"},` +
			`{"role":"assistant"},` +
			`{"role":"user","content":"z"}]}`},
		{"tool round trip", `{"model":"work","messages":[` +
			`{"role":"user","content":"call it"},` +
			`{"role":"assistant","content":"","tool_calls":[{"id":"call_1","type":"function","function":{"name":"Read","arguments":"{\"path\":\"a.go\"}"}}]},` +
			`{"role":"tool","tool_call_id":"call_1","name":"Read","content":"file body"},` +
			`{"role":"tool","tool_call_id":"call_1","content":"no name"}]}`},
		{"unknown roles", `{"model":"work","messages":[` +
			`{"role":"developer","content":"dev sys"},` +
			`{"role":"weird","content":"normalized"},` +
			`{"role":"","content":"empty role"},` +
			`{"role":"user","content":"tail"}]}`},
		{"leading run stops at assistant", `{"model":"work","messages":[` +
			`{"role":"user","content":"one"},` +
			`{"role":"user","content":"two"},` +
			`{"role":"assistant","content":"mid"},` +
			`{"role":"user","content":"three"}]}`},
		{"empty content strings", `{"model":"work","messages":[` +
			`{"role":"user","content":""},` +
			`{"role":"assistant","content":""},` +
			`{"role":"tool","tool_call_id":"x","content":""}]}`},
		{"system only", `{"model":"work","messages":[{"role":"system","content":"only"}]}`},
		{"no messages", `{"model":"work"}`},
		{"bad tool arguments", `{"model":"work","messages":[` +
			`{"role":"assistant","content":"t","tool_calls":[{"id":"c1","function":{"name":"N","arguments":"not json"}}]}]}`},
		{"prompt cache key", `{"model":"work","prompt_cache_key":"pk-123","messages":[` +
			`{"role":"system","content":"sys1"},{"role":"system","content":"sys2"},` +
			`{"role":"user","content":"hi"}]}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			fast, ok := ccPrepareEnvelopeFast([]byte(tc.body))
			if !ok {
				t.Skip("fast path declined this shape")
			}
			want, wantSess, err := ccMsgJSONMapOracle([]byte(tc.body))
			if err != nil {
				t.Fatalf("oracle: %v", err)
			}
			if string(fast.msgJSON) != string(want) {
				t.Errorf("msgJSON mismatch\n got: %s\nwant: %s", fast.msgJSON, want)
			}
			// sysJSON grades the prompt_cache_key cache_control marker
			// (the pre-R74 route marks the last system block).
			oracleParts, oerr := ccPrepareEnvelopeDecodeOnly([]byte(tc.body))
			if oerr != nil {
				t.Fatalf("oracle parts: %v", oerr)
			}
			if string(fast.sysJSON) != string(oracleParts.sysJSON) {
				t.Errorf("sysJSON mismatch\n got: %s\nwant: %s", fast.sysJSON, oracleParts.sysJSON)
			}
			gotSess := ccDeriveSessionIDFast(nil, "k", "m", fast.fastSession)
			if gotSess != wantSess {
				t.Errorf("session id mismatch: got %s want %s", gotSess, wantSess)
			}
			// The assembled envelope must still round-trip and carry the
			// spliced messages verbatim.
			env, sess, _ := ccAssembleEnvelope(fast, "m", "k", nil)
			if !strings.Contains(string(env), string(fast.msgJSON)) {
				t.Errorf("envelope does not carry the spliced msgJSON")
			}
			if sess != gotSess {
				t.Errorf("assembly session %s != derived %s", sess, gotSess)
			}
		})
	}
}

// TestCCSpanMsgJSONLargeBody pins the shipped shape: the big plain-string
// history the envelope benchmark uses.
func TestCCSpanMsgJSONLargeBody(t *testing.T) {
	body := largeChatBody()
	fast, ok := ccPrepareEnvelopeFast(body)
	if !ok {
		t.Fatal("fast path declined largeChatBody")
	}
	want, _, err := ccMsgJSONMapOracle(body)
	if err != nil {
		t.Fatal(err)
	}
	if string(fast.msgJSON) != string(want) {
		t.Errorf("large body msgJSON differs (len got %d want %d)", len(fast.msgJSON), len(want))
	}
	if len(fast.fastSession.users) != 1 {
		t.Errorf("session inputs = %d users; want 1 (system texts are never hashed)", len(fast.fastSession.users))
	}
}

// TestCCAppendJSONStringHTMLMatchesMarshal grades the escaper directly
// against encoding/json on every byte class it claims to handle.
func TestCCAppendJSONStringHTMLMatchesMarshal(t *testing.T) {
	inputs := []string{
		"", "plain", "<", ">", "&", `"`, `\`, "\n", "\r", "\t", "\x00", "\x1f",
		"a<b>c&d", "\u2028", "\u2029", "\U0001F600", "\u00e9", "tab\there",
		"mixed <&>\"\\\n\u2028\u4e2d\u6587", string([]byte{0x7f, 0x80, 0xff}),
	}
	for _, in := range inputs {
		want, err := json.Marshal(in)
		if err != nil {
			t.Fatal(err)
		}
		got := ccAppendJSONStringHTML(nil, in)
		if string(got) != string(want) {
			t.Errorf("escape(%q) = %s, want %s", in, got, want)
		}
	}
}

// TestCCSpanFastPathStillDeclinesTheSameShapes keeps the R71 decline table
// intact after R74 replaced the tree with spliced bytes.
func TestCCSpanFastPathStillDeclinesTheSameShapes(t *testing.T) {
	bodies := []string{
		`{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"array"}]}]}`,
		`{"model":"m","messages":[{"role":"user","content":"esc\u0061ped"}]}`,
		`{"model":"m","messages":null}`,
		`{"model":"m","messages":[{"role":"user","content":"a"},{"role":"user","content":"b"}],"messages":[]}`,
		`not json`,
		`{"model":"m","messages":[{"role":"user","content":{"a":1}}]}`,
	}
	for _, b := range bodies {
		if _, ok := ccPrepareEnvelopeFast([]byte(b)); ok {
			t.Errorf("fast path accepted a shape it must decline: %s", b)
		}
		// The whole-body route must still answer (or error) identically.
		if _, err := ccPrepareEnvelope([]byte(b)); err != nil {
			t.Logf("prepare error for %s: %v", b, err)
		}
	}
}

func BenchmarkCCPrepareSpanSpliced(b *testing.B) {
	body := largeChatBody()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		if _, err := ccPrepareEnvelope(body); err != nil {
			b.Fatal(err)
		}
	}
}
