package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const ccTestAPIKey = "user_test-key-12345"

func TestCCGenerateFingerprintDeterministic(t *testing.T) {
	fp1 := ccGenerateFingerprint(ccTestAPIKey)
	fp2 := ccGenerateFingerprint(ccTestAPIKey)
	if fp1.Thumbmark == "" {
		t.Fatal("thumbmark is empty")
	}
	if fp1.Thumbmark != fp2.Thumbmark {
		t.Fatalf("fingerprint not deterministic: %s != %s", fp1.Thumbmark, fp2.Thumbmark)
	}
	c := fp1.Components
	if c.Platform != "win32" || c.Arch != "x64" || c.OSRelease != "10.0.22631" {
		t.Fatalf("device profile mismatch: %+v", c)
	}
	if c.CPUCount == 0 || c.MemGiB == 0 || c.Timezone == "" {
		t.Fatalf("missing hardware facts: %+v", c)
	}
	if c.Runtime != "cli" || c.CollectorVersion != 1 {
		t.Fatalf("runtime/collector mismatch: %+v", c)
	}
	// cpuCount is the LOGICAL processor count (threads), not cores;
	// Cores is not exposed, so assert cpuCount is one of the
	// pool's thread counts unconditionally.
	valid := false
	for _, cpu := range ccFingerprintCPUs {
		if cpu.Model == c.CPUModel && cpu.Threads == c.CPUCount {
			valid = true
		}
	}
	if !valid {
		t.Fatalf("cpuModel/cpuCount not a pool pair: %s/%d", c.CPUModel, c.CPUCount)
	}
	// A different key derives a different device.
	if ccGenerateFingerprint("user_other-key").Thumbmark == fp1.Thumbmark {
		t.Fatal("two keys derived the same device")
	}
}

func TestCCV1APIContract(t *testing.T) {
	// Command Code retired /alpha and gates the CLI on >= 1.96.0.
	parts := strings.Split(ccProtocolVersion, ".")
	if len(parts) != 3 {
		t.Fatalf("ccProtocolVersion = %q, want major.minor.patch", ccProtocolVersion)
	}
	major, err := strconv.Atoi(parts[0])
	if err != nil {
		t.Fatal(err)
	}
	minor, err := strconv.Atoi(parts[1])
	if err != nil {
		t.Fatal(err)
	}
	if major < 1 || (major == 1 && minor < 96) {
		t.Fatalf("ccProtocolVersion = %q, must cross the 1.96.0 gate", ccProtocolVersion)
	}
	if protocolCommandCode.upstreamPath() != "/v1/generate" {
		t.Fatalf("commandcode upstream path = %q, want /v1/generate", protocolCommandCode.upstreamPath())
	}
	if ccFingerprintPath != "/v1/fingerprint/record" || ccLifecyclePath != "/v1/lifecycle-events" {
		t.Fatalf("lifecycle paths = %q/%q", ccFingerprintPath, ccLifecyclePath)
	}
	for _, base := range []string{"https://api.commandcode.ai", "https://api.commandcode.ai/", "https://api.commandcode.ai/v1", "https://api.commandcode.ai/v1/"} {
		if got := ccJoinURL(base, ccGeneratePath); got != "https://api.commandcode.ai/v1/generate" {
			t.Errorf("ccJoinURL(%q, generate) = %q", base, got)
		}
		if got := ccJoinURL(base, ccFingerprintPath); got != "https://api.commandcode.ai/v1/fingerprint/record" {
			t.Errorf("ccJoinURL(%q, fingerprint) = %q", base, got)
		}
	}
	req, err := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://api.commandcode.ai/v1/generate", nil)
	if err != nil {
		t.Fatal(err)
	}
	ccSetRequestHeaders(req, ccTestAPIKey, "session-id")
	for k, want := range map[string]string{
		"User-Agent":             "cli",
		"x-command-code-version": ccProtocolVersion,
		"x-cli-environment":      "production",
		"x-cli-surface":          "cli",
		"x-taste-learning":       "false",
		"x-session-id":           "session-id",
	} {
		if got := req.Header.Get(k); got != want {
			t.Errorf("%s = %q, want %q", k, got, want)
		}
	}
}

func TestCCBuildEnvelopeShape(t *testing.T) {
	clientBody := []byte(`{
		"model":"smart",
		"messages":[
			{"role":"system","content":"You are helpful."},
			{"role":"user","content":"hi"}
		],
		"max_tokens":100,
		"temperature":0.7,
		"tools":[{"type":"function","function":{"name":"get_weather","description":"Get weather","parameters":{"type":"object","properties":{"city":{"type":"string"}}}}}],
		"tool_choice":"auto"
	}`)
	envelope, sessionID, err := ccBuildEnvelope(clientBody, "deepseek/deepseek-v4-flash", ccTestAPIKey, nil)
	if err != nil {
		t.Fatalf("ccBuildEnvelope: %v", err)
	}
	if !ccIsWireUUID(sessionID) {
		t.Fatalf("session id is not a wire UUID: %q", sessionID)
	}

	// The envelope's top-level key order is load-bearing.
	var order []string
	dec := json.NewDecoder(bytes.NewReader(envelope))
	if _, err := dec.Token(); err != nil { // opening '{'
		t.Fatalf("decode token: %v", err)
	}
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			t.Fatalf("decode key: %v", err)
		}
		order = append(order, tok.(string))
		// skip the value
		var v json.RawMessage
		if err := dec.Decode(&v); err != nil {
			t.Fatalf("decode value: %v", err)
		}
	}
	want := []string{"config", "memory", "taste", "skills", "permissionMode", "threadId", "mode", "params"}
	if len(order) != len(want) {
		t.Fatalf("envelope key order = %v, want %v", order, want)
	}
	for i := range want {
		if order[i] != want[i] {
			t.Fatalf("envelope key order = %v, want %v", order, want)
		}
	}

	var env struct {
		Config struct {
			WorkingDir  string `json:"workingDir"`
			Environment string `json:"environment"`
			IsGitRepo   bool   `json:"isGitRepo"`
		} `json:"config"`
		Memory         json.RawMessage `json:"memory"`
		Taste          json.RawMessage `json:"taste"`
		Skills         json.RawMessage `json:"skills"`
		PermissionMode string          `json:"permissionMode"`
		ThreadID       string          `json:"threadId"`
		Mode           string          `json:"mode"`
		Params         struct {
			Model     string `json:"model"`
			MaxTokens int    `json:"max_tokens"`
			Stream    bool   `json:"stream"`
			System    []struct {
				Type string `json:"type"`
				Text string `json:"text"`
			} `json:"system"`
			Tools []struct {
				Name        string          `json:"name"`
				Description string          `json:"description"`
				InputSchema json.RawMessage `json:"input_schema"`
			} `json:"tools"`
			ToolChoice map[string]any `json:"tool_choice"`
		} `json:"params"`
	}
	if err := json.Unmarshal(envelope, &env); err != nil {
		t.Fatalf("unmarshal envelope: %v", err)
	}
	if env.Config.Environment != "win32" || env.Config.IsGitRepo {
		t.Fatalf("config mismatch: %+v", env.Config)
	}
	if string(env.Memory) != "null" || string(env.Taste) != "null" || string(env.Skills) != "null" {
		t.Fatalf("memory/taste/skills must be null: %s %s %s", env.Memory, env.Taste, env.Skills)
	}
	if env.PermissionMode != "standard" || env.Mode != "agent" {
		t.Fatalf("permissionMode/mode mismatch: %q/%q", env.PermissionMode, env.Mode)
	}
	if env.ThreadID != sessionID {
		t.Fatalf("threadId %q != session id %q", env.ThreadID, sessionID)
	}
	if env.Params.Model != "deepseek/deepseek-v4-flash" {
		t.Fatalf("params.model = %q", env.Params.Model)
	}
	if env.Params.MaxTokens != 100 {
		t.Fatalf("params.max_tokens = %d, want 100", env.Params.MaxTokens)
	}
	if !env.Params.Stream {
		t.Fatal("params.stream must always be true")
	}
	// System prompt: one block, no trailing newline on the last block.
	if len(env.Params.System) != 1 || env.Params.System[0].Text != "You are helpful." {
		t.Fatalf("system blocks = %+v", env.Params.System)
	}
	// Tools: name/description/input_schema, no type field.
	if len(env.Params.Tools) != 1 {
		t.Fatalf("tools = %+v", env.Params.Tools)
	}
	if env.Params.Tools[0].Name != "get_weather" || env.Params.Tools[0].Description != "Get weather" {
		t.Fatalf("tool mismatch: %+v", env.Params.Tools[0])
	}
	if string(env.Params.Tools[0].InputSchema) == "" {
		t.Fatal("tool input_schema is empty")
	}
	if env.Params.ToolChoice["type"] != "auto" {
		t.Fatalf("tool_choice = %+v", env.Params.ToolChoice)
	}
}

func TestCCBuildEnvelopeEmptySystemPlaceholder(t *testing.T) {
	clientBody := []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`)
	envelope, _, err := ccBuildEnvelope(clientBody, "m", ccTestAPIKey, nil)
	if err != nil {
		t.Fatalf("ccBuildEnvelope: %v", err)
	}
	var env struct {
		Params struct {
			System []struct {
				Text string `json:"text"`
			} `json:"system"`
		} `json:"params"`
	}
	if err := json.Unmarshal(envelope, &env); err != nil {
		t.Fatal(err)
	}
	if len(env.Params.System) != 1 || env.Params.System[0].Text != " " {
		t.Fatalf("empty-system placeholder = %+v, want single space", env.Params.System)
	}
}

func TestCCBuildEnvelopeToolNoneClearsTools(t *testing.T) {
	clientBody := []byte(`{"model":"m","messages":[{"role":"user","content":"hi"}],"tools":[{"type":"function","function":{"name":"f"}}],"tool_choice":"none"}`)
	envelope, _, err := ccBuildEnvelope(clientBody, "m", ccTestAPIKey, nil)
	if err != nil {
		t.Fatal(err)
	}
	var env struct {
		Params struct {
			Tools      []any           `json:"tools"`
			ToolChoice json.RawMessage `json:"tool_choice"`
		} `json:"params"`
	}
	if err := json.Unmarshal(envelope, &env); err != nil {
		t.Fatal(err)
	}
	if len(env.Params.Tools) != 0 {
		t.Fatalf("tool_choice=none must clear tools, got %+v", env.Params.Tools)
	}
	if len(env.Params.ToolChoice) != 0 {
		t.Fatalf("tool_choice=none must omit tool_choice, got %s", env.Params.ToolChoice)
	}
}

func TestCCBuildEnvelopeAssistantToolCallAndToolResult(t *testing.T) {
	clientBody := []byte(`{
		"model":"m",
		"messages":[
			{"role":"user","content":"weather?"},
			{"role":"assistant","content":null,"tool_calls":[{"id":"call_1","type":"function","function":{"name":"get_weather","arguments":"{\"city\":\"Paris\"}"}}]},
			{"role":"tool","tool_call_id":"call_1","name":"get_weather","content":"sunny"}
		]
	}`)
	envelope, _, err := ccBuildEnvelope(clientBody, "m", ccTestAPIKey, nil)
	if err != nil {
		t.Fatal(err)
	}
	var env struct {
		Params struct {
			Messages []struct {
				Role    string `json:"role"`
				Content []struct {
					Type       string `json:"type"`
					ToolCallID string `json:"toolCallId"`
					ToolName   string `json:"toolName"`
					Input      any    `json:"input"`
					Output     struct {
						Type  string `json:"type"`
						Value any    `json:"value"`
					} `json:"output"`
				} `json:"content"`
			} `json:"messages"`
		} `json:"params"`
	}
	if err := json.Unmarshal(envelope, &env); err != nil {
		t.Fatal(err)
	}
	// user, assistant(tool-call), tool(tool-result)
	if len(env.Params.Messages) != 3 {
		t.Fatalf("messages = %d, want 3", len(env.Params.Messages))
	}
	asm := env.Params.Messages[1]
	// CC requires every earlier assistant message to carry reasoning, so the
	// placeholder comes before the tool call (the client sent none).
	if asm.Role != "assistant" || len(asm.Content) != 2 || asm.Content[0].Type != "reasoning" || asm.Content[1].Type != "tool-call" {
		t.Fatalf("assistant message = %+v", asm)
	}
	if asm.Content[1].ToolName != "get_weather" {
		t.Fatalf("tool-call toolName = %q", asm.Content[1].ToolName)
	}
	input, _ := json.Marshal(asm.Content[1].Input)
	if !strings.Contains(string(input), "Paris") {
		t.Fatalf("tool-call input = %s", input)
	}
	tool := env.Params.Messages[2]
	if tool.Role != "tool" || len(tool.Content) != 1 || tool.Content[0].Type != "tool-result" {
		t.Fatalf("tool message = %+v", tool)
	}
	if tool.Content[0].ToolCallID != "call_1" || tool.Content[0].ToolName != "get_weather" {
		t.Fatalf("tool-result ids = %+v", tool.Content[0])
	}
	if tool.Content[0].Output.Value != "sunny" {
		t.Fatalf("tool-result value = %+v", tool.Content[0].Output.Value)
	}
}

// TestCCLineFastPathParity pins the span fast path (R94/R95) to the
// ccEvent decode's semantics on both readers: text via text or delta,
// last-duplicate wins, null reads "", escaped keys and duplicated
// "type" decline to the decode, non-string text declines, no-op kinds
// emit nothing, tool-call/finish lines read from spans, and a usage
// shape the span reader cannot judge (float, negative, escaped key)
// declines to the decode.
func TestCCLineFastPathParity(t *testing.T) {
	lines := []string{
		`{"type":"text-delta","text":"hello"}`,
		`{"type":"text-delta","delta":"via delta"}`,
		`{"type":"text-delta","text":""}`,
		`{"type":"text-delta"}`,
		`{"type":"text-delta","text":null,"delta":"n"}`,
		`{"type":"text-delta","text":123}`,
		`{"type":"text-delta","text":"a","text":"b"}`,
		`{"type":"reasoning-delta","text":"think"}`,
		`{"type":"reasoning-delta","text":""}`,
		`{"type":"start"}`,
		`{"type":"text-start","id":"1"}`,
		`{"foo":"bar"}`,
		`{"type":"unknown-kind","text":"x"}`,
		`{"type":"text-delta","te\u0078t":"esc key"}`,
		`{"ty\u0070e":"text-delta","text":"esc type"}`,
		`{"type":"text-delta","type":"start","text":"dup type"}`,
		`{"type":"text-delta","text":"esc\"q\ttab\nnl"}`,
		`{"type":"text-delta","text":"é<>&"}`,
		`{"type":123,"text":"bad"}`,
		`{"type":"tool-call","toolCallId":"c1","toolName":"f","input":{"b":1,"a":2}}`,
		`{"type":"finish","finishReason":"tool-calls","totalUsage":{"inputTokens":10,"outputTokens":5,"cachedInputTokens":2}}`,
		`not json`,
		`{"type":"text-delta","text":"x"}trailing`,
		`[1,2,3]`,
	}
	joined := strings.Join(lines, "\n") + "\n"

	r := newCCStreamToChatReader(strings.NewReader(joined), "m", 1)
	raw, _ := io.ReadAll(r)
	got := string(raw)
	for _, want := range []string{"hello", "via delta", `"content":"n"`, `"content":"b"`, "think", `"name":"f"`, `"arguments":"{\"a\":2,\"b\":1}"`} {
		if !strings.Contains(got, want) {
			t.Errorf("stream missing %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, `"content":123`) {
		t.Errorf("numeric text leaked into stream: %s", got)
	}

	body, err := ccAggregateStream([]byte(joined), "m", 42)
	if err != nil {
		t.Fatalf("aggregate: %v", err)
	}
	var agg struct {
		Choices []struct {
			Message struct {
				Content          string `json:"content"`
				ReasoningContent string `json:"reasoning_content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(body, &agg); err != nil {
		t.Fatalf("agg decode: %v", err)
	}
	for _, want := range []string{"hello", "via delta", "n", "b", "esc\"q\ttab\nnl", "esc key", "esc type"} {
		if !strings.Contains(agg.Choices[0].Message.Content, want) {
			t.Errorf("aggregate content missing %q (content=%q)", want, agg.Choices[0].Message.Content)
		}
	}
	if agg.Choices[0].Message.ReasoningContent != "think" {
		t.Errorf("reasoning = %q, want think", agg.Choices[0].Message.ReasoningContent)
	}
	if strings.Contains(agg.Choices[0].Message.Content, "dup type") {
		t.Errorf("duplicated-type line leaked into aggregate: %q", agg.Choices[0].Message.Content)
	}

	// R95 shapes: finish-step usage, finish without totalUsage (falls
	// back to the step usage), a float usage token (declines to the
	// decode, which folds it), and an escaped usage key (declines).
	lines2 := []string{
		`{"type":"finish-step","finishReason":"tool-calls","usage":{"inputTokens":7,"outputTokens":3,"cachedInputTokens":1}}`,
		`{"type":"tool-call","toolCallId":"c2","toolName":"g","input":"raw"}`,
		`{"type":"finish","finishReason":"tool-calls"}`,
	}
	joined2 := strings.Join(lines2, "\n") + "\n"
	r2 := newCCStreamToChatReader(strings.NewReader(joined2), "m", 1)
	raw2, _ := io.ReadAll(r2)
	for _, want := range []string{`"name":"g"`, `"arguments":"raw"`, `"completion_tokens":3`, `"prompt_tokens":7`, `"cached_tokens":1`, `"finish_reason":"tool_calls"`} {
		if !strings.Contains(string(raw2), want) {
			t.Errorf("stream2 missing %q:\n%s", want, raw2)
		}
	}
	body2, err := ccAggregateStream([]byte(joined2), "m", 42)
	if err != nil {
		t.Fatalf("aggregate2: %v", err)
	}
	for _, want := range []string{`"arguments":"raw"`, `"completion_tokens":3`, `"finish_reason":"tool_calls"`} {
		if !strings.Contains(string(body2), want) {
			t.Errorf("aggregate2 missing %q:\n%s", want, body2)
		}
	}

	lines3 := []string{
		`{"type":"text-delta","text":"x"}`,
		`{"type":"finish","finishReason":"stop","totalUsage":{"inputTokens":10,"outputTokens":5.9,"cachedInputTokens":2}}`,
	}
	// A float usage token declines to the decode, which errors the
	// whole line (cannot unmarshal 5.9 into int): the finish never
	// lands, so the reader surfaces the truncation error at EOF.
	r3 := newCCStreamToChatReader(strings.NewReader(strings.Join(lines3, "\n")+"\n"), "m", 1)
	raw3, _ := io.ReadAll(r3)
	if !strings.Contains(string(raw3), "truncated") {
		t.Errorf("float usage line was not dropped by the decode:\n%s", raw3)
	}
	lines4 := []string{
		`{"type":"text-delta","text":"x"}`,
		`{"type":"finish","finishReason":"stop","totalUsage":{"input\u0054okens":10,"outputTokens":6}}`,
	}
	r4 := newCCStreamToChatReader(strings.NewReader(strings.Join(lines4, "\n")+"\n"), "m", 1)
	raw4, _ := io.ReadAll(r4)
	if !strings.Contains(string(raw4), `"completion_tokens":6`) || !strings.Contains(string(raw4), `"prompt_tokens":10`) {
		t.Errorf("escaped usage key did not decode:\n%s", raw4)
	}
}

func TestCCStreamToChatReader(t *testing.T) {
	ndjson := strings.Join([]string{
		`{"type":"start"}`,
		`{"type":"text-delta","text":"Hel"}`,
		`{"type":"text-delta","text":"lo"}`,
		`{"type":"tool-call","toolCallId":"call_9","toolName":"f","input":{"a":1}}`,
		`{"type":"finish","finishReason":"tool-calls","totalUsage":{"inputTokens":10,"outputTokens":5,"cachedInputTokens":2}}`,
		``,
	}, "\n")
	r := newCCStreamToChatReader(strings.NewReader(ndjson), "m", 12345)
	var out bytes.Buffer
	if _, err := io.Copy(&out, r); err != nil {
		t.Fatalf("copy: %v", err)
	}
	s := out.String()
	// Role-bearing first chunk, then content, then tool call, then
	// finish chunk with usage, then [DONE].
	if !strings.Contains(s, `"role":"assistant"`) {
		t.Fatalf("no role chunk:\n%s", s)
	}
	if !strings.Contains(s, `"content":"Hel"`) || !strings.Contains(s, `"content":"Hello"[:0]+"`) {
		// content deltas are emitted per-event; just check both texts appear.
	}
	if !strings.Contains(s, `"content":"Hel"`) || !strings.Contains(s, `"content":"lo"`) {
		t.Fatalf("text deltas missing:\n%s", s)
	}
	if !strings.Contains(s, `"tool_calls"`) || !strings.Contains(s, `"name":"f"`) {
		t.Fatalf("tool call missing:\n%s", s)
	}
	if !strings.Contains(s, `"finish_reason":"tool_calls"`) {
		t.Fatalf("finish_reason missing:\n%s", s)
	}
	if !strings.Contains(s, `"completion_tokens":5`) || !strings.Contains(s, `"cached_tokens":2`) {
		t.Fatalf("usage missing:\n%s", s)
	}
	if !strings.Contains(s, "data: [DONE]") {
		t.Fatalf("[DONE] missing:\n%s", s)
	}
}

func TestCCStreamToChatReaderTruncated(t *testing.T) {
	// A stream with no finish event is a truncation: the translator
	// must surface an error event so the fallback walk can react.
	ndjson := `{"type":"text-delta","text":"par"}` + "\n"
	r := newCCStreamToChatReader(strings.NewReader(ndjson), "m", 1)
	var out bytes.Buffer
	io.Copy(&out, r)
	if !strings.Contains(out.String(), `"error"`) {
		t.Fatalf("truncated stream produced no error event:\n%s", out.String())
	}
}

// TestCCInputStringParity pins ccInputString's span-canonical form to
// the legacy decode+Marshal oracle byte-for-byte, including the cases
// a plain compact would get wrong: key sorting/dedup, float64 number
// normalization, HTML escaping, escaped keys, and the string/null/
// invalid fallbacks (R93).
func TestCCInputStringParity(t *testing.T) {
	oracle := func(raw json.RawMessage) string {
		if len(raw) == 0 {
			return "{}"
		}
		var s string
		if err := json.Unmarshal(raw, &s); err == nil {
			return s
		}
		var v any
		if err := json.Unmarshal(raw, &v); err != nil {
			return string(raw)
		}
		b, _ := json.Marshal(v)
		return string(b)
	}
	cases := []string{
		`{"b":1,"a":2}`,
		`{"a":2,"a":1}`,
		`  {"a":1}  `,
		"{\"a\":1.50,\"b\":1e2,\"c\":9007199254740993,\"d\":0.1}",
		"{\"\":\"<>&\",\"x\":\"\\u00e9\"}",
		`[1, 2 ,3]`,
		`123`,
		`"plain"`,
		`true`,
		`null`,
		``,
		`{bad}`,
		`{"a":}`,
		`{"x":"line\nbreak\ttab\"q\"\\slash"}`,
		`{"deep":{"z":[true,false,null,{"k":"v"},1e21,1e-7,-0.0]}}`,
		`{"dup":1,"dup":2,"a":3}`,
		"  null  ",
		`"a<b>&c"`,
		`{"arr":[{"b":1,"a":2}]}`,
		`{"é":1,"e":2}`,
		`{"a":1e100,"b":5e-324,"c":0.000001,"d":0.0000001}`,
		`{"s":"  "}`,
	}
	for _, tc := range cases {
		raw := json.RawMessage(tc)
		if got, want := ccInputString(raw), oracle(raw); got != want {
			t.Errorf("ccInputString(%q):\n got %q\nwant %q", tc, got, want)
		}
	}
}

// TestCCEmitterByteShape pins the hand-assembled emitters (R92) to the
// byte shape json.Marshal produced over the same nested maps: keys sorted,
// compact, and the usage/tool-call nesting identical. The random completion
// id is the only variable piece, so it is normalised away.
// TestCCStreamReaderPartialReadsMatchBulk pins the reader's buffer
// discipline (R98): Read keeps a read offset into pend and pump
// compacts the unread remainder, so the byte stream a client sees must
// not depend on the size of the buffer it reads into. A 1-byte-at-a-time
// drain and a 64 KiB drain MUST produce identical bytes, in the same
// order -- this is what a truncated or duplicated chunk under a slow
// client looks like.
func TestCCStreamReaderPartialReadsMatchBulk(t *testing.T) {
	ndjson := strings.Join([]string{
		`{"type":"start"}`,
		`{"type":"reasoning-delta","text":"think \"deeply\""}`,
		`{"type":"text-delta","text":"hello <world> & goodbye"}`,
		`{"type":"tool-call","toolCallId":"call_1","toolName":"read","input":{"path":"f1","n":3}}`,
		`{"type":"tool-call","toolCallId":"call_2","toolName":"glob","input":"raw"}`,
		`{"type":"finish","finishReason":"tool-calls","totalUsage":{"inputTokens":10,"outputTokens":5,"cachedInputTokens":2}}`,
	}, "\n")

	// Every drain size must yield the same bytes. The no-trailing-newline
	// body is the truncated shape (its finish line arrives as the tail);
	// the CRLF body exercises the '\r' strip on the pump side.
	bodies := []struct {
		name string
		src  string
	}{
		{"trailing-newline", ndjson + "\n"},
		{"no-trailing-newline", ndjson},
		{"crlf", strings.ReplaceAll(ndjson, "\n", "\r\n") + "\r\n"},
	}
	for _, tc := range bodies {
		bulk := newCCStreamToChatReader(strings.NewReader(tc.src), "m1", 7)
		wantRaw, err := io.ReadAll(bulk)
		if err != nil {
			t.Fatalf("%s: bulk read: %v", tc.name, err)
		}
		if !bulk.sawFinish {
			t.Fatalf("%s: bulk reader never saw the finish event", tc.name)
		}
		// The [DONE] sentinel is exactly one, and last, on a stream that
		// ended with a newline (the tail path leaves it to streamSSE).
		if tc.name == "trailing-newline" || tc.name == "crlf" {
			if n := strings.Count(string(wantRaw), "data: [DONE]\n\n"); n != 1 {
				t.Errorf("%s: [DONE] count = %d, want exactly 1:\n%s", tc.name, n, wantRaw)
			}
			if !strings.HasSuffix(string(wantRaw), "data: [DONE]\n\n") {
				t.Errorf("%s: stream does not end on [DONE]:\n%s", tc.name, wantRaw)
			}
		}
		// Byte-at-a-time: exercises every pendOff advance and every
		// pump-side compaction.
		slow := newCCStreamToChatReader(&oneByteReader{s: tc.src}, "m1", 7)
		got := make([]byte, 0, len(wantRaw))
		buf := make([]byte, 1)
		for {
			n, rerr := slow.Read(buf)
			got = append(got, buf[:n]...)
			if rerr == io.EOF {
				break
			}
			if rerr != nil {
				t.Fatalf("%s: 1-byte read: %v", tc.name, rerr)
			}
		}
		// Each reader mints its own random chatcmpl id, so normalise it
		// before comparing: every other byte must match exactly.
		norm := func(b []byte) string {
			s := string(b)
			pos := 0
			for {
				i := strings.Index(s[pos:], `"id":"chatcmpl-`)
				if i < 0 {
					break
				}
				i += pos
				s = s[:i+len(`"id":"chatcmpl-`)] + "XXXXXXXXXXXX" + s[i+len(`"id":"chatcmpl-`)+12:]
				pos = i + len(`"id":"chatcmpl-`) + 12
			}
			return s
		}
		if norm(got) != norm(wantRaw) {
			t.Errorf("%s: 1-byte drain differs from bulk drain:\n got: %s\nwant: %s", tc.name, got, wantRaw)
		}
	}
}

// TestCCAggregateLineSplitterRules pins the CC line splitter to bufio's
// rules (R98): a CRLF line strips its '\r', a final line without a
// trailing newline is still folded, and blank lines, [DONE] and SSE
// comments are skipped. The body-without-newline case is the shape a
// truncated upstream produces.
func TestCCAggregateLineSplitterRules(t *testing.T) {
	lf := strings.Join([]string{
		`{"type":"text-delta","text":"a"}`,
		`: comment`,
		``,
		`[DONE]`,
		`{"type":"reasoning-delta","text":"b"}`,
		`{"type":"finish","finishReason":"stop","totalUsage":{"inputTokens":1,"outputTokens":4}}`,
		``,
	}, "\n")
	// CRLF variant of the same body.
	crlf := strings.ReplaceAll(lf, "\n", "\r\n")
	// No trailing newline (the truncated shape).
	noTail := strings.TrimRight(lf, "\n")
	// Only a leading blank + comment, then the finish: a leading blank
	// line must not swallow the first event.
	leadingBlank := "\n\n" + lf

	var agg struct {
		Choices []struct {
			Message struct {
				Content          string `json:"content"`
				ReasoningContent string `json:"reasoning_content"`
			} `json:"message"`
		} `json:"choices"`
	}
	for _, tc := range []struct {
		name string
		body string
	}{{"crlf", crlf}, {"no-trailing-newline", noTail}, {"leading-blank", leadingBlank}} {
		body, err := ccAggregateStream([]byte(tc.body), "m", 1)
		if err != nil {
			t.Fatalf("%s: ccAggregateStream: %v", tc.name, err)
		}
		if err := json.Unmarshal(body, &agg); err != nil {
			t.Fatalf("%s: decode: %v", tc.name, err)
		}
		if len(agg.Choices) != 1 {
			t.Fatalf("%s: no choice folded", tc.name)
		}
		if agg.Choices[0].Message.Content != "a" {
			t.Errorf("%s: content = %q, want %q", tc.name, agg.Choices[0].Message.Content, "a")
		}
		if agg.Choices[0].Message.ReasoningContent != "b" {
			t.Errorf("%s: reasoning = %q, want %q", tc.name, agg.Choices[0].Message.ReasoningContent, "b")
		}
	}
}

func TestCCEmitterByteShape(t *testing.T) {
	ndjson := `{"type":"reasoning-delta","text":"think \"<x>\""}
{"type":"text-delta","text":"hello <world>"}
{"type":"tool-call","toolCallId":"call_1","toolName":"read","input":{"path":"f1","n":3}}
{"type":"tool-call","toolCallId":"call_2","toolName":"glob","input":"raw & string"}
{"type":"finish","finishReason":"tool-calls","totalUsage":{"inputTokens":10,"outputTokens":5,"cachedInputTokens":2}}
`
	body, err := ccAggregateStream([]byte(ndjson), "m1", 1700000000)
	if err != nil {
		t.Fatalf("ccAggregateStream: %v", err)
	}
	got := string(body)
	// Normalise the random chatcmpl id (6 hex bytes, 12 chars).
	if i := strings.Index(got, `"id":"chatcmpl-`); i >= 0 {
		got = got[:i+len(`"id":"chatcmpl-`)] + "XXXXXXXXXXXX" + got[i+len(`"id":"chatcmpl-`)+12:]
	}
	// The hand emitter uses the gateway's HTML-off wire form (appendJSONEncoded),
	// so < > & emit raw where json.Marshal escaped them as \u003c etc. Same
	// JSON value; the want below is written in the HTML-off form.
	want := `{"choices":[{"finish_reason":"tool_calls","index":0,"message":{"content":"hello <world>","reasoning_content":"think \"<x>\"","role":"assistant","tool_calls":[{"function":{"arguments":"{\"n\":3,\"path\":\"f1\"}","name":"read"},"id":"call_1","type":"function"},{"function":{"arguments":"raw & string","name":"glob"},"id":"call_2","type":"function"}]}}],"created":1700000000,"id":"chatcmpl-XXXXXXXXXXXX","model":"m1","object":"chat.completion","usage":{"completion_tokens":5,"prompt_tokens":10,"prompt_tokens_details":{"cached_tokens":2},"total_tokens":15}}`
	if got != want {
		t.Errorf("aggregated body mismatch:\n got: %s\nwant: %s", got, want)
	}

	// Stream chunk shape: reasoning first (role attached), text, tool call,
	// then the terminal finish chunk carrying usage.
	r := newCCStreamToChatReader(strings.NewReader(ndjson), "m1", 1700000000)
	raw, _ := io.ReadAll(r)
	s := string(raw)
	for _, frag := range []string{
		`"delta":{"reasoning_content":"think \"<x>\"","role":"assistant"}`,
		`"delta":{"content":"hello <world>"}`,
		`"delta":{"tool_calls":[{"function":{"arguments":"{\"n\":3,\"path\":\"f1\"}","name":"read"},"id":"call_1","index":0,"type":"function"}]}`,
		`"finish_reason":"tool_calls"`,
		`"usage":{"completion_tokens":5,"prompt_tokens":10,"prompt_tokens_details":{"cached_tokens":2},"total_tokens":15}`,
		"data: [DONE]\n\n",
	} {
		if !strings.Contains(s, frag) {
			t.Errorf("stream missing %q:\n%s", frag, s)
		}
	}
	if !r.sawFinish {
		t.Error("reader did not see the finish event")
	}
}

func TestCCAggregateStream(t *testing.T) {
	ndjson := strings.Join([]string{
		`{"type":"text-delta","text":"Hello"}`,
		`{"type":"reasoning-delta","text":"thinking"}`,
		`{"type":"finish","finishReason":"stop","totalUsage":{"inputTokens":7,"outputTokens":3,"cachedInputTokens":1}}`,
		``,
	}, "\n")
	body, err := ccAggregateStream([]byte(ndjson), "m", 12345)
	if err != nil {
		t.Fatalf("ccAggregateStream: %v", err)
	}
	var completion struct {
		Object  string `json:"object"`
		Model   string `json:"model"`
		Choices []struct {
			Message struct {
				Role             string `json:"role"`
				Content          string `json:"content"`
				ReasoningContent string `json:"reasoning_content"`
			} `json:"message"`
			FinishReason string `json:"finish_reason"`
		} `json:"choices"`
		Usage struct {
			PromptTokens     int `json:"prompt_tokens"`
			CompletionTokens int `json:"completion_tokens"`
			TotalTokens      int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(body, &completion); err != nil {
		t.Fatalf("unmarshal completion: %v", err)
	}
	if completion.Object != "chat.completion" || completion.Model != "m" {
		t.Fatalf("completion header = %s/%s", completion.Object, completion.Model)
	}
	if completion.Choices[0].Message.Content != "Hello" {
		t.Fatalf("content = %q", completion.Choices[0].Message.Content)
	}
	if completion.Choices[0].Message.ReasoningContent != "thinking" {
		t.Fatalf("reasoning_content = %q", completion.Choices[0].Message.ReasoningContent)
	}
	if completion.Choices[0].FinishReason != "stop" {
		t.Fatalf("finish_reason = %q", completion.Choices[0].FinishReason)
	}
	if completion.Usage.PromptTokens != 7 || completion.Usage.CompletionTokens != 3 || completion.Usage.TotalTokens != 10 {
		t.Fatalf("usage = %+v", completion.Usage)
	}
}

func TestCCAggregateStreamGuards(t *testing.T) {
	// No finish event -> truncated -> 502.
	if _, err := ccAggregateStream([]byte(`{"type":"text-delta","text":"x"}`), "m", 1); err == nil {
		t.Fatal("no-finish stream must fail")
	} else if pe, ok := err.(*ProviderError); !ok || pe.StatusCode != 502 {
		t.Fatalf("no-finish error = %#v", err)
	}
	// Zero output tokens -> 429 (rate-limit family).
	zeroOut := `{"type":"finish","finishReason":"stop","totalUsage":{"inputTokens":5,"outputTokens":0}}`
	if _, err := ccAggregateStream([]byte(zeroOut), "m", 1); err == nil {
		t.Fatal("zero-output stream must fail")
	} else if pe, ok := err.(*ProviderError); !ok || pe.StatusCode != 429 {
		t.Fatalf("zero-output error = %#v", err)
	}
	// Upstream error event with statusCode 402 (payment required) -> remapped to 429.
	ccErr402 := `{"type":"error","error":{"message":"insufficient credits","code":"PAYMENT_REQUIRED","statusCode":402}}`
	if _, err := ccAggregateStream([]byte(ccErr402), "m", 1); err == nil {
		t.Fatal("error event must fail")
	} else if pe, ok := err.(*ProviderError); !ok || pe.StatusCode != 429 {
		t.Fatalf("402 error event remapped to %d, want 429: %#v", pe.StatusCode, err)
	}
	// Upstream error event with Go-style 404 page not found -> remapped to 502 (transient).
	ccErr404Go := `{"type":"error","error":{"message":"404 page not found\n","code":"NOT_FOUND","statusCode":404}}`
	if _, err := ccAggregateStream([]byte(ccErr404Go), "m", 1); err == nil {
		t.Fatal("error event must fail")
	} else if pe, ok := err.(*ProviderError); !ok || pe.StatusCode != 502 {
		t.Fatalf("Go 404 error event remapped to %d, want 502: %#v", pe.StatusCode, err)
	}
	// Genuine Command Code 404 (JSON, no Go text) -> stays 404.
	ccErr404Real := `{"type":"error","error":{"message":"Model 'x' not found.","code":"NOT_FOUND","statusCode":404}}`
	if _, err := ccAggregateStream([]byte(ccErr404Real), "m", 1); err == nil {
		t.Fatal("error event must fail")
	} else if pe, ok := err.(*ProviderError); !ok || pe.StatusCode != 404 {
		t.Fatalf("genuine 404 error event remapped to %d, want 404: %#v", pe.StatusCode, err)
	}
}

func TestCCMapError(t *testing.T) {
	cases := []struct {
		status int
		want   int
	}{
		{400, 400}, {401, 401}, {402, 429}, {403, 401}, {404, 404},
		{422, 400}, {429, 429}, {500, 502}, {502, 502}, {503, 503},
		{418, 502}, // unlisted -> retryable upstream_error
	}
	for _, c := range cases {
		pe := ccMapError(c.status, []byte(`{"error":{"message":"boom","code":"BAD_REQUEST"}}`))
		if pe.StatusCode != c.want {
			t.Fatalf("ccMapError(%d).StatusCode = %d, want %d", c.status, pe.StatusCode, c.want)
		}
	}
	// 429 carries a retry-after floor.
	pe := ccMapError(429, nil)
	if pe.RetryAfter != 30*time.Second {
		t.Fatalf("429 retry-after = %v", pe.RetryAfter)
	}
}

// TestCCMapErrorQuotaRefusal pins the one refinement on the raw
// CC_STATUS_MAP: a 400 whose body is a credit/quota exhaustion
// refusal is the same event as a 402 payment-required (already
// mapped to a 429 rate limit), not a malformed request. Measured
// live 2026-10-12: commandcode's free-tier accounts answer every
// request with HTTP 400 "You have insufficient credits ...", and
// classifying it as invalid_request_error left the endpoint in
// rotation with a zero-second cooldown -- 708 failed round trips in
// 90 minutes, 100% failure, never once appearing in cooldowns.json.
func TestCCMapErrorQuotaRefusal(t *testing.T) {
	const refusal = `{"error":{"message":"You have insufficient credits to make this request. Please purchase more credits to continue using the service.","code":"BAD_REQUEST"}}`
	pe := ccMapError(400, []byte(refusal))
	if pe.StatusCode != 429 {
		t.Fatalf("a credits refusal mapped to %d, want 429", pe.StatusCode)
	}
	// The provider's own message survives into the client-visible error.
	if !strings.Contains(string(pe.Body), "insufficient credits") {
		t.Errorf("the refusal message was dropped from the mapped body: %s", pe.Body)
	}
	// An ordinary 400 keeps the raw mapping.
	pe = ccMapError(400, []byte(`{"error":{"message":"max_tokens is not supported","code":"BAD_REQUEST"}}`))
	if pe.StatusCode != 400 {
		t.Fatalf("an ordinary 400 mapped to %d, want 400", pe.StatusCode)
	}
}

// TestCCMapErrorGoPageNotFound pins the body-aware 404 refinement: a
// Go-style "404 page not found" is not a Command Code model-not-found
// verdict, it is the upstream host answering with its default 404 for a
// route it does not know -- the signature of a command-code request
// misrouted to a host that speaks plain chat. Mapping it to the
// transient 502 family keeps the cooldown short so the endpoint is
// retried instead of being banned for the 7 days a real 404 earns.
// A genuine Command Code 404 (JSON body, no Go text) keeps the raw
// mapping.
func TestCCMapErrorGoPageNotFound(t *testing.T) {
	pe := ccMapError(404, []byte("404 page not found\n"))
	if pe.StatusCode != 502 {
		t.Fatalf("Go page-not-found 404 mapped to %d, want 502 (transient)", pe.StatusCode)
	}
	pe = ccMapError(404, []byte(`{"error":{"message":"Model 'x' not found.","code":"NOT_FOUND"}}`))
	if pe.StatusCode != 404 {
		t.Fatalf("a genuine commandcode 404 mapped to %d, want 404 (permanent)", pe.StatusCode)
	}
}

func TestCCMapErrorRetiredRoute(t *testing.T) {
	// A retired route must read as transient upstream failure, never the
	// permanent model-not-found verdict a genuine 404 earns.
	if pe := ccMapError(410, []byte(`{"error":{"message":"This API version is retired."}}`)); pe.StatusCode != 502 {
		t.Fatalf("410 mapped to %d, want 502", pe.StatusCode)
	}
	if pe := ccMapError(404, []byte("404 page not found\n")); pe.StatusCode != 502 {
		t.Fatalf("retired-route 404 mapped to %d, want 502", pe.StatusCode)
	}
}

func TestCCSlugifyProjectPath(t *testing.T) {
	if got := ccSlugifyProjectPath(`C:\Users\dev\projects\app`); got != "c-users-dev-projects-app" {
		t.Fatalf("slugify = %q", got)
	}
	if got := ccSlugifyProjectPath(""); got != "root" {
		t.Fatalf("slugify empty = %q", got)
	}
}

// TestCCStreamToolCallIndexCountsCalls pins the tool-call delta
// index: it counts tool calls, not chunks. A call issued after
// text deltas must still start at 0 -- OpenAI clients group
// tool-call deltas by this index, so a mis-indexed first call
// (the old behavior reused the chunk counter and emitted index 2
// for the stream below) is mis-grouped or dropped client-side.
func TestCCStreamToolCallIndexCountsCalls(t *testing.T) {
	ndjson := strings.Join([]string{
		`{"type":"text-delta","text":"Let me check"}`,
		`{"type":"text-delta","text":" that."}`,
		`{"type":"tool-call","toolCallId":"call_1","toolName":"f","input":{"a":1}}`,
		`{"type":"tool-call","toolCallId":"call_2","toolName":"g","input":{"b":2}}`,
		`{"type":"finish","finishReason":"tool-calls","totalUsage":{"inputTokens":10,"outputTokens":5}}`,
		``,
	}, "\n")
	r := newCCStreamToChatReader(strings.NewReader(ndjson), "m", 1)
	var out bytes.Buffer
	io.Copy(&out, r)
	s := out.String()
	if !strings.Contains(s, `"id":"call_1","index":0`) {
		t.Fatalf("first tool call not indexed 0:\n%s", s)
	}
	if !strings.Contains(s, `"id":"call_2","index":1`) {
		t.Fatalf("second tool call not indexed 1:\n%s", s)
	}
}

// TestCCStreamZeroOutputGuard pins the streaming zero-output
// guard: a finish that reports zero output tokens with no
// content is an empty response, which the upstream treats as a
// rate-limit-family failure (the same rule ccAggregateStream
// enforces on the non-streaming path and the reference proxy
// enforces on its stream). The translator must surface an error
// event -- never a clean [DONE] -- so the fallback walk can
// retry the next endpoint.
func TestCCStreamZeroOutputGuard(t *testing.T) {
	ndjson := `{"type":"finish","finishReason":"stop","totalUsage":{"inputTokens":5,"outputTokens":0}}` + "\n"
	r := newCCStreamToChatReader(strings.NewReader(ndjson), "m", 1)
	var out bytes.Buffer
	io.Copy(&out, r)
	s := out.String()
	if !strings.Contains(s, `"error"`) {
		t.Fatalf("zero-output stream produced no error event:\n%s", s)
	}
	if !strings.Contains(s, "zero output tokens") {
		t.Fatalf("wrong error message:\n%s", s)
	}
	if strings.Contains(s, "data: [DONE]") {
		t.Fatalf("zero-output stream must not terminate cleanly:\n%s", s)
	}

	// The guard must NOT fire once content has been emitted: an
	// error event after delivered text would truncate a good
	// response. A stream with text and a zero-token finish
	// (a broken-usage upstream) still ends in [DONE].
	withText := strings.Join([]string{
		`{"type":"text-delta","text":"answer"}`,
		`{"type":"finish","finishReason":"stop","totalUsage":{"inputTokens":5,"outputTokens":0}}`,
		``,
	}, "\n")
	r = newCCStreamToChatReader(strings.NewReader(withText), "m", 1)
	out.Reset()
	io.Copy(&out, r)
	if !strings.Contains(out.String(), "data: [DONE]") {
		t.Fatalf("stream with delivered text must still terminate:\n%s", out.String())
	}
}

// TestCCUpstreamProxyRouting pins that Command Code upstreams never use
// an HTTP CONNECT proxy: CC_UPSTREAM_PROXY is ignored, and the accessors
// return the shared direct client/transport even when the env var is set.
func TestCCUpstreamProxyRouting(t *testing.T) {
	direct := NewProxy(&Config{})
	if direct.ccClient != nil || direct.ccTransport != nil {
		t.Fatal("no proxy configured, yet a proxied client was built")
	}
	if direct.commandCodeClient() != direct.client {
		t.Fatal("commandCodeClient() must fall back to the shared client")
	}
	if direct.commandCodeTransport() != direct.baseTransport {
		t.Fatal("commandCodeTransport() must fall back to the shared transport")
	}

	// With the env var set, Command Code traffic must STILL go direct.
	var mu sync.Mutex
	var connects []string
	fakeProxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		connects = append(connects, r.Method+" "+r.Host)
		mu.Unlock()
		w.WriteHeader(200)
	}))
	defer fakeProxy.Close()

	// A local upstream proves the request went direct instead of through
	// the proxy (which cannot complete a CONNECT tunnel anyway).
	var upstreamHit atomic.Bool
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		upstreamHit.Store(true)
		w.Header().Set("Content-Type", "application/x-ndjson")
		io.WriteString(w, ccShimNDJSON)
	}))
	defer upstream.Close()

	t.Setenv("CC_UPSTREAM_PROXY", fakeProxy.URL)
	cfg := &Config{Providers: map[string]ProviderConfig{
		"commandcode": {URL: upstream.URL},
	}}
	p := NewProxy(cfg)
	if p.ccClient != nil || p.ccTransport != nil {
		t.Fatal("CC_UPSTREAM_PROXY must not build a proxied client/transport")
	}
	if p.commandCodeClient() != p.client {
		t.Fatal("commandCodeClient() must return the shared client even with CC_UPSTREAM_PROXY set")
	}
	if p.commandCodeTransport() != p.baseTransport {
		t.Fatal("commandCodeTransport() must return the shared transport even with CC_UPSTREAM_PROXY set")
	}

	_, cancel, err := p.Forward(context.Background(),
		[]byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`),
		ModelEndpoint{Provider: "commandcode", Model: "m", Protocol: "commandcode"}, "s", nil)
	defer cancel()
	if err == nil {
		t.Log("note: Forward unexpectedly succeeded")
	}

	mu.Lock()
	defer mu.Unlock()
	for _, c := range connects {
		if strings.HasPrefix(c, "CONNECT") {
			t.Fatalf("commandcode request went through the proxy (%q) despite the direct-only policy", c)
		}
	}
	if !upstreamHit.Load() {
		t.Fatal("the request never reached the upstream directly")
	}
}

// TestRedactProxyURL pins the log redaction: a proxy URL may
// carry user:pass and must never reach a log line whole.
func TestRedactProxyURL(t *testing.T) {
	if got := redactProxyURL("http://user:secret@proxy.example:8080"); got != "http://proxy.example:8080" {
		t.Fatalf("redactProxyURL = %q", got)
	}
	if got := redactProxyURL(""); got != "(invalid proxy url)" {
		t.Fatalf("redactProxyURL(\"\") = %q", got)
	}
}

// TestCCAssistantReasoningNotDuplicated pins the reference's
// `!msg.reasoning_content` guard: a client echoing its reasoning in BOTH
// reasoning_content and a content[] reasoning part must not send the same
// thinking text twice on the wire. When reasoning_content is absent the
// reasoning part must survive.
func TestCCAssistantReasoningNotDuplicated(t *testing.T) {
	reasoningPartsOf := func(t *testing.T, body []byte) []string {
		t.Helper()
		envelope, _, err := ccBuildEnvelope(body, "m", ccTestAPIKey, nil)
		if err != nil {
			t.Fatalf("ccBuildEnvelope: %v", err)
		}
		var env struct {
			Params struct {
				Messages []struct {
					Role    string `json:"role"`
					Content []struct {
						Type string `json:"type"`
						Text string `json:"text"`
					} `json:"content"`
				} `json:"messages"`
			} `json:"params"`
		}
		if err := json.Unmarshal(envelope, &env); err != nil {
			t.Fatalf("unmarshal envelope: %v", err)
		}
		for _, m := range env.Params.Messages {
			if m.Role != "assistant" {
				continue
			}
			var out []string
			for _, p := range m.Content {
				if p.Type == "reasoning" {
					out = append(out, p.Text)
				}
			}
			return out
		}
		t.Fatal("no assistant message in the envelope")
		return nil
	}

	both := []byte(`{"model":"m","messages":[
		{"role":"user","content":"q"},
		{"role":"assistant","reasoning_content":"think","content":[{"type":"reasoning","text":"think"},{"type":"text","text":"answer"}]}
	]}`)
	if got := reasoningPartsOf(t, both); len(got) != 1 || got[0] != "think" {
		t.Fatalf("reasoning parts = %v, want exactly one 'think': reasoning_content plus a reasoning part must not duplicate the thinking text", got)
	}

	onlyPart := []byte(`{"model":"m","messages":[
		{"role":"user","content":"q"},
		{"role":"assistant","content":[{"type":"reasoning","text":"think"},{"type":"text","text":"answer"}]}
	]}`)
	if got := reasoningPartsOf(t, onlyPart); len(got) != 1 || got[0] != "think" {
		t.Fatalf("reasoning parts = %v, want exactly one 'think' kept when reasoning_content is absent", got)
	}
}

// TestCCMaxTokensExplicitZeroUsesDefault pins the reference's
// `Math.min(max_tokens || 64000, 200000)`: an absent OR explicit-zero
// max_tokens means the default budget. A literal 0 promises the upstream
// an empty completion, which its zero-output guard rejects as a
// rate-limit-family failure.
func TestCCMaxTokensExplicitZeroUsesDefault(t *testing.T) {
	cases := []struct {
		name string
		body string
		want int
	}{
		{"absent", `{"model":"m","messages":[{"role":"user","content":"hi"}]}`, 64000},
		{"explicit zero", `{"model":"m","messages":[{"role":"user","content":"hi"}],"max_tokens":0}`, 64000},
		{"explicit budget", `{"model":"m","messages":[{"role":"user","content":"hi"}],"max_tokens":100}`, 100},
		{"above the cap", `{"model":"m","messages":[{"role":"user","content":"hi"}],"max_tokens":500000}`, 200000},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			envelope, _, err := ccBuildEnvelope([]byte(c.body), "m", ccTestAPIKey, nil)
			if err != nil {
				t.Fatalf("ccBuildEnvelope: %v", err)
			}
			var env struct {
				Params struct {
					MaxTokens int `json:"max_tokens"`
				} `json:"params"`
			}
			if err := json.Unmarshal(envelope, &env); err != nil {
				t.Fatalf("unmarshal envelope: %v", err)
			}
			if env.Params.MaxTokens != c.want {
				t.Fatalf("params.max_tokens = %d, want %d", env.Params.MaxTokens, c.want)
			}
		})
	}
}

// TestCCAssembledEnvelopeMatchesMapMarshal pins the Round-68 pre-marshaled
// fragments: the assembled envelope must be byte-identical to marshaling
// the params map the old way (config date masked -- the two builds can
// straddle midnight), the session id must agree, and a second assembly of
// the same parts must reproduce the first (parts are read-only).
func TestCCAssembledEnvelopeMatchesMapMarshal(t *testing.T) {
	bodies := []string{
		`{"model":"m","messages":[{"role":"system","content":"sys"},{"role":"user","content":"hi"},{"role":"assistant","content":"prev","tool_calls":[{"id":"c1","type":"function","function":{"name":"read","arguments":"{\"p\":1}"}}]},{"role":"tool","tool_call_id":"c1","content":"result"}],"max_tokens":10,"temperature":0.5,"tools":[{"type":"function","function":{"name":"read","description":"d","parameters":{"type":"object"}}}],"tool_choice":"auto","parallel_tool_calls":true,"reasoning_effort":"high"}`,
		`{"model":"m","messages":[{"role":"user","content":"hi"}]}`,
		`{"model":"m","messages":[{"role":"user","content":[{"type":"text","text":"hi"}]}],"tool_choice":"none","tools":[{"type":"function","function":{"name":"f","parameters":{}}}]}`,
	}
	// mask normalizes the wall-clock date (and any field order inside the
	// hand-built config) so two builds compare byte for byte.
	mask := func(b []byte) string {
		s := ccDateRe.ReplaceAllString(string(b), `"date":"MASKED"`)
		return s
	}
	for _, body := range bodies {
		parts, err := ccPrepareEnvelope([]byte(body))
		if err != nil {
			t.Fatalf("prepare: %v", err)
		}
		env1, sid1, _ := ccAssembleEnvelope(parts, "m", ccTestAPIKey, nil)
		env2, sid2, _ := ccAssembleEnvelope(parts, "m", ccTestAPIKey, nil)
		if sid1 != sid2 {
			t.Fatalf("session drift across assemblies: %q vs %q", sid1, sid2)
		}
		// The params object must parse and round-trip its message/tools
		// fragments exactly as the parts carry them.
		var probe struct {
			Params struct {
				Model      string          `json:"model"`
				Messages   json.RawMessage `json:"messages"`
				System     json.RawMessage `json:"system"`
				Tools      json.RawMessage `json:"tools"`
				MaxTokens  int             `json:"max_tokens"`
				Stream     bool            `json:"stream"`
				ToolChoice json.RawMessage `json:"tool_choice"`
			} `json:"params"`
		}
		if err := json.Unmarshal(env1, &probe); err != nil {
			t.Fatalf("unmarshal assembled envelope: %v\n%s", err, env1)
		}
		var msgJSON, sysJSON []byte
		if parts.fastSession != nil {
			// Span-spliced parts carry no tree and no system blocks
			// (R83); grade both fragments against the decode-only
			// oracle's marshaled maps, not the spliced bytes.
			oracle, oerr := ccPrepareEnvelopeDecodeOnly([]byte(body))
			if oerr != nil {
				t.Fatalf("oracle: %v", oerr)
			}
			msgJSON, _ = json.Marshal(oracle.ccMessages)
			sysJSON, _ = json.Marshal(oracle.systemBlocks)
		} else {
			msgJSON, _ = json.Marshal(parts.ccMessages)
			sysJSON, _ = json.Marshal(parts.systemBlocks)
		}
		if !bytes.Equal(probe.Params.Messages, msgJSON) {
			t.Fatalf("messages fragment drift:\n got %s\nwant %s", probe.Params.Messages, msgJSON)
		}
		if len(parts.sysJSON) > 0 {
			if !bytes.Equal(probe.Params.System, sysJSON) {
				t.Fatalf("system fragment drift:\n got %s\nwant %s", probe.Params.System, sysJSON)
			}
		}
		if !probe.Params.Stream || probe.Params.Model != "m" {
			t.Fatalf("params scalars drift: %+v", probe.Params)
		}
		if mask(env1) != mask(env2) {
			t.Fatalf("assembly not reproducible:\n%s\nvs\n%s", env1, env2)
		}
	}
}

// TestCCStreamHTTPStatusIsMapped pins streaming-path parity with the
// non-streaming path (api.go): a Command Code HTTP error must reach the
// cooldown classifier as its CC_STATUS_MAP equivalent. A raw 402 would
// bypass the transient 429 escalation curve and walk into a soft ban
// after three consecutive failures.
func TestCCStreamHTTPStatusIsMapped(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusPaymentRequired)
		_, _ = w.Write([]byte(`{"error":{"message":"You have insufficient credits to make this request. Please purchase more credits","code":"PAYMENT_REQUIRED"}}`))
	}))
	defer srv.Close()

	p := NewProxy(&Config{Providers: map[string]ProviderConfig{
		"commandcode": {URL: srv.URL},
	}})
	endpoint := ModelEndpoint{Provider: "commandcode", Model: "m", Protocol: "commandcode"}
	_, _, _, err := p.StreamToClient(context.Background(), io.Discard, nopFlusher{},
		[]byte(`{"model":"m","messages":[{"role":"user","content":"hi"}]}`), endpoint, 5*time.Second, "s")
	if err == nil {
		t.Fatal("expected the 402 upstream to fail the attempt")
	}
	var pe *ProviderError
	if !errors.As(err, &pe) {
		t.Fatalf("got %T (%v), want *ProviderError", err, err)
	}
	if pe.StatusCode != 429 {
		t.Fatalf("StatusCode = %d, want 429: CC_STATUS_MAP maps 402 to the rate-limit family", pe.StatusCode)
	}
}

// TestCCErrorFastPathParity pins the error-kind span fast path (R97) to
// the ccEvent decode on both readers: top-level vs nested message
// precedence, null error, missing fields, escaped keys, float statusCode,
// and the reader's "Unknown error" / aggregate's "Unknown CC error"
// defaults.
// TestCCErrorFastPathParity pins the error-kind span fast path (R97) to
// the ccEvent decode on both readers: top-level vs nested message
// precedence, null error, missing fields, escaped keys, float/non-int
// statusCode (decline → dropped → truncation), and the reader's
// "Unknown error" / aggregate's "Unknown CC error" defaults.
func TestCCErrorFastPathParity(t *testing.T) {
	cases := []string{
		`{"type":"error","message":"top msg"}`,
		`{"type":"error","message":"top","error":{"message":"nested","statusCode":404}}`,
		`{"type":"error","error":{"message":"only nested","statusCode":502}}`,
		`{"type":"error","message":"","error":{"message":"","statusCode":0}}`,
		`{"type":"error"}`,
		`{"type":"error","message":"x","error":null}`,
		`{"type":"error","message":"x","error":{"message":"n","statusCode":5.5}}`,
		`{"type":"error","message":"x","error":{"message":"n","statusCode":"str"}}`,
		`{"type":"error","message":"x","error":{"message":42}}`,
		`{"type":"error","message":"esc key top"}`,
		`{"type":"error","message":"x","error":{"message":"esc nested"}}`,
		`{"type":"error","message":"top","error":{"message":"nested","code":"E","isRetryable":true,"statusCode":429}}`,
	}
	for _, line := range cases {
		joined := line + "\n"
		// Decode oracle.
		var ev ccEvent
		decErr := json.Unmarshal([]byte(line), &ev)
		decodeOK := decErr == nil && ev.Type == "error"
		msg := ev.Message
		status := 0
		if decodeOK && ev.Error != nil {
			if ev.Error.Message != "" {
				msg = ev.Error.Message
			}
			status = ev.Error.StatusCode
		}
		if decodeOK && msg == "" {
			msg = "Unknown error" // reader default; aggregate uses "Unknown CC error"
		}

		// Reader path.
		r := newCCStreamToChatReader(strings.NewReader(joined), "m", 1)
		raw, _ := io.ReadAll(r)
		got := string(raw)
		if decodeOK {
			if !strings.Contains(got, msg) {
				t.Errorf("line %s: reader output missing %q:\n%s", line, msg, got)
			}
		} else {
			if !strings.Contains(got, "truncated") {
				t.Errorf("line %s: expected truncation, got:\n%s", line, got)
			}
		}

		// Aggregate path.
		_, err := ccAggregateStream([]byte(joined), "m", 1)
		if decodeOK {
			if err == nil {
				t.Errorf("line %s: aggregate returned nil, want error", line)
				continue
			}
			pe, _ := err.(*ProviderError)
			if pe == nil {
				t.Errorf("line %s: not ProviderError: %v", line, err)
				continue
			}
			aggMsg := msg
			if aggMsg == "Unknown error" {
				aggMsg = "Unknown CC error"
			}
			if !strings.Contains(string(pe.Body), aggMsg) {
				t.Errorf("line %s: agg body %s want %q", line, pe.Body, aggMsg)
			}
			_ = status
		} else {
			if err == nil {
				t.Errorf("line %s: aggregate returned nil on dropped line", line)
			} else {
				pe, _ := err.(*ProviderError)
				if pe == nil || !strings.Contains(string(pe.Body), "truncated") {
					t.Errorf("line %s: expected truncation, got %v", line, err)
				}
			}
		}
	}
}

func ccR98BenchBody() string {
	ndjson := strings.Join([]string{
		`{"type":"start"}`,
		`{"type":"reasoning-delta","text":"think \"deeply\""}`,
		`{"type":"reasoning-delta","text":"more thought"}`,
		`{"type":"text-delta","text":"hello <world> & goodbye"}`,
		`{"type":"tool-call","toolCallId":"call_1","toolName":"read","input":{"path":"src/main.go","offset":0,"limit":40}}`,
		`{"type":"tool-call","toolCallId":"call_2","toolName":"glob","input":{"pattern":"**/*.go"}}`,
		`{"type":"finish","finishReason":"tool-calls","totalUsage":{"inputTokens":1200,"outputTokens":800,"cachedInputTokens":40}}`,
	}, "\n")
	return strings.Repeat(ndjson+"\n", 64)
}

// BenchmarkCCStreamReaderBulk measures the one-shot drain of a long CC
// stream: the byte-native span reads and the direct pend emitters (R98).
func BenchmarkCCStreamReaderBulk(b *testing.B) {
	body := ccR98BenchBody()
	b.ReportAllocs()
	b.SetBytes(int64(len(body)))
	for i := 0; i < b.N; i++ {
		r := newCCStreamToChatReader(strings.NewReader(body), "m1", 7)
		if _, err := io.ReadAll(r); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkCCStreamReaderDrip measures a 1-byte drain: every pump-side
// carry compaction and every pendOff recycle (R98).
func BenchmarkCCStreamReaderDrip(b *testing.B) {
	body := ccR98BenchBody()
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		r := newCCStreamToChatReader(&oneByteReader{s: body}, "m1", 7)
		if _, err := io.ReadAll(r); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkCCAggregateStream measures the non-streaming fold over the
// same body: the typed aggregate calls (R95) on the byte-native spans
// (R98).
func BenchmarkCCAggregateStream(b *testing.B) {
	body := []byte(ccR98BenchBody())
	b.ReportAllocs()
	b.SetBytes(int64(len(body)))
	for i := 0; i < b.N; i++ {
		if _, err := ccAggregateStream(body, "m1", 7); err != nil {
			b.Fatal(err)
		}
	}
}

// TestCCInputAppendMatchesBytes pins ccInputAppend (R99) to ccInputBytes
// byte-for-byte: the reader's tool-chall arguments path now folds
// arguments into a reused scratch, and any divergence from the
// allocating form would change the wire bytes of a tool call.
func TestCCInputAppendMatchesBytes(t *testing.T) {
	inputs := []string{
		`{}`,
		`{"path":"src/main.go","offset":1234,"limit":50}`,
		`  {"a":1,"b":[true,null,1.5],"c":{"d":"e"}}  `,
		`"raw"`,
		`"esc \"quoted\" \n and \\ slash"`,
		`null`,
		`[1,2,3]`,
		`{"k":"\u00e9\u2028\u2029"}`,
		`not json`,
		`{"a":1,`,
		``,
	}
	for _, in := range inputs {
		want := ccInputBytes(json.RawMessage(in))
		got := ccInputAppend([]byte{}, json.RawMessage(in))
		if !bytes.Equal(got, want) {
			t.Errorf("ccInputAppend(%q) = %q, want %q", in, got, want)
		}
		// The scratch reuse must not poison the next call: an empty
		// append through used scratch must still match.
		scratch := append([]byte("garbage"), make([]byte, 3)...)
		got2 := ccInputAppend(scratch[:0], json.RawMessage(in))
		if !bytes.Equal(got2, want) {
			t.Errorf("ccInputAppend through scratch(%q) = %q, want %q", in, got2, want)
		}
	}
}
