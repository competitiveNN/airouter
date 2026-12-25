package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestNormalizeToolCallIndicesAddsTheMissingIndex pins the compatibility fix
// for Gemini's complete-tool-call chunk: the OpenAI schema requires an index
// and maki (a strict parser) drops the whole chunk without it, which is how a
// turn ends with the stream simply stopping.
func TestNormalizeToolCallIndicesAddsTheMissingIndex(t *testing.T) {
	raw := []byte(`data: {"choices":[{"delta":{"role":"assistant","tool_calls":[{"extra_content":{"google":{"thought_signature":"sig"}},"function":{"arguments":"{\"command\":\"git status\"}","name":"bash"},"id":"call_1","type":"function"}]},"index":0}],"model":"gemini-flash-lite-latest","object":"chat.completion.chunk"}` + "\n")

	out := normalizeToolCallIndices(raw)
	if string(out) == string(raw) {
		t.Fatal("the index-less tool call was returned unchanged")
	}
	payload := sseDataPayload(out)
	var obj struct {
		Choices []struct {
			Delta struct {
				ToolCalls []struct {
					Index    *int           `json:"index"`
					ID       string         `json:"id"`
					Type     string         `json:"type"`
					Extra    map[string]any `json:"extra_content"`
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"delta"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(payload, &obj); err != nil {
		t.Fatalf("rewritten chunk is not valid JSON: %v", err)
	}
	tc := obj.Choices[0].Delta.ToolCalls[0]
	if tc.Index == nil || *tc.Index != 0 {
		t.Fatalf("index = %v, want 0", tc.Index)
	}
	if tc.ID != "call_1" || tc.Type != "function" || tc.Function.Name != "bash" {
		t.Fatalf("tool call fields were rewritten: %+v", tc)
	}
	if !strings.Contains(string(payload), "thought_signature") {
		t.Fatal("extra_content was dropped")
	}
}

func TestNormalizeToolCallIndicesLeavesGoodChunksAlone(t *testing.T) {
	withIndex := []byte(`data: {"choices":[{"delta":{"tool_calls":[{"index":1,"id":"a","type":"function","function":{"name":"x","arguments":"{}"}}]}}]}` + "\n")
	if got := normalizeToolCallIndices(withIndex); string(got) != string(withIndex) {
		t.Fatalf("a chunk with indices was rewritten:\n%s", got)
	}

	plain := []byte(`data: {"choices":[{"delta":{"content":"hello"}}]}` + "\n")
	if got := normalizeToolCallIndices(plain); string(got) != string(plain) {
		t.Fatalf("a content chunk was rewritten:\n%s", got)
	}
}

// pacedEventReader releases one SSE event per interval, then EOF. It models
// an upstream that streams its output slowly and steadily. Close unblocks a
// pending Read so the idle watchdog can end a stalled attempt.
type pacedEventReader struct {
	events   []string
	interval time.Duration
	mu       sync.Mutex
	done     chan struct{}
}

func (r *pacedEventReader) Read(p []byte) (int, error) {
	r.mu.Lock()
	if len(r.events) == 0 {
		r.mu.Unlock()
		return 0, io.EOF
	}
	if r.done == nil {
		r.done = make(chan struct{})
	}
	done := r.done
	r.mu.Unlock()
	select {
	case <-done:
		return 0, io.EOF
	case <-time.After(r.interval):
	}
	r.mu.Lock()
	ev := r.events[0]
	r.events = r.events[1:]
	r.mu.Unlock()
	return copy(p, ev), nil
}

func (r *pacedEventReader) Close() error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.done != nil {
		select {
		case <-r.done:
		default:
			close(r.done)
		}
	}
	return nil
}

// toolDeltaEvent builds one SSE event carrying only a tool-call argument
// delta, with the payload marshalled properly. A hand-built concatenation is
// how this grew up (unescaped quotes made the payload undecodable, so the
// test never proved what it claimed).
func toolDeltaEvent(index int, args string) string {
	payload, err := json.Marshal(map[string]any{
		"choices": []map[string]any{{
			"delta": map[string]any{
				"tool_calls": []map[string]any{{
					"index":    index,
					"function": map[string]any{"arguments": args},
				}},
			},
		}},
	})
	if err != nil {
		panic(err)
	}
	return "data: " + string(payload) + "\n\n"
}

func roleOnlyEvent() string {
	return `data: {"choices":[{"delta":{"role":"assistant","content":""}}]}` + "\n\n"
}

// TestIdleTimeoutSurvivesSlowToolCallDeltas is the regression guard for the
// watchdog being used as a client-visible deadline instead of a liveness
// check. The deltas below produce NOTHING the client can see: coalescing
// holds every one of them until the call is complete, so before this change
// the reader's idle timer expired and a perfectly healthy model streaming a
// tool call was killed mid-call and failed over.
//
// The pace is the whole point of the test: each event lands well inside the
// watchdog window, so without the marker every delta would look like silence
// and the stream would die at the first window.
func TestIdleTimeoutSurvivesSlowToolCallDeltas(t *testing.T) {
	events := []string{
		`data: {"choices":[{"delta":{"role":"assistant","content":null,"tool_calls":[{"index":0,"id":"call_slow","type":"function","function":{"name":"bash","arguments":""}}]}}]}` + "\n\n",
	}
	for _, chunk := range []string{"{", `"command"`, `:"ls"`, "}"} {
		events = append(events, toolDeltaEvent(0, chunk))
	}
	events = append(events, "data: [DONE]\n\n")

	const (
		interval = 40 * time.Millisecond
		watchdog = 300 * time.Millisecond
	)
	idle := newIdleTimeoutReader(&pacedEventReader{events: events, interval: interval}, watchdog)
	defer idle.Close()

	buf := &bytes.Buffer{}
	flusher := &testFlusher{buf}
	p := &Proxy{}
	p.SetToolCalls(true)

	_, tcs, _, err := p.streamSSE(flusher, flusher, idle, "", nil)
	if err != nil {
		t.Fatalf("streamSSE aborted a live tool-call stream: %v", err)
	}
	if idle.idle.Load() {
		t.Fatal("the idle watchdog fired while the upstream was streaming tool-call deltas")
	}
	if len(tcs) != 1 || tcs[0].Arguments() != `{"command":"ls"}` {
		t.Fatalf("tool call = %+v, want the coalesced bash call", tcs)
	}
	if !strings.Contains(buf.String(), `"name":"bash"`) {
		t.Errorf("client never received the completed tool call: %s", buf.String())
	}
}

// TestIdleTimeoutStillFiresOnChattyButEmptyStream is the other side of the
// contract: traffic that carries no model output (role-only preambles) must
// NOT reset the watchdog. An upstream that keeps the connection chatty while
// producing nothing is exactly the stall the detector exists for.
func TestIdleTimeoutStillFiresOnChattyButEmptyStream(t *testing.T) {
	events := make([]string, 0, 32)
	for range 30 {
		events = append(events, roleOnlyEvent())
	}

	const (
		interval = 40 * time.Millisecond
		watchdog = 300 * time.Millisecond
	)
	idle := newIdleTimeoutReader(&pacedEventReader{events: events, interval: interval}, watchdog)
	defer idle.Close()

	buf := &bytes.Buffer{}
	flusher := &testFlusher{buf}
	p := &Proxy{}
	p.SetToolCalls(true)

	_, _, _, err := p.streamSSE(flusher, flusher, idle, "", nil)
	if err == nil {
		t.Fatal("a stream of role-only preambles was not caught by the idle watchdog")
	}
	if !errors.Is(err, errStreamIdle) {
		t.Fatalf("error = %v, want errStreamIdle", err)
	}
}
