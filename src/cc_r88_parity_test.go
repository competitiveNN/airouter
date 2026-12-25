package main

import "testing"

// TestChatBodyToResponsesSpanDirectEmitParity pins R88: messages emit
// directly into the output buffer (no held item buffers), and per-object
// span scratches must not corrupt the message member lookups that follow
// nested tool-call walks. Each shape mixes roles so a scratch aliasing bug
// shows up as a dropped or wrong item.
func TestChatBodyToResponsesSpanDirectEmitParity(t *testing.T) {
	cases := []struct{ name, body string }{
		{"user-assistant-tool-echo-after-toolcall",
			`{"model":"m","messages":[{"role":"user","content":"hi"},{"role":"assistant","content":"calling","tool_calls":[{"id":"c9","type":"function","function":{"name":"read","arguments":"{}"}}]},{"role":"tool","tool_call_id":"c9","content":"data"}]}`},
		{"empty-assistant-with-toolcall",
			`{"model":"m","messages":[{"role":"assistant","content":"","tool_calls":[{"id":"c1","function":{"name":"bash","arguments":""}}]}]}`},
		{"toolcall-no-id-falls-back-to-name",
			`{"model":"m","messages":[{"role":"assistant","tool_calls":[{"function":{"name":"ls","arguments":"{\"p\":1}"}}]}]}`},
		{"user-array-content-after-toolcall",
			`{"model":"m","messages":[{"role":"assistant","tool_calls":[{"id":"c1","function":{"name":"bash","arguments":"{}"}}]},{"role":"user","content":[{"type":"text","text":"next"}]}]}`},
		{"null-toolcalls-on-assistant",
			`{"model":"m","messages":[{"role":"assistant","content":"plain","tool_calls":null}]}`},
	}
	for _, c := range cases {
		paritySpanCase(t, c.name, c.body, "", true)
	}
	// A mistyped tool_calls on a user turn must still decline (error parity):
	// the oracle decodes the field for every message and errors.
	bad := `{"model":"m","messages":[{"role":"user","content":"x","tool_calls":{}}]}`
	if _, _, tookSpan := chatBodyToResponsesSpan([]byte(bad), "m"); tookSpan {
		t.Errorf("bad tool_calls on user turn took the span path, want decline")
	}
	if _, err := chatBodyToResponses([]byte(bad), "m"); err == nil {
		t.Errorf("bad tool_calls body translated without error, want oracle decode error")
	}
}
