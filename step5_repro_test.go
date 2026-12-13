package main

import (
	"strconv"
	"strings"
	"testing"
)

// Repro harness for residual Step-5 XML leaks (temporary; folded into
// step5_patch_test.go once the fix lands).
func step5StreamText(t *testing.T, pieces ...string) (string, string, []PatchToolCall) {
	t.Helper()
	p := step5PatchWithSchemas()
	st := p.BeginStream()
	var content, reasoning string
	var calls []PatchToolCall
	for _, piece := range pieces {
		cleaned, got := p.TransformStreamChunk(st, step5StreamChunk("content", piece))
		calls = append(calls, got...)
		content += step5DeltaField(t, cleaned, "content")
		reasoning += step5DeltaField(t, cleaned, "reasoning_content")
	}
	final, flushed := p.FlushStream(st)
	if final != nil {
		content += step5DeltaField(t, final, "content")
		reasoning += step5DeltaField(t, final, "reasoning_content")
	}
	calls = append(calls, flushed...)
	return content, reasoning, calls
}

func TestStep5ReproLeaks(t *testing.T) {
	cases := []struct {
		name   string
		pieces []string
	}{
		{"stray-closers-mid-text", []string{"Let me check. </parameter> done </function> ok </tool_call> end"}},
		{"truncated-opener-at-end", []string{"answer so far <function=get_wea"}},
		{"truncated-param-opener-at-end", []string{"prose <parameter=ci"}},
		{"name-only-stub-flush", []string{"<tool_call><function=get_weather>"}},
		{"empty-function-name", []string{"<tool_call>\n<function=>\n<parameter=q>\nv\n</parameter>\n</function>\n</tool_call> tail"}},
		{"nameless-block", []string{"before <tool_call><parameter=q>value</parameter></tool_call> after"}},
		{"truncated-think-end", []string{"<think>still thinking"}},
		{"prose-with-function-sample", []string{"The format is <function=name> with <parameter=x>value</parameter> tags."}},
		{"split-stray-closer", []string{"text </para", "meter> more"}},
		{"call-then-stray-tags", []string{step5CallText("get_weather", step5Param("city", "Berlin")) + " </function> trailing"}},
		{"param-value-with-close-tag-text", []string{step5CallText("write_file", step5Param("path", "x.go"), step5Param("content", "s := \"</parameter>\""))}},
		{"function-no-wrapper-truncated", []string{"<function=get_weather>\n<parameter=city>\nBerlin"}},
		{"partial-toolcall-open-at-end", []string{"nearly <tool_ca"}},
		{"two-calls-one-bad", []string{step5CallText("get_weather", step5Param("city", "A")) + step5CallText("", step5Param("q", "v"))}},
	}
	vocab := []string{"<tool_call>", "</tool_call>", "<function=", "</function>", "<parameter=", "</parameter>", "<think>", "</think>"}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			content, reasoning, calls := step5StreamText(t, tc.pieces...)
			leaked := ""
			for _, v := range vocab {
				if strings.Contains(content, v) {
					leaked += v + " "
				}
			}
			t.Logf("content=%q reasoning=%q calls=%d leakedTags=%q", content, reasoning, len(calls), leaked)
		})
	}
	// Completion path shapes.
	for _, leak := range []string{
		"Let me check. </parameter> done </function> ok",
		"answer <function=get_wea",
		"<tool_call><parameter=q>value</parameter></tool_call> prose",
		"<tool_call>\n<function=>\n<parameter=q>\nv\n</parameter>\n</function>\n</tool_call> tail",
		"The format is <function=name> with <parameter=x>value</parameter> tags.",
	} {
		p := step5PatchWithSchemas()
		body := []byte(`{"choices":[{"message":{"role":"assistant","content":` + strconv.Quote(leak) + `}}]}`)
		out := p.TransformCompletion(body)
		content, tcs := messageOf(out)
		t.Logf("completion leak=%q -> content=%q calls=%d changed=%v", leak, content, len(tcs), string(out) != string(body))
	}
}
