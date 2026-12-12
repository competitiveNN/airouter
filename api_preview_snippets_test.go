package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// buildLongPrompt constructs a chat body whose conversation contains the
// given number of whitespace words, spread over three messages, so the
// extractor's first/last 30-token windows can be observed at both ends.
func buildLongPrompt(wordCount int) []byte {
	var sb strings.Builder
	sb.WriteString(`{"model":"smart","messages":[`)
	sb.WriteString(`{"role":"system","content":"system prompt "},`)
	sb.WriteString(`{"role":"user","content":"`)
	for i := 0; i < wordCount; i++ {
		if i > 0 {
			sb.WriteByte(' ')
		}
		fmt.Fprintf(&sb, "w%d", i)
	}
	sb.WriteString(`"},`)
	sb.WriteString(`{"role":"assistant","content":"tail end answer"}`)
	sb.WriteString(`]}`)
	return []byte(sb.String())
}

func TestExtractPreviewSnippetsFirstAndLast30(t *testing.T) {
	body := buildLongPrompt(100)
	f30, l30, _ := previewSnippets(body)
	if f30 == "" || l30 == "" {
		t.Fatalf("empty preview: first=%q last=%q", f30, l30)
	}
	if wantWords := 30; len(strings.Fields(f30)) != wantWords {
		t.Errorf("first 30 returned %d words (%q)", len(strings.Fields(f30)), f30)
	}
	if wantWords := 30; len(strings.Fields(l30)) != wantWords {
		t.Errorf("last 30 returned %d words (%q)", len(strings.Fields(l30)), l30)
	}
	if !strings.HasPrefix(f30, "w0 w1") {
		t.Errorf("first 30 does not begin after the skipped system prompt: %q", f30)
	}
	if !strings.HasSuffix(l30, "tail end answer") {
		t.Errorf("last 30 does not end at the conversation tail: %q", l30)
	}
}

func TestExtractPreviewSnippetsMultimodalContentArray(t *testing.T) {
	body := []byte(`{"model":"work","messages":[
		{"role":"system","content":"be concise"},
		{"role":"user","content":[
			{"type":"text","text":"opening words of the user turn"},
			{"type":"image_url","image_url":{"url":"data:image/png;base64,AAAA"}},
			{"type":"text","text":"closing words of user turn"}
		]},
		{"role":"assistant","content":"final assistant answer"}
	]}`)
	f30, l30, _ := previewSnippets(body)
	if !strings.Contains(f30, "opening words") {
		t.Errorf("first 30 should carry the opening text part: %q", f30)
	}
	if !strings.Contains(l30, "closing words") {
		t.Errorf("last 30 should carry the closing text part: %q", l30)
	}
	if strings.Contains(l30, "base64") {
		t.Errorf("image payload leaked into the preview: %q", l30)
	}
}

// TestRequestPopulatesSessionPreviewMetadata is the end-to-end contract: a
// real request through the gateway must leave its first and last 30 tokens on
// the inflight session, so the dashboard identifies the conversation without
// any second bookkeeping step.
func TestRequestPopulatesSessionPreviewMetadata(t *testing.T) {
	backend := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"id":"1","object":"chat.completion","created":1,"model":"m","choices":[{"index":0,"message":{"role":"assistant","content":"ok"},"finish_reason":"stop"}]}`))
	}))
	defer backend.Close()

	// A conversation long enough for the 30-token windows to be observable.
	words := make([]string, 0, 50)
	for i := 0; i < 50; i++ {
		words = append(words, fmt.Sprintf("tok%d", i))
	}
	body := fmt.Sprintf(`{"model":"smart","messages":[{"role":"system","content":"be concise"},{"role":"user","content":"%s"},{"role":"assistant","content":"final words"}]}`,
		strings.Join(words, " "))

	cfg := &Config{
		Providers: map[string]ProviderConfig{"p": {URL: backend.URL}},
		Models:    map[string]ModelConfig{"smart": {Chain: []ModelEndpoint{{Provider: "p", Model: "m"}}}},
	}
	router := NewRouter(cfg, "")
	t.Cleanup(router.Close)
	g := NewGatewayContextWithProxy(router, NewProxy(cfg), cfg, "", "", false, true)

	req := httptest.NewRequest(http.MethodPost, "/v1/chat/completions", strings.NewReader(body))
	rec := httptest.NewRecorder()
	g.HandleChatCompletions(rec, req)
	if rec.Code != http.StatusOK {
		t.Fatalf("handled request status = %d, want 200 (body: %s)", rec.Code, rec.Body.String())
	}

	snap := g.inflight.Snapshot()
	if len(snap) != 1 {
		t.Fatalf("inflight rows = %d, want 1", len(snap))
	}
	details := snap[0].SessionsDetail
	if len(details) != 1 {
		t.Fatalf("session detail rows = %d, want 1", len(details))
	}
	f30, l30 := details[0].First30Tokens, details[0].Last30Tokens
	if tags := details[0].Tags; len(tags) == 0 {
		t.Errorf("session carried no topic tags")
	}
	if want := "tok0 tok1"; !strings.HasPrefix(f30, want) {
		t.Errorf("first 30 = %q, want prefix %q (system prompt skipped)", f30, want)
	}
	if want := "final words"; !strings.HasSuffix(l30, want) {
		t.Errorf("last 30 = %q, want suffix %q", l30, want)
	}
	if len(strings.Fields(l30)) != 30 {
		t.Errorf("last 30 carried %d words (%q), want exactly 30", len(strings.Fields(l30)), l30)
	}
}

// TestExtractPreviewSnippetsSinglePassMatchesJoinFields pins the single-pass
// first/last-30 window against the whole-text join it replaced: the dashboard
// preview must be byte-identical, or the panel shows one conversation and the
// admin surface another. The oracle joins every text part with a space and
// splits the result, which is what the span walker short-circuits.
func TestExtractPreviewSnippetsSinglePassMatchesJoinFields(t *testing.T) {
	cases := []string{
		`{"model":"smart","messages":[{"role":"system","content":"be concise"},{"role":"user","content":"run the tests please"}]}`,
		// Multimodal content arrays, with an image part between two text ones.
		`{"model":"work","messages":[{"role":"user","content":[{"type":"text","text":"alpha beta"},{"type":"image_url","image_url":{"url":"data:image/png;base64,AAAA"}},{"type":"text","text":"gamma delta"}]}]}`,
		// content members inside array parts.
		`{"messages":[{"role":"user","content":[{"content":"inner text here"}]}]}`,
		// Fewer than 30 words in total: the tail is the whole conversation.
		`{"messages":[{"role":"user","content":"one two three"}]}`,
		`{"messages":[{"role":"user","content":"single"}]}`,
		// Exactly 30 words.
		`{"messages":[{"role":"user","content":"` + strings.Join(thirtyWords(), " ") + `"}]}`,
		// Exactly 60: the first and last windows do not overlap.
		`{"messages":[{"role":"user","content":"` + strings.Join(repeatWords(60), " ") + `"}]}`,
		// 61: one word of overlap between the windows.
		`{"messages":[{"role":"user","content":"` + strings.Join(repeatWords(61), " ") + `"}]}`,
		// Many parts, few words each: no word may span a part boundary.
		`{"messages":[` + strings.Join(func() []string {
			parts := make([]string, 0, 12)
			for i := 0; i < 12; i++ {
				parts = append(parts, fmt.Sprintf(`{"role":"user","content":"p%d-1 p%d-2"}`, i, i))
			}
			return parts
		}(), ",") + `]}`,
		// A message with no content member, and one whose content is null.
		`{"messages":[{"role":"user"},{"role":"assistant","content":null},{"role":"user","content":"tail words only"}]}`,
		// Whitespace inside content: tabs, newlines and runs of spaces all
		// separate words exactly as Fields did.
		"{\"messages\":[{\"role\":\"user\",\"content\":\"a\\tb\\nc   d\\r\\ne\"}]}",
		// Escaped characters in the content.
		`{"messages":[{"role":"user","content":"a\"b c\\d é"}]}`,
		// Non-message text at the top level must not contribute.
		`{"model":"smart","temperature":1,"messages":[{"role":"user","content":"only message text"}]}`,
		// No messages member at all.
		`{"model":"smart","stream":true}`,
	}
	for i, c := range cases {
		gotFirst, gotLast, gotTags := previewSnippets([]byte(c))
		wantFirst, wantLast := previewSnippetsOracle(t, []byte(c))
		if gotFirst != wantFirst || gotLast != wantLast {
			t.Errorf("case %d: single pass = (%q,%q), want (%q,%q)\n body %s", i, gotFirst, gotLast, wantFirst, wantLast, c)
		}
		if len(gotTags) > maxPreviewTags {
			t.Errorf("case %d: %d tags, cap is %d", i, len(gotTags), maxPreviewTags)
		}
	}
}

// previewSnippetsOracle is the whole-text implementation the single pass
// replaced: decode the message contents, join them with a space, split into
// fields, slice the first and last 30 and join again.
func previewSnippetsOracle(t *testing.T, body []byte) (string, string) {
	t.Helper()
	var obj struct {
		Messages []struct {
			Role    string          `json:"role"`
			Content json.RawMessage `json:"content"`
		} `json:"messages"`
	}
	if err := json.Unmarshal(body, &obj); err != nil {
		return "", ""
	}
	var parts []string
	for _, m := range obj.Messages {
		if len(m.Content) == 0 || m.Role == "system" {
			continue
		}
		if s, ok := jsonStringContent(m.Content); ok && s != "" {
			parts = append(parts, s)
			continue
		}
		var arr []struct {
			Text    json.RawMessage `json:"text"`
			Content json.RawMessage `json:"content"`
		}
		if err := json.Unmarshal(m.Content, &arr); err != nil {
			continue
		}
		for _, p := range arr {
			raw := p.Text
			if len(raw) == 0 {
				raw = p.Content
			}
			if s, ok := jsonStringContent(raw); ok && s != "" {
				parts = append(parts, s)
			}
		}
	}
	joined := strings.Join(parts, " ")
	words := strings.Fields(joined)
	if len(words) == 0 {
		return "", ""
	}
	n := 30
	firstN := words
	if len(firstN) > n {
		firstN = firstN[:n]
	}
	lastN := words
	if len(lastN) > n {
		lastN = lastN[len(lastN)-n:]
	}
	return strings.Join(firstN, " "), strings.Join(lastN, " ")
}

func jsonStringContent(raw json.RawMessage) (string, bool) {
	if len(raw) == 0 || raw[0] != '"' {
		return "", false
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", false
	}
	return s, true
}

func thirtyWords() []string { return repeatWords(30) }

func repeatWords(n int) []string {
	words := make([]string, 0, n)
	for i := 0; i < n; i++ {
		words = append(words, fmt.Sprintf("w%d", i))
	}
	return words
}

// TestPreviewSnippetsAllocsBounded pins the cost contract: once the bounded
// tag table is saturated, a 4x longer conversation must not allocate more.
// The windows are fixed-size and hold sub-slices of the body, so the only
// growth is the tag table, which is capped.
func TestPreviewSnippetsAllocsBounded(t *testing.T) {
	tenK := buildLongPrompt(10000)
	fortyK := buildLongPrompt(40000)
	tenKAllocs := testing.AllocsPerRun(10, func() { previewSnippets(tenK) })
	fortyKAllocs := testing.AllocsPerRun(10, func() { previewSnippets(fortyK) })
	// The race detector instruments allocations, which makes AllocsPerRun
	// meaningless. A real (non-race) run is ~1e3; race inflates it by orders
	// of magnitude, so skip rather than emit a false failure.
	if tenKAllocs > 10000 {
		t.Skipf("allocation counting unreliable under race detector (%.0f)", tenKAllocs)
	}
	if fortyKAllocs > tenKAllocs*1.2+10 {
		t.Errorf("allocations grew with body size: 10k=%.0f 40k=%.0f", tenKAllocs, fortyKAllocs)
	}
	// A hard bound: the tag table (512 keys) plus map growth and two joins.
	if tenKAllocs > 1024 {
		t.Errorf("10k-word body allocated %.0f times, want <= 1024", tenKAllocs)
	}
}

// TestPreviewTagCountsFoldCaseVariants pins the tag table's case handling:
// "Foo", "foo" and "FOO" are ONE tag, so the lookup and the insert must use
// the same folded key. A raw-key probe against folded keys let a capitalized
// variant start a second entry, which overwrote the first index and orphaned
// its count: the lowercase occurrences vanished and the invariant
// len(counts) == len(values) broke.
func TestPreviewTagCountsFoldCaseVariants(t *testing.T) {
	var acc previewAcc
	for _, w := range []string{"Bar", "bar", "foo", "FOO", "Foo", "the", "a"} {
		addPreviewWord(&acc, []byte(w))
	}
	tags := previewTags(&acc)
	byWord := make(map[string]bool, len(tags))
	for _, tg := range tags {
		byWord[tg] = true
	}
	if !byWord["bar"] || !byWord["foo"] {
		t.Fatalf("case variants split the table: %v", tags)
	}
	if len(tags) != 2 {
		t.Fatalf("want exactly bar+foo tags, got %v", tags)
	}
	// foo(3) must outrank bar(2): tags are count-sorted.
	if tags[0] != "foo" || tags[1] != "bar" {
		t.Fatalf("tags = %v, want [foo bar] by folded count", tags)
	}
}

// TestPreviewTagsRankFoldedCount is the same defect seen through the public
// surface: nine lowercase occurrences of one word plus one capitalized one
// must outrank eight tags that each appear five times. With the counts
// orphaned the mixed-case word silently dropped out of the tag list.
func TestPreviewTagsRankFoldedCount(t *testing.T) {
	// Tags are sampled from the retained first/last windows (see
	// previewTags), so the fixture must keep the contenders inside a
	// 60-word window: foo x10 (9 lower + 1 capitalized) vs eight fillers
	// x5 each = 50 words total, all retained.
	filler := make([]string, 0, 8)
	for c := 'a'; c < 'i'; c++ {
		filler = append(filler, strings.Repeat(string(c)+"aa ", 5))
	}
	body := []byte(`{"messages":[{"role":"user","content":"` +
		strings.Repeat("foo ", 9) + "Foo " + strings.Join(filler, "") +
		`"}]}`)
	_, _, tags := previewSnippets(body)
	if len(tags) != maxPreviewTags {
		t.Fatalf("tags = %v, want %d entries", tags, maxPreviewTags)
	}
	if tags[0] != "foo" {
		t.Errorf("mixed-case word lost its count: tags = %v, want foo first", tags)
	}
}

func TestExtractPreviewSnippetsMalformedBodyNeverPanics(t *testing.T) {
	cases := []string{
		``,
		`{`,
		`not json at all`,
		`{"model":"smart","messages":"not an array"}`,
		`{"messages":42}`,
		`{"model":"smart","messages":[{"role":"user"}]}`,
	}
	for _, c := range cases {
		f30, l30, tags := previewSnippets([]byte(c))
		if f30 != "" || l30 != "" || len(tags) != 0 {
			t.Errorf("body %q: expected empty preview, got (%q,%q)", c, f30, l30)
		}
	}
}

// TestPreviewTagsExcludePunctuationOnlyTokens pins the dashboard-tag
// contract: a token that is nothing but special characters or punctuation
// (`---`, `***`, `...`, `;;;`, `!!!`) carries no meaning, so it must never
// become a tag -- however often it repeats. The first-30/last-30 windows are
// untouched: they keep the client's words verbatim.
func TestPreviewTagsExcludePunctuationOnlyTokens(t *testing.T) {
	body := []byte(`{"messages":[{"role":"user","content":"--- *** ... ;;; !!! ??? --- *** ... ;;; !!! ??? --- *** ... ;;; !!! ???"}]}`)
	f30, _, tags := previewSnippets(body)
	if len(tags) != 0 {
		t.Errorf("punctuation-only conversation produced tags %v, want none", tags)
	}
	if len(strings.Fields(f30)) != 18 {
		t.Errorf("first-30 window changed: %q, want the 18 punctuation tokens verbatim", f30)
	}
}

// TestPreviewTagsExcludeNumericOnlyTokens pins the numeric half of the
// tag-content contract: a token whose trimmed core has no letter (123,
// 2026, 3.14159, 1,000) carries no topic information, so it must never
// become a tag, however often it repeats. Mixed alphanumeric tokens
// (abc123, v2) keep their shape, and the windows stay verbatim.
func TestPreviewTagsExcludeNumericOnlyTokens(t *testing.T) {
	body := []byte(`{"messages":[{"role":"user","content":"123 2026 3.14159 1,000 123 2026 3.14159 1,000 rocket abc123"}]}`)
	f30, _, tags := previewSnippets(body)
	for _, tag := range tags {
		if tag == "123" || tag == "2026" || tag == "3.14159" || tag == "1,000" {
			t.Errorf("numeric-only token became a tag: %v", tags)
		}
	}
	if len(tags) != 2 {
		t.Errorf("tags = %v, want [abc123 rocket] (2)", tags)
	}
	if len(strings.Fields(f30)) != 10 {
		t.Errorf("first-30 window changed: %q, want the 10 tokens verbatim", f30)
	}
}

// TestPreviewTagsTrimEdgePunctuation pins the other half of the contract:
// edge punctuation is stripped so `\"hello,\"`, `(world).` and `---rocket---`
// tag as their letter cores, punctuation splits no longer split one word
// into two tags (`Foo,` and `FOO!` fold into one), and a stop word hiding
// behind punctuation (`\"the\"`) stays excluded. Interior punctuation is not
// touched (`don't`, `state-of-the-art`, `http://example.com` keep their
// shape). A token whose core is one or two letters (`c++` -> `c`) is
// excluded by the short-core rule, exactly as a bare `a` always was.
func TestPreviewTagsTrimEdgePunctuation(t *testing.T) {
	var acc previewAcc
	for _, w := range []string{
		`"hello,",`, `(world).`, `---rocket---`, `Foo,`, `FOO!`, `"the"`,
		`don't`, `state-of-the-art`, `c++`, `...!?!`, `++`, `@@@`,
		`[bracket]`, `http://example.com`, `café`, `123`, `3.14159`, `koala42`, `v2x`,
	} {
		addPreviewWord(&acc, []byte(w))
	}
	tags := previewTags(&acc)
	got := make(map[string]bool, len(tags))
	for _, tg := range tags {
		got[tg] = true
	}
	// Ten distinct count-1 cores would qualify, but the tag list is capped
	// at maxPreviewTags (8): foo leads with count 2, then the count-1 ties
	// break alphabetically, dropping the last three alphabetically
	// (state-of-the-art, v2x, world). Numeric `123`/`3.14159` never enter
	// the table, and mixed `koala42` does.
	want := []string{
		"hello",
		"rocket",
		"foo",
		"don't",
		"bracket",
		"http://example.com",
		"café",
		"koala42",
	}
	if len(tags) != maxPreviewTags {
		t.Fatalf("tags = %v, want %d entries", tags, maxPreviewTags)
	}
	for _, word := range want {
		if !got[word] {
			t.Errorf("tag %q missing (tags %v)", word, tags)
		}
	}
	// foo appears twice (Foo, + FOO!) and must lead the count-sorted list.
	if tags[0] != "foo" {
		t.Errorf("tags = %v, want foo first (count 2)", tags)
	}
}

// TestPreviewWordScanMatchesByteOracle pins the word scan to its
// byte-loop semantics: same word boundaries (preview-space set only),
// same backslash detection, at every offset alignment.
func TestPreviewWordScanMatchesByteOracle(t *testing.T) {
	oracleSkip := func(raw []byte, i int) int {
		for i < len(raw) && isPreviewSpace(raw[i]) {
			i++
		}
		return i
	}
	oracleWord := func(raw []byte, i int) (int, bool) {
		hasEsc := false
		for i < len(raw) && !isPreviewSpace(raw[i]) {
			if raw[i] == '\\' {
				hasEsc = true
			}
			i++
		}
		return i, hasEsc
	}
	alphabet := []byte{'a', 'b', ' ', '\t', '\n', '\r', '\\', 'n', '"', 0x80, 0xff}
	// Deterministic LCG so the case set is stable across runs.
	seed := uint64(0x9e3779b97f4a7c15)
	next := func(n int) int {
		seed = seed*6364136223846793005 + 1442695040888963407
		return int(seed>>33) % n
	}
	for trial := 0; trial < 4000; trial++ {
		n := next(80)
		raw := make([]byte, n)
		for i := range raw {
			raw[i] = alphabet[next(len(alphabet))]
		}
		for start := 0; start <= n; start++ {
			if got, want := previewSkipSpaces(raw, start), oracleSkip(raw, start); got != want {
				t.Fatalf("trial %d raw=%q start=%d: skipSpaces=%d oracle=%d", trial, raw, start, got, want)
			}
			if start < n && !isPreviewSpace(raw[start]) {
				ge, gh := previewWordEnd(raw, start)
				we, wh := oracleWord(raw, start)
				if ge != we || gh != wh {
					t.Fatalf("trial %d raw=%q start=%d: wordEnd=(%d,%v) oracle=(%d,%v)", trial, raw, start, ge, gh, we, wh)
				}
			}
		}
	}
}
