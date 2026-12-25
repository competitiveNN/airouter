package main

import (
	"bytes"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"net/http/httptest"
)

// A streaming client applies a per-read timeout (maki: 30s). During a cooldown
// wait, before the first token of a large-context attempt, or whenever the
// upstream goes silent mid-generation, the gateway must keep writing SSE
// comments or the client reports "connection error" while the gateway is still
// working (measured 2026-11-07).

func TestPreOutputKeepaliveStopsOnTheFirstRealWrite(t *testing.T) {
	rec := httptest.NewRecorder()
	ka, stop := startSSEKeepalive(rec, rec, 10*time.Millisecond)
	defer stop()
	w := keepaliveResponseWriter{ResponseWriter: rec, keepalive: ka}

	time.Sleep(35 * time.Millisecond)

	// The real write joins the keepalive goroutine, so the recorder is not
	// being written to while we read it.
	if _, err := w.Write([]byte("data: {\"ok\":true}\n\n")); err != nil {
		t.Fatalf("write: %v", err)
	}
	body := rec.Body.String()
	if strings.Count(body, ": keepalive") == 0 {
		t.Fatal("no pre-output keepalive was written")
	}
	before := strings.Count(body, ": keepalive")
	time.Sleep(40 * time.Millisecond)
	body = rec.Body.String()
	if !strings.Contains(body, `data: {"ok":true}`) {
		t.Fatalf("real write missing: %s", body)
	}
	if got := strings.Count(body, ": keepalive"); got != before {
		t.Fatalf("keepalive continued after the first real write: %d -> %d", before, got)
	}
}

func TestIdleKeepaliveEmitsDuringSilence(t *testing.T) {
	rec := httptest.NewRecorder()
	_, stop := startSSEIdleKeepalive(rec, rec, 10*time.Millisecond)
	defer stop()

	time.Sleep(45 * time.Millisecond)
	stop() // join the ticker before reading the recorder
	if n := strings.Count(rec.Body.String(), ": keepalive"); n < 2 {
		t.Fatalf("wrote %d idle comments over 45ms at 10ms, want at least 2", n)
	}
}

func TestIdleKeepaliveStaysQuietWhileDataFlows(t *testing.T) {
	rec := httptest.NewRecorder()
	k, stop := startSSEIdleKeepalive(rec, rec, 20*time.Millisecond)
	defer stop()

	var stopWriting atomic.Bool
	done := make(chan struct{})
	go func() {
		defer close(done)
		for !stopWriting.Load() {
			_, _ = k.Write([]byte("data: x\n\n"))
			time.Sleep(4 * time.Millisecond)
		}
	}()
	time.Sleep(60 * time.Millisecond)
	stopWriting.Store(true)
	<-done
	stop() // join the ticker before reading the recorder

	if n := strings.Count(rec.Body.String(), ": keepalive"); n != 0 {
		t.Fatalf("wrote %d comments while data was flowing every 4ms", n)
	}
}

func TestMeetHoldDeadline(t *testing.T) {
	now := time.Now()
	if meetHoldDeadline(now, time.Time{}, false) {
		t.Fatal("no hold, no deadline")
	}
	if meetHoldDeadline(now, now, true) {
		t.Fatal("held at t0 must not meet the deadline")
	}
	if !meetHoldDeadline(now.Add(maxPreReleaseHold), now, true) {
		t.Fatal("held for maxPreReleaseHold must meet the deadline")
	}
	if !meetHoldDeadline(now.Add(2*maxPreReleaseHold), now, true) {
		t.Fatal("held past maxPreReleaseHold must meet the deadline")
	}
	if meetHoldDeadline(now.Add(maxPreReleaseHold-time.Nanosecond), now, true) {
		t.Fatal("held just under maxPreReleaseHold must not meet it")
	}
}

// TestStreamSSEHeldPrefixFlushesAfterOneSecond: a stream that never
// releases (role-only preamble only) must still flush the held events to
// the client after maxPreReleaseHold, so the client sees an update at
// least once per second. The held bytes must arrive BEFORE any later
// content (same ordering guarantee as the release flush).
func TestStreamSSEHeldPrefixFlushesAfterOneSecond(t *testing.T) {
	pre := `data: {"choices":[{"delta":{"role":"assistant","content":""}}]}` + "\n\n"
	content := `data: {"choices":[{"delta":{"content":"hello"}}]}` + "\n\n"
	// Interleave pre-release events so the hold clock starts early; the
	// content event arrives after the deadline, so the prefix is flushed
	// by the hold, then the content event releases normally.
	var sb strings.Builder
	sb.WriteString(pre)
	time.Sleep(maxPreReleaseHold + 50*time.Millisecond)
	sb.WriteString(content)
	sb.WriteString("data: [DONE]\n\n")

	buf := &bytes.Buffer{}
	flusher := &testFlusher{buf}
	p := &Proxy{}
	if _, _, _, err := p.streamSSE(flusher, flusher, strings.NewReader(sb.String()), "", nil); err != nil {
		t.Fatalf("streamSSE: %v", err)
	}
	out := buf.String()
	role := strings.Index(out, `"role":"assistant"`)
	firstContent := strings.Index(out, `"content":"hello"`)
	if role < 0 || firstContent < 0 {
		t.Fatalf("missing role or content in output:\n%s", out)
	}
	if role > firstContent {
		t.Fatalf("held role prefix emitted at %d AFTER first content at %d:\n%s", role, firstContent, out)
	}
}

// TestStreamSSEEarlyErrorStillDiscarded: the time-boxed hold must not
// weaken the discard guarantee -- an upstream error arriving before the
// hold deadline (and before any content) still discards the buffered
// prefix and returns the error for fallback.
func TestStreamSSEEarlyErrorStillDiscarded(t *testing.T) {
	pre := `data: {"choices":[{"delta":{"role":"assistant","content":""}}]}` + "\n\n"
	errEv := `data: {"error":{"message":"boom"}}` + "\n\n"
	buf := &bytes.Buffer{}
	flusher := &testFlusher{buf}
	p := &Proxy{}
	errStream := pre + errEv
	_, _, _, err := p.streamSSE(flusher, flusher, strings.NewReader(errStream), "", nil)
	if err == nil {
		t.Fatal("want error from pre-release SSE error event")
	}
	if buf.Len() != 0 {
		t.Fatalf("client saw %d bytes before the discarded error, want 0:\n%s", buf.Len(), buf.String())
	}
}

// TestIdleKeepaliveMaxGapStaysWithinInterval pins the Round 60
// reset-on-write timer: a real write landing just after a tick used
// to push the first silence comment to just under 2x interval (the
// ticker poll compared tick time against the last write). With the
// one-shot timer re-armed on every write, every inter-comment gap --
// including the first write-to-comment gap -- stays within one
// interval (plus a small scheduling allowance). The writer records
// arrival times through a channel so the test measures real gaps at
// the writer, not a body snapshot after the fact.
func TestIdleKeepaliveMaxGapStaysWithinInterval(t *testing.T) {
	type timed = timedEvent
	ch := make(chan timed, 64)
	rec := &timedWriter{ch: ch}
	k, stop := startSSEIdleKeepalive(rec, rec, 20*time.Millisecond)
	defer stop()

	// A real write at t0 (just after construction, i.e. "just after
	// the old ticker's would-be tick"), then silence. The first
	// comment must land within ~1.3x interval of the write, not ~2x.
	start := time.Now()
	if _, err := k.Write([]byte("data: x\n\n")); err != nil {
		t.Fatalf("write: %v", err)
	}
	var gaps []time.Duration
	prev := start
	deadline := start.Add(200 * time.Millisecond)
	for {
		select {
		case ev := <-ch:
			if strings.Contains(ev.data, "data:") {
				continue // the seed write itself
			}
			gaps = append(gaps, ev.at.Sub(prev))
			prev = ev.at
			if len(gaps) >= 4 {
				break
			}
		case <-time.After(time.Until(deadline)):
			t.Fatalf("only %d comments in 200ms at 20ms interval (gaps %v)", len(gaps), gaps)
		}
		if len(gaps) >= 4 {
			break
		}
	}
	for i, g := range gaps {
		if g > 30*time.Millisecond {
			t.Fatalf("gap %d = %v, want <= 1.5x interval (30ms) -- the ticker poll allowed ~2x", i, g)
		}
	}
}

// timedWriter stamps each write with its arrival time and forwards it
// to the test over a channel. Flush is a no-op (the channel is the
// observation point).
type timedEvent struct {
	at   time.Time
	data string
}

type timedWriter struct {
	ch chan timedEvent
}

func (w *timedWriter) Write(p []byte) (int, error) {
	w.ch <- timedEvent{time.Now(), string(p)}
	return len(p), nil
}

func (w *timedWriter) Flush() {}

// TestStackedKeepalivesKeepOneSecondCadence: with BOTH keepalives active
// (handler-level idle + per-attempt prefill), comments must land at the
// 1s-interval cadence, not every other tick. Before the suppression
// wiring two independent writers each reset the other's silence clock
// and comments arrived every 2x interval on long prefills.
func TestStackedKeepalivesKeepOneSecondCadence(t *testing.T) {
	rec := httptest.NewRecorder()
	// Outer (handler-level) idle keepalive -- the one with a silence clock.
	outer, stopOuter := startSSEIdleKeepalive(rec, rec, 20*time.Millisecond)
	defer stopOuter()
	// Inner (per-attempt prefill) keepalive writing through the outer.
	inner, stopInner := startSSEKeepalive(outer, rec, 20*time.Millisecond)
	// Wire the suppression hook under the idle writer's lock, exactly as
	// StreamToClient does for the handler-level idle writer.
	outer.mu.Lock()
	outer.suppress = inner.active
	outer.mu.Unlock()
	inner.onWrite = outer.markWrite

	// Simulate the prefill window: no real writes for ~110ms.
	time.Sleep(110 * time.Millisecond)
	stopInner()
	stopOuter() // join both tickers before reading the recorder
	if n := strings.Count(rec.Body.String(), ": keepalive"); n < 3 || n > 8 {
		t.Fatalf("stacked keepalives wrote %d comments over 110ms at 20ms, want ~5 (one cadence)", n)
	}
}
