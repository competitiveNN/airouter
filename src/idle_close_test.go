package main

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"
)

// TestIdleCloseIsIdempotent pins the Close/onIdle idempotency the atomic
// `closed` Swap preserves: the underlying reader is closed EXACTLY once,
// whether Close races the idle timer or is called twice. The pre-atomic
// code had the same guarantee (bool guard under mu); this test is the
// regression guard for that invariant now that `closed` is an atomic.Bool.
func TestIdleCloseIsIdempotent(t *testing.T) {
	newCloser := func() (*countingCloser, *int32) {
		var n int32
		return &countingCloser{n: &n}, &n
	}

	// Close twice before the timer can fire: the second Close must be a
	// no-op, leaving the underlying Close at 1.
	rc, n := newCloser()
	i := newIdleTimeoutReader(rc, time.Hour)
	if err := i.Close(); err != nil {
		t.Fatalf("first Close: %v", err)
	}
	if err := i.Close(); err != nil {
		t.Fatalf("second Close: %v", err)
	}
	if got := atomic.LoadInt32(n); got != 1 {
		t.Fatalf("double Close: underlying Close called %d times, want 1", got)
	}

	// A reader closed by Close then left to idle: the timer is stopped, so
	// onIdle must NOT fire a second close.
	rc2, n2 := newCloser()
	i2 := newIdleTimeoutReader(rc2, 40*time.Millisecond)
	_ = i2.Close()
	time.Sleep(80 * time.Millisecond)
	if got := atomic.LoadInt32(n2); got != 1 {
		t.Fatalf("close then idle: underlying Close = %d, want 1 (Close stops the timer, onIdle must not fire)", got)
	}

	// A reader left to idle (not Close-d): onIdle closes exactly once, and
	// a second idle window must not double-close.
	rc3, n3 := newCloser()
	i3 := newIdleTimeoutReader(rc3, 40*time.Millisecond)
	time.Sleep(80 * time.Millisecond)
	if got := atomic.LoadInt32(n3); got != 1 {
		t.Fatalf("one idle: underlying Close = %d, want 1", got)
	}
	time.Sleep(80 * time.Millisecond)
	if got := atomic.LoadInt32(n3); got != 1 {
		t.Fatalf("two idles: underlying Close = %d, want 1 (onIdle fires once)", got)
	}
	_ = i3.Close() // close after idle: no-op, still 1
	if got := atomic.LoadInt32(n3); got != 1 {
		t.Fatalf("close after idle: underlying Close = %d, want 1", got)
	}
}

type countingCloser struct {
	n *int32
}

func (c *countingCloser) Read(p []byte) (int, error) { return 0, errors.New("idle close probe") }
func (c *countingCloser) Close() error               { atomic.AddInt32(c.n, 1); return nil }
