package main

import (
	"bufio"
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"log"
	"math"
	"math/bits"
	"math/rand/v2"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// StreamAttemptOptions carries the per-request interruption controls for one
// streaming attempt. The zero value preserves the proxy's own defaults, so
// existing callers and tests do not need to supply anything.
type StreamAttemptOptions struct {
	// MaxIdleTimeout is the longest the client may see no output while this
	// attempt is active. It is clamped by the caller to the interruption
	// budget that is left.
	MaxIdleTimeout time.Duration
	// OnProgress is called whenever bytes reach the client. The gateway uses
	// it to start a fresh interruption window and to release the attempt's
	// connection/first-output deadline once output has started.
	OnProgress func()
	// OnFirstOutput, when non-nil, is called ONCE per attempt as soon as the
	// upstream's first content-bearing event reaches the client: the point
	// where the session has produced its first token. It is NOT called for
	// keepalives, role-only preambles, or a stream that ends with [DONE] and
	// no content. The gateway uses it to decide whether the model is actually
	// producing tokens for the session, so a chain that refuses every attempt
	// never shows up as inflight.
	OnFirstOutput func()
	// Direct forces this attempt to skip the proxy pool even when the provider
	// is configured to use it. The fallback loop sets it to retry the same
	// endpoint without the middleman after a proxy failure.
	Direct bool
	// Reasoning, when non-nil, receives the reasoning content of this attempt.
	// The chat fallback replays it as `reasoning_content` on the assistant
	// message it appends: Command Code's thinking models reject a replayed
	// assistant message without it ("Missing required parameter:
	// 'messages[N].reasoning_content'"), so a mid-stream failover died on
	// arrival at the one provider that could have continued the answer.
	Reasoning *strings.Builder

	// AllowLongPrefill lets the attempt exceed the normal 30s interruption
	// ceiling. It exists for the Command Code shim: a very large prompt spends
	// more than 30s in prefill before the first event, and clamping it produced
	// a guaranteed 502. The caller must also pass a size-derived timeout; this
	// flag only removes the ceiling, it does not invent a budget.
	AllowLongPrefill bool

	// KeepaliveInterval, when > 0, writes an SSE comment to the client on this
	// cadence while the attempt is waiting for its first client-visible byte.
	// A long prefill is otherwise indistinguishable from a dead connection to
	// the client's low-speed timeout. Keepalives stop at the first real write.
	KeepaliveInterval time.Duration

	// Scan, when non-nil and valid, is the handler's cached top-level scan of
	// body (see bodyScan). buildRequest reuses it for the OpenCode
	// conversation anchor instead of re-scanning the whole document per
	// attempt. Nil falls back to a fresh scan.
	Scan *bodyScan
	// ToolsSchema, when non-nil, is the client's tool definitions parsed
	// from the request body (see parseToolSchemas). The Step-5 patch uses
	// it to coerce XML parameter values to their declared JSON types; nil
	// means strings. Other patches ignore it.
	ToolsSchema *toolSchemaSet
	// CCParts, when non-nil, is the request's Command Code envelope parts
	// prepared once from the ORIGINAL client body (see ccPrepareEnvelope):
	// the expensive whole-body decode+convert runs once per request instead
	// of once per fallback attempt, and buildRequest only marshals the
	// per-attempt assembly. buildRequest falls back to preparing from the
	// attempt body when nil (single-attempt paths, tests). Body-version
	// discipline, like Scan: CCParts is valid only for the exact bytes it was
	// prepared from -- the stream walk rebuilds bodies mid-stream (partial
	// replay), so it must drop the field there and let the attempt re-prepare.
	CCParts *ccEnvelopeParts
}

// progressWriter observes successful writes to the client. It is deliberately
// a writer wrapper rather than a callback threaded through every SSE write
// site: the chat stream has several distinct write paths (buffered release,
// direct deltas, synthesized tool calls, and the final sentinel), and missing
// one would leave the client-visible watchdog running while output was in
// fact flowing.
type progressWriter struct {
	w        io.Writer
	progress func()
}

func (w *progressWriter) Write(p []byte) (int, error) {
	n, err := w.w.Write(p)
	if n > 0 && w.progress != nil {
		w.progress()
	}
	return n, err
}

// keepaliveWriter writes SSE comments until the first real byte is written.
// The stop function is idempotent and blocks until the ticker goroutine has
// exited, so no keepalive can interleave with the first event or with an error
// body written after the attempt returns.
type keepaliveWriter struct {
	w    io.Writer
	stop func()
	once sync.Once
	// active reports whether the prefill keepalive is still running and
	// stamps the shared last-write clock on its own comments, so the
	// handler-level idle keepalive does not double-suppress with it
	// (two independent 1s writers each reset the other's silence clock,
	// landing comments every 2s instead of 1s).
	active  func() bool
	onWrite func()
}

func (k *keepaliveWriter) Write(p []byte) (int, error) {
	k.once.Do(k.stop)
	n, err := k.w.Write(p)
	if n > 0 && k.onWrite != nil {
		k.onWrite()
	}
	return n, err
}

// startSSEKeepalive returns a writer that emits ": keepalive\n\n" every
// interval until its first Write, plus the stop function (safe to call more
// than once). A nil flusher or a non-positive interval disables it.
func startSSEKeepalive(w io.Writer, flusher http.Flusher, interval time.Duration) (*keepaliveWriter, func()) {
	if interval <= 0 || flusher == nil {
		return &keepaliveWriter{w: w, stop: func() {}}, func() {}
	}
	stopCh := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-stopCh:
				return
			case <-t.C:
				if _, err := io.WriteString(w, ": keepalive\n\n"); err != nil {
					return
				}
				flusher.Flush()
			}
		}
	}()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			close(stopCh)
			<-done
		})
	}
	kw := &keepaliveWriter{w: w, stop: stop}
	kw.active = func() bool {
		select {
		case <-stopCh:
			return false
		default:
			return true
		}
	}
	// When this writer wraps the handler-level idle keepalive, the two
	// tickers would otherwise suppress each other (each comment resets
	// the other's silence clock, landing comments every 2x interval).
	// Detect the nesting here, at construction: hand the outer writer
	// this writer's liveness as its suppressor and this writer the
	// outer's clock-stamp hook.
	if outer, ok := w.(*idleKeepaliveWriter); ok {
		outer.suppress = kw.active
		kw.onWrite = outer.markWrite
	}
	return kw, stop
}

// keepaliveResponseWriter is an http.ResponseWriter whose body writes go
// through a keepaliveWriter, so the pre-output keepalive stops on the first
// real byte (content, an SSE error, or a "reconnecting" comment) and cannot
// interleave with it.
type keepaliveResponseWriter struct {
	http.ResponseWriter
	keepalive *keepaliveWriter
}

func (k keepaliveResponseWriter) Write(p []byte) (int, error) { return k.keepalive.Write(p) }

// idleKeepaliveWriter serializes every client write and emits an SSE comment
// whenever the stream has been silent for a full interval. Unlike the one-shot
// pre-output keepalive, it keeps covering the stream for its whole lifetime,
// which also covers a long prefill and a mid-stream stall.
//
// The interval must stay well below the client's per-read timeout (maki:
// 30s). Without this, silence is indistinguishable from a dead connection and
// surfaces as "connection error" even though the gateway is still working.
// maxPreReleaseHold bounds how long streamSSE may hold the pre-release
// prefix (role-only / reasoning-only openers) before flushing it to the
// client. The hold exists so an early upstream error can be discarded
// before the client sees anything, but a long reasoning preamble must
// not delay the first visible byte: the client sees an update at least
// once a second. meetHoldDeadline is the pure decision, unit-tested.
const maxPreReleaseHold = time.Second

func meetHoldDeadline(now, heldSince time.Time, held bool) bool {
	return held && !now.Before(heldSince.Add(maxPreReleaseHold))
}

type idleKeepaliveWriter struct {
	w        io.Writer
	flusher  http.Flusher
	interval time.Duration
	mu       sync.Mutex
	last     time.Time
	// suppress, when set, reports that another keepalive writer owns the
	// cadence (the per-attempt prefill keepalive); this ticker then stays
	// quiet until that writer stops.
	suppress func() bool
	// resetCh carries "a real byte just landed" to the timer goroutine,
	// which re-arms for a full interval so the next comment is never
	// more than one interval after the last byte. Buffered 1, drained
	// by the goroutine: concurrent writes coalesce into one re-arm.
	resetCh chan struct{}
}

// markWrite stamps the shared activity clock; the inner prefill
// keepalive calls it through keepaliveWriter.onWrite so both writers
// agree on when the client last saw a byte. It also asks the timer
// goroutine to re-arm for a full interval: the re-arm is what bounds
// the first post-write silence gap to one interval, not two.
func (k *idleKeepaliveWriter) markWrite() {
	k.mu.Lock()
	k.last = time.Now()
	k.mu.Unlock()
	k.pokeReset()
}

// pokeReset signals the timer goroutine without blocking: at most one
// pending re-arm is needed, and the goroutine drains it promptly.
func (k *idleKeepaliveWriter) pokeReset() {
	if k.resetCh == nil {
		return
	}
	select {
	case k.resetCh <- struct{}{}:
	default:
	}
}

// startSSEIdleKeepalive wraps w. stop is idempotent and waits for the ticker
// goroutine to exit, so no comment can be written after the handler returns.
func startSSEIdleKeepalive(w io.Writer, flusher http.Flusher, interval time.Duration) (*idleKeepaliveWriter, func()) {
	k := &idleKeepaliveWriter{w: w, flusher: flusher, interval: interval, last: time.Now(), resetCh: make(chan struct{}, 1)}
	if interval <= 0 || flusher == nil {
		return k, func() {}
	}
	stopCh := make(chan struct{})
	done := make(chan struct{})
	// A one-shot timer, reset on every real write and on each emitted
	// comment, replaces the old ticker poll (Round 60): the poll
	// compared the tick time against the last write, so a real write
	// landing just after a tick pushed the first silence comment to
	// just under 2x interval. The timer fires exactly one interval
	// after the last byte, so the "at least once per second" contract
	// holds on the first gap too, not only in steady state. A write
	// during a suppressed (prefill-owned) window still restamps the
	// clock; the timer then re-arms for a full interval instead of
	// polling through the suppression.
	go func() {
		defer close(done)
		var timer *time.Timer
		var timerCh <-chan time.Time
		arm := func(d time.Duration) {
			if timer == nil {
				timer = time.NewTimer(d)
			} else {
				if !timer.Stop() {
					select {
					case <-timer.C:
					default:
					}
				}
				timer.Reset(d)
			}
			timerCh = timer.C
		}
		arm(interval)
		defer func() {
			if timer != nil {
				timer.Stop()
			}
		}()
		for {
			select {
			case <-stopCh:
				return
			case <-k.resetCh:
				arm(interval)
			case now := <-timerCh:
				k.mu.Lock()
				// While an inner prefill keepalive is running it owns the
				// 1s cadence; emitting here as well would reset its
				// ticker-visible activity and halve the rate (see
				// keepaliveWriter.active). The suppress hook is installed
				// under the same lock from StreamToClient, so reading it
				// here is race-free.
				sup := k.suppress
				k.mu.Unlock()
				if sup != nil && sup() {
					arm(interval)
					continue
				}
				k.mu.Lock()
				if now.Sub(k.last) >= interval {
					if _, err := io.WriteString(k.w, ": keepalive\n\n"); err != nil {
						k.mu.Unlock()
						return
					}
					k.flusher.Flush()
					k.last = now
				}
				k.mu.Unlock()
				arm(interval)
			}
		}
	}()
	var once sync.Once
	stop := func() {
		once.Do(func() {
			close(stopCh)
			<-done
		})
	}
	return k, stop
}

// Write records the write before returning, so the timer measures
// silence from the last real byte (content, an SSE error, or a
// reconnecting comment), and re-arms for a full interval.
func (k *idleKeepaliveWriter) Write(p []byte) (int, error) {
	k.mu.Lock()
	n, err := k.w.Write(p)
	if n > 0 {
		k.last = time.Now()
	}
	k.mu.Unlock()
	if n > 0 {
		k.pokeReset()
	}
	return n, err
}

type idleKeepaliveResponseWriter struct {
	http.ResponseWriter
	keepalive *idleKeepaliveWriter
}

func (k idleKeepaliveResponseWriter) Write(p []byte) (int, error) { return k.keepalive.Write(p) }

type Proxy struct {
	client *http.Client
	// baseTransport is the shared transport. An attempt that needs its own
	// header-timeout budget clones it. NOTE that http.Transport.Clone does
	// NOT share the connection pool with the original: the clone gets a fresh
	// pool and re-establishes its connections, so a clone costs pooling. That
	// is unavoidable here because ResponseHeaderTimeout has no per-request
	// equivalent -- bounding a request context would also bound the body,
	// which a long generation must not be.
	baseTransport *http.Transport

	// ccTransport/ccClient route Command Code upstream traffic through
	// the HTTP CONNECT proxy named by CC_UPSTREAM_PROXY
	// (commandcode-proxy issue #18). Both are nil -- and every accessor
	// below falls back to the direct client/transport -- when the env
	// var is unset or unparsable, so the default path is byte-for-byte
	// the direct one.
	ccTransport *http.Transport
	ccClient    *http.Client

	// longClient/longTransport are the direct path for a large-context attempt,
	// with a response-header budget large enough to cover prefill. The
	// per-request context/attempt timer still bounds every attempt, so a short
	// request cannot wait longer than its own budget merely because this
	// transport's header timeout is larger.
	longClient    *http.Client
	longTransport *http.Transport

	// opencodeTransport/opencodeLongTransport are the direct paths for
	// opencode endpoints. The opencode free tier fingerprints the CLIENT's
	// TLS stack: Go's own handshake is refused with 429 FreeUsageLimitError
	// even when the request is byte-identical to the official client's, so
	// these dial with the official client's fingerprint (see
	// opencode_tls.go). Every other provider keeps the standard stack.
	opencodeTransport     *http.Transport
	opencodeLongTransport *http.Transport

	// protocolFor resolves an endpoint's effective protocol, consulting the
	// router's learned map. Injected after construction for the same reason
	// metrics is: the proxy is built before the router exists.
	protocolMu        sync.RWMutex
	protocolFn        func(*ModelEndpoint) protocol
	config            *atomic.Pointer[Config]
	toolCalls         atomic.Bool
	streamIdleTimeout time.Duration
	// metrics is the shared collector, set after construction (the gateway
	// owns the instance, and the proxy is built before the gateway exists).
	// Guarded by metricsMu because SetMetrics runs on the main goroutine
	// while streamSSE reads it from request goroutines.
	metricsMu sync.RWMutex
	metrics   *Metrics

	// upstreamSlots bounds concurrent upstream attempts. nil/disabled when
	// cap is 0 (unlimited). Acquired by acquireUpstream.
	upstreamSlots chan struct{}
	// maxUpstreamConcurrency is the configured cap (0 = unlimited).
	maxUpstreamConcurrency int

	// Request coalescing: deduplicates identical concurrent requests.
	coalesceMu sync.Mutex
	coalescers map[string]*coalescedCall

	// Proxy pool wiring. Guarded by proxyMu.
	proxyMu  sync.RWMutex
	proxySvc *ProxyService
}

// SetMetrics attaches the shared metrics collector to the proxy so stream-level
// signals (SSE comment routing) are recorded. Nil disables recording, which is
// the case for the many unit tests that build a bare &Proxy{}.
// SetProtocolResolver wires the router's learned-protocol lookup.
// SetProtocolResolver wires the router's learned-protocol lookup.
func (p *Proxy) SetProtocolResolver(fn func(*ModelEndpoint) protocol) {
	p.protocolMu.Lock()
	p.protocolFn = fn
	p.protocolMu.Unlock()
}

// effectiveProtocol is the protocol this attempt should use.
func (p *Proxy) effectiveProtocol(ep *ModelEndpoint) protocol {
	if p == nil {
		return protocolChatCompletions
	}
	p.protocolMu.RLock()
	fn := p.protocolFn
	p.protocolMu.RUnlock()
	if fn == nil {
		return ep.UpstreamProtocol()
	}
	return fn(ep)
}

// proxyTries resolves this endpoint's proxy budget: the maximum number of
// different proxies to try before the endpoint gives up. 0 means a direct
// connection (no proxy).
func (p *Proxy) proxyTries(ep *ModelEndpoint) int {
	// Command Code upstreams never route through the proxy pool: the
	// protocol has its own auth model and the proxy pool is not used.
	if p != nil && p.effectiveProtocol(ep) == protocolCommandCode {
		return 0
	}
	// mandatory_index is 1-based: proxying is mandatory only from that API
	// key onwards. Keys before the threshold go direct (no proxy attempt),
	// so an explicit per-endpoint Proxy override still wins.
	if ep.Proxy <= 0 && p != nil && p.config != nil {
		if cfg := p.config.Load(); cfg != nil {
			if provider, ok := cfg.Providers[ep.Provider]; ok {
				if provider.Proxies.MandatoryIndex > 0 && ep.APIKeyIndex < provider.Proxies.MandatoryIndex-1 {
					return 0
				}
			}
		}
	}
	if ep.Proxy > 0 {
		return ep.Proxy
	}
	if p == nil || p.config == nil {
		return 0
	}
	cfg := p.config.Load()
	if cfg == nil {
		return 0
	}
	provider, ok := cfg.Providers[ep.Provider]
	if !ok || provider.Proxies.Retries <= 0 {
		return 0
	}
	return provider.Proxies.Retries
}

// maxProxiedBodyBytes is the largest request body an attempt may send through
// a pool proxy. Rotation exists to change the source IP for rate limits; a
// free proxy that cannot carry a prefill-sized upload costs the whole attempt
// budget and returns nothing. Measured 2026-11-03: a 331k-token `smart`
// request went through 165.154.162.73:8888, timed out after 25s of a 30s
// budget, and the request 503'd. The same body DIRECT to the same kilocode
// model answered in ~1s at 134KB and ~3s at 600KB.
//
// 256KB: the limit used to be 64KB, which pushed dense code/tool JSON bodies
// (measured around 84KB) out of the proxy pool and produced a steady stream
// of "body exceeds ...; sending direct" fallbacks. 256KB keeps those requests
// on the rotating proxies while still routing truly prefill-sized uploads
// direct. Token counts and body bytes diverge (dense code/tool JSON is ~2
// bytes per token), so the cut is a body-byte budget, not a token estimate.
const maxProxiedBodyBytes = 256 << 10

// Package-level byte slices for the streaming hot path. Converting a string
// constant at a call site that crosses an interface boundary allocates per
// call; these are shared instead.
var (
	newlineBytes     = []byte("\n")
	sseDoubleNewline = []byte("\n\n")
	sseDoneEvent     = []byte("data: [DONE]\n\n")
	colonBytes       = []byte(":")

	needleError     = []byte(`"error"`)
	needleUsage     = []byte(`"usage"`)
	needleToolCalls = []byte(`"tool_calls"`)
	needleMessage   = []byte(`"message"`)
	// The three fields that carry model output. A delta that carries only
	// these still means the upstream is producing: the stream watchdog is fed
	// by them even when the event is buffered or suppressed client-side.
	needleContent          = []byte(`"content"`)
	needleReasoning        = []byte(`"reasoning"`)
	needleReasoningContent = []byte(`"reasoning_content"`)
	needleReasoningText    = []byte(`"reasoning_text"`)

	// The same needles as they appear INSIDE a JSON string value, where the
	// quotes are escaped: {"id":"\"error\" is quoted text"}. A needle that
	// occurs only there is text, not a field, but the scan reports it anyway:
	// a hit only admits the caller to its full check, so an extra hit costs a
	// decode while a miss would cost correctness.
	needleErrorEsc     = []byte(`error\"`)
	needleUsageEsc     = []byte(`usage\"`)
	needleToolCallsEsc = []byte(`tool_calls\"`)
)

// scanKeyNeedles reports which of the suspicious JSON keys occur in raw, in
// one memchr-driven pass. All the needles start with a quote, so walking
// every '"' and checking the bytes that follow examines each candidate key
// once instead of scanning the whole event once per needle.
//
// A quoted occurrence is a FIELD only when what follows the needle is a colon;
// when it is the end of the object or the next field, the needle is a string
// VALUE -- {"id":"error"} names no error field, {"error":{...}} does. It is a
// conservative pre-filter for the streaming hot path: a miss is definitive (no
// field of that name exists), a hit only admits the caller to its full check.
//
// hasTokens covers the content / reasoning / tool_calls families: the fields
// that may carry model output. Presence alone is only a cheap pre-filter; an
// empty content field is not output (see sseEventCarriesModelOutput).
// hasMessage is the flat-error family's key (the Responses gate's second
// needle); the chat path ignores it.
func scanKeyNeedles(raw []byte) (hasError, hasUsage, hasToolCalls, hasTokens, hasMessage bool) {
	return scanKeyNeedlesWant(raw, true)
}

// scanKeyNeedlesWant is scanKeyNeedles with a caller-chosen early-exit set.
// wantMessage=false drops "message" from the exit condition (the 'm' arm
// still records hits): every chat caller discards hasMessage, and requiring
// it made the walk run to EOF on any event naming no "message" key — the
// common chunk. The four consumed flags are identical either way.
func scanKeyNeedlesWant(raw []byte, wantMessage bool) (hasError, hasUsage, hasToolCalls, hasTokens, hasMessage bool) {
	// A single memchr pass over every '"' in the event. The common case is a
	// content chunk whose keys are all benign; the walk below only ever
	// descends into the needle check when the byte after a quote names a
	// suspicious family, so a content-only event costs quote positions, not
	// comparisons.
	//
	// Short events take a word-at-a-time quote finder instead: a chunk is
	// ~100-200 bytes with a quote every dozen bytes, so the memchr call
	// setup per quote costs more than the scan itself. Past the threshold
	// the finder switches back to memchr, which clears long string values
	// at memory bandwidth the scalar word loop cannot match (measured
	// ~100x slower on a 2KB event).
	findQuote := func(b []byte) int {
		if len(b) <= 256 {
			return indexQuoteSWAR(b)
		}
		return bytes.IndexByte(b, '"')
	}
	for i := 0; i < len(raw); {
		j := findQuote(raw[i:])
		if j < 0 {
			return
		}
		i += j
		// Every needle starts with a different letter, so the byte after the
		// quote picks the one candidate family instead of comparing against
		// all seven. The quoted form and the escaped form are mutually
		// exclusive: the quoted one starts with the quote itself, the escaped
		// one with the letter.
		//
		// Once a family is proven present its flag is set and never cleared,
		// so later hits of the same family cost nothing: skip the prefix
		// compare entirely. The early return already fired when all four
		// are known, so this only saves work in the common "everything but
		// one flag" tail.
		if i+1 < len(raw) {
			switch raw[i+1] {
			case 'e':
				if !hasError {
					if bytes.HasPrefix(raw[i:], needleError) {
						if needleIsJSONKey(raw[i+len(needleError):]) {
							hasError = true
						}
					} else if escapedNeedle(raw, i) && bytes.HasPrefix(raw[i+1:], needleErrorEsc) {
						hasError = true
					}
				}
			case 'u':
				if !hasUsage {
					if bytes.HasPrefix(raw[i:], needleUsage) {
						if needleIsJSONKey(raw[i+len(needleUsage):]) {
							hasUsage = true
						}
					} else if escapedNeedle(raw, i) && bytes.HasPrefix(raw[i+1:], needleUsageEsc) {
						hasUsage = true
					}
				}
			case 't':
				if !hasToolCalls {
					if bytes.HasPrefix(raw[i:], needleToolCalls) {
						if needleIsJSONKey(raw[i+len(needleToolCalls):]) {
							hasToolCalls = true
						}
					} else if escapedNeedle(raw, i) && bytes.HasPrefix(raw[i+1:], needleToolCallsEsc) {
						hasToolCalls = true
					}
				}
			case 'c':
				if !hasTokens {
					if bytes.HasPrefix(raw[i:], needleContent) {
						if needleIsJSONKey(raw[i+len(needleContent):]) {
							hasTokens = true
						}
					}
				}
			case 'm':
				if !hasMessage {
					if bytes.HasPrefix(raw[i:], needleMessage) {
						if needleIsJSONKey(raw[i+len(needleMessage):]) {
							hasMessage = true
						}
					}
				}
			case 'r':
				if !hasTokens {
					switch {
					case bytes.HasPrefix(raw[i:], needleReasoning):
						if needleIsJSONKey(raw[i+len(needleReasoning):]) {
							hasTokens = true
						}
					case bytes.HasPrefix(raw[i:], needleReasoningContent):
						if needleIsJSONKey(raw[i+len(needleReasoningContent):]) {
							hasTokens = true
						}
					case bytes.HasPrefix(raw[i:], needleReasoningText):
						if needleIsJSONKey(raw[i+len(needleReasoningText):]) {
							hasTokens = true
						}
					}
				}
			}
		}
		if hasError && hasUsage && hasToolCalls && hasTokens && (hasMessage || !wantMessage) {
			return
		}
		i++
	}
	return
}

// escapedNeedle reports whether the quote at raw[i] closes an escape sequence,
// which is the only place a quoted needle can hide inside a string value.
func escapedNeedle(raw []byte, i int) bool {
	return i > 0 && raw[i-1] == '\\'
}

// indexQuoteSWAR returns the offset of the next '"' in b, or -1. It scans
// eight bytes at a time with the classic zero-byte test on b XOR the
// broadcast quote byte. Only called on short slices (see scanKeyNeedles).
// The hit word resolves the lane with TrailingZeros instead of the
// scalar rescan: identical verdict, one instruction less per hit.
func indexQuoteSWAR(b []byte) int {
	const ones = 0x0101010101010101
	const highs = 0x8080808080808080
	const quote = uint64('"') * ones
	base := 0
	for len(b) >= 8 {
		z := binary.LittleEndian.Uint64(b) ^ quote
		if hit := (z - ones) &^ z & highs; hit != 0 {
			return base + (bits.TrailingZeros64(hit) >> 3)
		}
		b = b[8:]
		base += 8
	}
	for k, c := range b {
		if c == '"' {
			return base + k
		}
	}
	return -1
}

// needleIsJSONKey reports whether the needle occurrence is a JSON KEY rather
// than a string VALUE: a key is followed by a colon, a value by the end of the
// object or by the next field.
func needleIsJSONKey(tail []byte) bool {
	i := 0
	for i < len(tail) && (tail[i] == ' ' || tail[i] == '\t') {
		i++
	}
	if i == len(tail) {
		return false
	}
	switch tail[i] {
	case ',', '}', ']':
		return false
	}
	return true
}

// proxyAllowedForBody reports whether an attempt carrying a body of n bytes
// may use the proxy pool. Large prefill uploads go direct.
func proxyAllowedForBody(n int) bool { return n <= maxProxiedBodyBytes }

// SetProxyService wires the proxy pool into the Proxy. Endpoints whose
// resolved proxy budget is greater than 0 route upstream traffic through a
// proxy from the pool, where that budget comes from the endpoint's own proxy
// value or, by default, its provider's. Nil disables proxying (direct
// connections only).
func (p *Proxy) SetProxyService(svc *ProxyService) {
	p.proxyMu.Lock()
	p.proxySvc = svc
	p.proxyMu.Unlock()
}

// MarkProxyDown puts a proxy into cooldown so it is skipped by pick() until
// the cooldown expires. Used when a proxied request fails at the transport
// layer so the proxy (not the endpoint) takes the penalty.
func (p *Proxy) MarkProxyDown(proxyURL string, d time.Duration) {
	p.proxyMu.RLock()
	svc := p.proxySvc
	p.proxyMu.RUnlock()
	if svc != nil {
		svc.MarkDown(proxyURL, d)
	}
}

func (p *Proxy) BlacklistProxy(proxyURL string) {
	p.proxyMu.RLock()
	svc := p.proxySvc
	p.proxyMu.RUnlock()
	if svc != nil {
		svc.Blacklist(proxyURL)
	}
}
func (p *Proxy) MarkProxyBlacklisted(proxyURL string) { p.BlacklistProxy(proxyURL) }
func (p *Proxy) IsProxyBlacklisted(proxyURL string) bool {
	p.proxyMu.RLock()
	svc := p.proxySvc
	p.proxyMu.RUnlock()
	if svc == nil {
		return false
	}
	return svc.IsBlacklisted(proxyURL)
}

func (p *Proxy) ProxySourceStats() []ProxySourceStat {
	p.proxyMu.RLock()
	svc := p.proxySvc
	p.proxyMu.RUnlock()
	if svc == nil {
		return nil
	}
	return svc.ProxySourceStats()
}

// ProxyTorStatus snapshots the Tor-backed proxy pool for the dashboard. A
// nil service means Tor mode is not in use: Enabled stays false.
func (p *Proxy) ProxyTorStatus() TorStatus {
	p.proxyMu.RLock()
	svc := p.proxySvc
	p.proxyMu.RUnlock()
	if svc == nil {
		return TorStatus{}
	}
	return svc.TorStatus()
}

// MarkProxyReady records that a proxy was just proven usable, so it counts
// against the ready-pool requirement. Called only on a real success through the
// proxy, which is the strongest evidence available.
func (p *Proxy) MarkProxyReady(proxyURL string) {
	p.proxyMu.RLock()
	svc := p.proxySvc
	p.proxyMu.RUnlock()
	if svc != nil {
		svc.MarkReady(proxyURL)
	}
}

// attemptClient returns the client and the proxy (nil = direct) for one attempt
// to ep. Every proxy surface uses this so the streaming and non-streaming paths
// cannot drift on how, or whether, an attempt is proxied: a nil usedProxy means
// the attempt goes direct and the caller must not attribute faults to a proxy,
// while a non-nil one is what they credit on success and charge on a
// transport-layer failure.
//
// timeout, when non-zero, bounds this attempt's connection phases — dial, TLS
// handshake, response headers — by the request's own size-adjusted budget.
// Without it the shared transport's global 15s/30s values decide, so a provider
// that accepted the connection and then went silent held one attempt for 15s
// even though the request's budget said 5s: exactly the long consecutive
// failure a per-attempt budget exists to prevent. The timeouts are applied to a
// CLONE rather than to the shared transport, because mutating the shared one
// would change every other in-flight request.
// attemptClient selects the transport for one attempt and reports the proxy
// that will carry it.
//
// bodyLen is the request body size: it decides whether the proxy pool may
// carry this attempt at all, and that decision is what makes a
// mandatory-proxy provider's failure actionable. The returned error is
// non-nil exactly when the attempt cannot be made because the operator's
// mandatory-proxy rule forbids the only route that was available.
func (p *Proxy) attemptClient(ep *ModelEndpoint, timeout time.Duration, allowProxy bool, bodyLen int) (*http.Client, *ProxyInfo, *ProxyError) {
	client := p.client
	transport := p.baseTransport
	isCommandCode := p.effectiveProtocol(ep) == protocolCommandCode
	if isCommandCode {
		client = p.commandCodeClient()
		transport = p.commandCodeTransport()
	}
	// The opencode free tier refuses Go's TLS fingerprint, so its attempts
	// dial with the official client's one.
	isOpencode := isOpencodeProvider(ep.Provider) && p.opencodeTransport != nil
	if isOpencode {
		transport = p.opencodeTransport
	}
	var usedProxy *ProxyInfo
	if allowProxy && p.proxyTries(ep) > 0 {
		p.proxyMu.RLock()
		svc := p.proxySvc
		p.proxyMu.RUnlock()
		if svc != nil {
			if proxy := svc.pick(); proxy != nil {
				if tr := svc.TransportForCached(transport, proxy, timeout, isOpencode); tr != nil {
					// The transport is pooled for this proxy and reused by later
					// attempts instead of re-dialing. What used to be configured
					// per attempt -- the deadlines, the CONNECT-proxy rewiring
					// and the opencode TLS dialer -- was applied once at build
					// time, so nothing is rewritten under a concurrent user of
					// the same pool.

					client = &http.Client{Transport: tr}
					usedProxy = proxy
				} else {
					// No transport could be built for this proxy: the attempt
					// leaves the proxy path and no proxy is credited or blamed.
					log.Printf("[proxy] cannot build a transport for %s/%s proxy %s; trying direct",
						ep.Provider, ep.Model, redactProxyURL(proxy.URL))
				}
			} else {
				// The operator asked for a proxy and none can be used, so the
				// attempt goes direct. Deliberate (a request through a dead pool
				// still beats no request), never silent: upstream traffic
				// arriving from the gateway's own address is otherwise the only
				// symptom.
				log.Printf("[proxy] no usable proxy for %s/%s (pool=%d, ready=%d); trying direct",
					ep.Provider, ep.Model, svc.pool.len(), svc.ReadyCount())
			}
		}
	}

	// Enforce mandatory proxy routing: when the provider requires proxy routing
	// for the current API key index and no proxy was selected, fail the attempt
	// (nil client) so the caller advances the fallback chain instead of silently
	// going direct. This mirrors Forward, which does the same check inline.
	// attemptClient backs the two streaming surfaces (StreamToClient,
	// streamResponsesAttempt), both of which treat a nil client as "mandatory
	// proxy unavailable". The check must run after the selection block: a
	// non-empty pool whose pick() returns nil, or a transport that could not be
	// built, otherwise leaves usedProxy nil and would fall through to a direct
	// connection, defeating the mandatory flag.
	if usedProxy == nil && p.config != nil {
		if cfg := p.config.Load(); cfg != nil {
			if provider, ok := cfg.Providers[ep.Provider]; ok && provider.IsProxyMandatoryAt(ep.APIKeyIndex) {
				return nil, nil, p.mandatoryProxyRefusal(ep, bodyLen)
			}
		}
	}

	// The direct path reuses the shared pooled transport. Per-attempt
	// deadlines are applied via the request context, not per-transport
	// timeouts (see handleCompletion / handleStream and StreamToClient), so
	// the shared pool and its idle connections stay intact instead of being
	// re-dialed on every hop and every fallback attempt.
	if usedProxy == nil && transport != nil {
		if timeout > maxRequestAttemptTimeout && p.longClient != nil {
			// The shared transport caps the response-header wait at
			// maxRequestAttemptTimeout. Providers prefill before sending the
			// headers, so that cap would kill a large-context attempt long
			// before its own (larger) budget. The long client's per-attempt
			// context is still bounded by the caller's timeout.
			client = p.longClient
			if isOpencode {
				client = &http.Client{Transport: p.opencodeLongTransport}
			}
		} else {
			client = &http.Client{Transport: transport}
		}
	}
	return client, usedProxy, nil
}

// mandatoryProxyRefusal builds the error for an attempt the operator's
// mandatory-proxy rule forbids.
//
// The message names WHY no proxy carried the attempt, because the two causes
// need opposite operator actions: an empty pool means fix the pool, while a
// body over the proxy limit means this API key can never serve a request
// this large, no matter how healthy the pool is.
func (p *Proxy) mandatoryProxyRefusal(ep *ModelEndpoint, bodyLen int) *ProxyError {
	cause := "the proxy pool has no usable proxy"
	impossible := false
	if bodyLen > maxProxiedBodyBytes {
		cause = fmt.Sprintf("the request body is %d bytes, over the %d-byte proxy limit, so the proxy pool cannot carry it", bodyLen, maxProxiedBodyBytes)
		impossible = true
	}
	return &ProxyError{
		Proxy:           nil,
		NoProxyPossible: impossible,
		Err: fmt.Errorf("mandatory proxy routing enabled but no proxy available for %s/%s: %s",
			ep.Provider, ep.Model, cause),
	}
}

// logProxyUnavailable explains why an attempt cannot use the proxy pool.
//
// The message has to be accurate. The old wording claimed "sending ...
// direct" even when the attempt was REFUSED because the provider mandates
// proxy routing, and it blamed the body size on a direct retry whose body
// was perfectly small. That misdirection is what made 20,000 identical log
// lines unreadable: the operator could not tell a dead pool from a body
// that is too big to proxy from a retry that was direct on purpose.
func logProxyUnavailable(ep *ModelEndpoint, bodyLen int, direct bool) {
	switch {
	case direct:
		log.Printf("[proxy] retrying %s/%s direct after a proxy failure", ep.Provider, ep.Model)
	case bodyLen > maxProxiedBodyBytes:
		log.Printf("[proxy] body %d bytes exceeds the %d-byte proxy limit; %s/%s cannot use the proxy pool",
			bodyLen, maxProxiedBodyBytes, ep.Provider, ep.Model)
	}
}

// requiredProxyTries is how many proxies must be simultaneously ready: the sum
// of every enabled provider's proxy budget, plus any per-endpoint overrides.
//
// The sum, not the maximum, because different requests are routed to different
// providers, and each is allowed to spend its own budget of attempts on
// distinct proxies. With two providers configured `proxy: 3`, up to six
// distinct proxies can be needed at once, so six must be ready for that path to
// actually be usable rather than failing over to a direct connection.
func (p *Proxy) requiredProxyTries() int {
	if p == nil || p.config == nil {
		return 0
	}
	cfg := p.config.Load()
	if cfg == nil {
		return 0
	}
	total := 0
	for _, provider := range cfg.Providers {
		if provider.Proxies.Retries > 0 {
			total += provider.Proxies.Retries
		}
	}
	for _, model := range cfg.Models {
		for _, ep := range model.Chain {
			if ep.Proxy > 0 {
				total += ep.Proxy
			}
		}
	}
	return total
}

// UpdateRequiredReady pushes the current ready-pool requirement into the proxy
// service. Must be called at startup and on every config reload, or the
// requirement keeps the value it had when the process started.
func (p *Proxy) UpdateRequiredReady() {
	if p == nil {
		return
	}
	p.proxyMu.RLock()
	svc := p.proxySvc
	cfg := p.config.Load()
	p.proxyMu.RUnlock()
	if svc == nil {
		return
	}
	required := p.requiredProxyTries()
	if svc.TorMode() {
		if instances := svc.TorInstances(); required > instances {
			required = instances
		}
	}
	svc.SetRequiredReady(required)
	// Keep the readiness probe's target list in sync with the configured
	// providers, so proxies are verified against the real origins they will
	// carry traffic for.
	if cfg != nil {
		seen := make(map[string]bool)
		var targets []string
		for _, pc := range cfg.Providers {
			u := strings.TrimSpace(pc.URL)
			if u == "" || seen[u] {
				continue
			}
			seen[u] = true
			targets = append(targets, u)
		}
		svc.SetProbeTargets(targets)
	}
}

// commandCodeClient returns the HTTP client Command Code upstreams
// are dialed through: the proxy-routed one when CC_UPSTREAM_PROXY is
// configured, the shared client otherwise.
func (p *Proxy) commandCodeClient() *http.Client {
	if p.ccClient != nil {
		return p.ccClient
	}
	return p.client
}

// commandCodeTransport returns the transport Command Code upstreams are
// dialed through, for the per-attempt clone in StreamToClient.
func (p *Proxy) commandCodeTransport() *http.Transport {
	if p.ccTransport != nil {
		return p.ccTransport
	}
	return p.baseTransport
}

// redactProxyURL renders a proxy URL without its credentials: the
// URL may carry user:pass and must never reach a log line whole.
func redactProxyURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return "(invalid proxy url)"
	}
	return u.Scheme + "://" + u.Host
}

func (p *Proxy) SetMetrics(m *Metrics) {
	p.metricsMu.Lock()
	p.metrics = m
	p.metricsMu.Unlock()
}

// recordSSEComments reports SSE comment lines that were routed out of the event
// path. Nil-safe.
func (p *Proxy) recordSSEComments(n int) {
	if n <= 0 {
		return
	}
	p.metricsMu.RLock()
	m := p.metrics
	p.metricsMu.RUnlock()
	if m != nil {
		m.SSECommentRoutedOut(n)
	}
}

func NewProxy(cfg *Config) *Proxy {
	p := &Proxy{
		client: &http.Client{
			Timeout: 0,
			Transport: &http.Transport{
				MaxIdleConns:        1000,
				MaxIdleConnsPerHost: 200,
				MaxConnsPerHost:     500,
				IdleConnTimeout:     90 * time.Second,
				// Disable HTTP/2 to avoid head-of-line blocking on multiplexed
				// streams when upstream fails mid-request. HTTP/1.1 with
				// connection pooling is more predictable for LLM streaming.
				ForceAttemptHTTP2: false,
				// Bound the connection-setup phases so a fallback request to a
				// flaky provider cannot hang forever inside http.Client.Do.
				// The response body (the actual generation) is guarded
				// separately by firstByteReader / idleTimeoutReader.
				// Both phases honour minContextTimeout: a dial or handshake
				// cut off earlier than the floor is what surfaces "context
				// deadline exceeded" instead of a clean fallback.
				DialContext: (&net.Dialer{
					Timeout:   minContextTimeout,
					KeepAlive: 30 * time.Second,
					// Happy Eyeballs (RFC 8305): enable dual-stack IPv4/IPv6
					// with a short fallback delay so IPv6-only or IPv4-only
					// upstreams don't hang on the first attempt.
					FallbackDelay: 300 * time.Millisecond,
				}).DialContext,
				TLSHandshakeTimeout:   minContextTimeout,
				ResponseHeaderTimeout: maxRequestAttemptTimeout,
				// ExpectContinueTimeout: 1s prevents 417 Expectation Failed
				// on upstreams that don't support 100-continue.
				ExpectContinueTimeout: 1 * time.Second,
				// Disable compression for streaming responses to avoid
				// buffering and allow immediate flush of tokens.
				DisableCompression: true,
			},
		},
		streamIdleTimeout: defaultStreamIdleTimeout,
	}
	p.baseTransport = p.client.Transport.(*http.Transport)

	// Large-context attempts prefill before the upstream writes headers, so the
	// shared transport's 25s ResponseHeaderTimeout is too short. Give them a
	// pooled transport with the large-context ceiling; the per-attempt context
	// still enforces the real budget.
	p.longTransport = p.baseTransport.Clone()
	p.longTransport.ResponseHeaderTimeout = maxLargeContextAttemptTimeout
	p.longClient = &http.Client{Transport: p.longTransport}

	// The opencode free tier refuses Go's TLS fingerprint, so opencode
	// endpoints get transports that dial with the official client's one.
	// They are separate transports on purpose: a clone does not share the
	// base's connection pool, so the fingerprint never reaches another
	// provider's connections.
	p.opencodeTransport = opencodeTransportFor(p.baseTransport)
	p.opencodeLongTransport = opencodeTransportFor(p.longTransport)
	p.opencodeLongTransport.ResponseHeaderTimeout = maxLargeContextAttemptTimeout

	// Upstream concurrency cap: bounds how many upstream attempts run at
	// once so a client burst cannot become unbounded dial fan-out. Sorted,
	// operator-tunable via preferences. A zero cap disables the limit.
	maxUp := defaultMaxUpstreamConcurrency
	if cfg != nil && cfg.Preferences != nil {
		maxUp = cfg.Preferences.MaxUpstreamConcurrencyValue()
	}
	p.maxUpstreamConcurrency = maxUp
	if maxUp > 0 {
		p.upstreamSlots = make(chan struct{}, maxUp)
	}

	// Command Code upstreams never use an HTTP CONNECT proxy: they always
	// go direct, ignoring CC_UPSTREAM_PROXY.
	p.config = &atomic.Pointer[Config]{}
	p.config.Store(cfg)
	p.coalescers = make(map[string]*coalescedCall)
	return p
}

// geminiStripFields lists request fields that Gemini's OpenAI-compatible
// endpoint rejects (it surfaces them as 400 "Unknown name" proto errors).
// reasoning_effort is intentionally NOT stripped: the Gemini OpenAI-compatible
// endpoint accepts it as the thinking-level control (mapped to thinking_level).
// The router otherwise forwards the raw client body, so these are removed
// before sending upstream. They are stripped recursively at any nesting
// depth, because clients may place them inside nested objects/arrays. Applies
// to all providers whose name starts with "gemini" (gemini, gemini2, ...).
var geminiStripFields = []string{"thinking", "thinking_budget", "reasoning"}

// geminiToolCallKeys are the members whose presence means the body carries a
// tool call that may need a thought_signature.
var geminiToolCallKeys = map[string]bool{"tool_calls": true}

// sanitizeRequestBody removes provider-specific unsupported fields from the
// request JSON, recursing into nested objects and arrays. For Gemini it also
// guarantees the thought_signature Google requires on replayed tool calls.
// It returns the original body unchanged if nothing applies or on a parse
// failure (fail-open so we never drop a valid request).
func sanitizeRequestBody(body []byte, provider string) []byte {
	if !strings.HasPrefix(provider, "gemini") {
		return body
	}
	// Both rewrites below decode the WHOLE document (and re-encode it), which
	// on a multi-megabyte conversation is the most expensive thing the request
	// path does. Neither can change anything when the fields it looks for are
	// absent, and one pass over the bytes proves that without a decode.
	fieldSet := make(map[string]bool, len(geminiStripFields))
	for _, f := range geminiStripFields {
		fieldSet[f] = true
	}
	if !bodyHasAnyKey(body, fieldSet) {
		return injectGeminiThoughtSignatures(body, provider)
	}
	if out, changed := stripJSONFieldsFast(body, fieldSet); changed {
		log.Printf("[debug] provider=%s -> stripped unsupported fields %v", provider, geminiStripFields)
		body = out
	}
	return injectGeminiThoughtSignatures(body, provider)
}

// geminiSkipThoughtSignature is Google's documented dummy value for imported
// function-call history. Gemini 3.x requires a thought_signature on every
// replayed functionCall part and answers 400 INVALID_ARGUMENT otherwise:
//
//	Function call is missing a thought_signature in functionCall parts.
//
// A routed conversation can contain tool calls produced by a non-Google model
// (or by a client that does not echo extra_content), so there is no real
// signature to replay. Google documents these sentinels for exactly that case:
// "skip_thought_signature_validator" or "context_engineering_is_the_way_to_go".
const geminiSkipThoughtSignature = "skip_thought_signature_validator"

// injectGeminiThoughtSignatures fills in the sentinel on every assistant tool
// call that lacks one. Real signatures are never overwritten. The body is
// returned byte-for-byte when nothing needed to change.
//
// Measured 2026-11-07: a 300k-token tool-using session failed over to the
// Gemini keys, every one answered 400 for the same missing signature, and the
// exhausted walk surfaced a 503 to the client. The signature cannot be
// reconstructed from a tool call made by another provider, which is what the
// sentinel is for.
func injectGeminiThoughtSignatures(body []byte, provider string) []byte {
	// Only an assistant tool call can be missing a thought_signature. A body
	// with no tool calls at all is returned untouched, without the full
	// decode. The presence of `"extra_content"` is deliberately NOT part of
	// this test: the sentinel is written precisely onto the tool calls that
	// do NOT carry one yet, so requiring it here would deny the signature to
	// exactly the requests the injection exists for.
	if !bodyHasAnyKey(body, geminiToolCallKeys) {
		return body
	}
	out, changed, ok := injectGeminiThoughtSignaturesFast(body)
	if !ok {
		// The document is not shaped the way the walker reads it. The
		// decoder is the fallback: it costs a whole-body decode, but a body
		// it cannot read is not a body the gateway would send anyway.
		return injectGeminiThoughtSignaturesSlow(body, provider)
	}
	if !changed {
		return body
	}
	log.Printf("[debug] provider=%s -> injected a dummy thought_signature into replayed tool calls", provider)
	return out
}

// injectGeminiThoughtSignaturesFast attaches the sentinel to every replayed
// assistant tool call that lacks one, editing the body in place.
//
// The decoder it replaces read the WHOLE conversation into map[string]any and
// re-encoded it: on a 400 KB tool-using session that is hundreds of thousands
// of allocations and tens of milliseconds, paid again for every Gemini key the
// walk tries. The span walker reads the messages array and splices only the
// missing members in, so a body that needs no signature comes back
// byte-for-byte.
//
// It reports ok=false when the document is not shaped the way it reads, and
// the caller then falls back to the decoder.
func injectGeminiThoughtSignaturesFast(body []byte) (out []byte, changed bool, ok bool) {
	msgsSpan, found, _, good := jsonMemberSpan(body, skipJSONSpace(body, 0), "messages")
	if !good {
		return body, false, false
	}
	if !found {
		return body, false, true
	}
	var edits []jsonEdit
	walked := jsonArrayElementSpans(body, msgsSpan, func(start, end int) bool {
		roleSpan, hasRole, _, roleOK := jsonMemberSpan(body, start, "role")
		if !roleOK || !hasRole {
			return true
		}
		if !jsonStringIs(body, roleSpan, "assistant") {
			return true
		}
		callsSpan, hasCalls, _, callsOK := jsonMemberSpan(body, start, "tool_calls")
		if !callsOK || !hasCalls {
			return true
		}
		jsonArrayElementSpans(body, callsSpan, func(callStart, callEnd int) bool {
			edit, needed := geminiSignatureEdit(body, callStart, callEnd)
			if needed {
				edits = append(edits, edit)
			}
			return true
		})
		return true
	})
	if !walked {
		return body, false, false
	}
	if len(edits) == 0 {
		return body, false, true
	}
	out = applyJSONEdits(body, edits)
	if bytes.Equal(out, body) {
		return body, false, true
	}
	return out, true, true
}

// geminiSignatureObject is the extra_content the gateway writes onto a
// replayed tool call. It is built once: every edit in one body carries the
// same bytes, and the walker runs over every assistant turn of the
// conversation.
var (
	geminiSignatureObject = []byte(`{"google":{"thought_signature":"` + geminiSkipThoughtSignature + `"}}`)
	// The same member with and without the separator that precedes it.
	geminiSignatureMember      = []byte(`"extra_content":` + string(geminiSignatureObject))
	geminiSignatureMemberFirst = []byte("," + string(geminiSignatureMember))
	// The signature written into an existing google object.
	geminiSignatureValue      = []byte(`"` + geminiSkipThoughtSignature + `"`)
	geminiSignatureMemberName = []byte(`"thought_signature":` + string(geminiSignatureValue))
	geminiSignatureNameFirst  = []byte("," + string(geminiSignatureMemberName))
)

// geminiSignatureEdit returns the edit that puts the sentinel on one tool call,
// and whether one is needed.
//
// A signature that is already there is never touched, in either namespace
// Google uses: the real signature is the provider's, the sentinel is only a
// placeholder for the ones that cannot be reconstructed.
func geminiSignatureEdit(body []byte, callStart, callEnd int) (jsonEdit, bool) {
	extraSpan, hasExtra, callObjEnd, ok := jsonMemberSpan(body, callStart, "extra_content")
	if !ok {
		return jsonEdit{}, false
	}
	if !hasExtra {
		at, sep := jsonInsertionPoint(body, callObjEnd)
		member := geminiSignatureMember
		if sep != "" {
			member = geminiSignatureMemberFirst
		}
		return jsonEdit{Start: at, End: at, Replacement: member}, true
	}
	if extraSpan.Start >= len(body) || body[extraSpan.Start] != '{' {
		// The decoder replaced a non-object extra_content with a fresh one.
		return jsonEdit{Start: extraSpan.Start, End: extraSpan.End, Replacement: geminiSignatureObject}, true
	}
	for _, ns := range []string{"google", "vertex"} {
		nsSpan, hasNS, _, nsOK := jsonMemberSpan(body, extraSpan.Start, ns)
		if !nsOK || !hasNS {
			continue
		}
		if nsSpan.Start >= len(body) || body[nsSpan.Start] != '{' {
			continue
		}
		sigSpan, hasSig, _, sigOK := jsonMemberSpan(body, nsSpan.Start, "thought_signature")
		if !sigOK || !hasSig {
			continue
		}
		sig, isString := jsonStringValue(body, sigSpan, true)
		if isString && strings.TrimSpace(sig) != "" {
			return jsonEdit{}, false
		}
	}
	googleSpan, hasGoogle, extraObjEnd, ok := jsonMemberSpan(body, extraSpan.Start, "google")
	if !ok {
		return jsonEdit{}, false
	}
	if hasGoogle {
		if googleSpan.Start < len(body) && body[googleSpan.Start] == '{' {
			sigSpan, hasSig, googleObjEnd, googleOK := jsonMemberSpan(body, googleSpan.Start, "thought_signature")
			if !googleOK {
				return jsonEdit{}, false
			}
			if hasSig {
				// The signature is there but empty: the decoder replaced its
				// value, so the walker replaces it too rather than writing a
				// second member with the same name.
				return jsonEdit{Start: sigSpan.Start, End: sigSpan.End,
					Replacement: geminiSignatureValue}, true
			}
			at, sep := jsonInsertionPoint(body, googleObjEnd)
			member := geminiSignatureMemberName
			if sep != "" {
				member = geminiSignatureNameFirst
			}
			return jsonEdit{Start: at, End: at, Replacement: member}, true
		}
		// "google" is there but is not an object: the decoder replaced it.
		return jsonEdit{Start: googleSpan.Start, End: googleSpan.End,
			Replacement: []byte(`{"thought_signature":"` + geminiSkipThoughtSignature + `"}`)}, true
	}
	at, sep := jsonInsertionPoint(body, extraObjEnd)
	member := []byte(`"google":{"thought_signature":"` + geminiSkipThoughtSignature + `"}`)
	if sep != "" {
		member = append([]byte(","), member...)
	}
	return jsonEdit{Start: at, End: at, Replacement: member}, true
}

// jsonInsertionPoint returns the offset at which a member can be written into
// the object whose closing brace is at objEnd, and the separator that has to
// precede it.
func jsonInsertionPoint(body []byte, objEnd int) (int, string) {
	cut := objEnd
	for cut > 0 {
		switch body[cut-1] {
		case ' ', '\t', '\n', '\r':
			cut--
			continue
		}
		break
	}
	if cut > 0 && body[cut-1] != '{' {
		return cut, ","
	}
	return cut, ""
}

// injectGeminiThoughtSignaturesSlow is the decoder-based injection, kept for
// the documents the span walker cannot read.
func injectGeminiThoughtSignaturesSlow(body []byte, provider string) []byte {
	var doc map[string]any
	if err := json.Unmarshal(body, &doc); err != nil {
		return body
	}
	messages, ok := doc["messages"].([]any)
	if !ok {
		return body
	}
	changed := false
	for _, rawMsg := range messages {
		msg, ok := rawMsg.(map[string]any)
		if !ok {
			continue
		}
		if role, _ := msg["role"].(string); role != "assistant" {
			continue
		}
		calls, ok := msg["tool_calls"].([]any)
		if !ok {
			continue
		}
		for _, rawCall := range calls {
			call, ok := rawCall.(map[string]any)
			if !ok {
				continue
			}
			if hasGeminiThoughtSignature(call["extra_content"]) {
				continue
			}
			extra, _ := call["extra_content"].(map[string]any)
			if extra == nil {
				extra = map[string]any{}
				call["extra_content"] = extra
			}
			google, _ := extra["google"].(map[string]any)
			if google == nil {
				google = map[string]any{}
				extra["google"] = google
			}
			google["thought_signature"] = geminiSkipThoughtSignature
			changed = true
		}
	}
	if !changed {
		return body
	}
	out, err := json.Marshal(doc)
	if err != nil {
		return body
	}
	log.Printf("[debug] provider=%s -> injected a dummy thought_signature into replayed tool calls", provider)
	return out
}

// hasGeminiThoughtSignature reports whether an extra_content value already
// carries a non-empty signature under either namespace Google uses
// (generativelanguage: google, Vertex: vertex).
func hasGeminiThoughtSignature(extra any) bool {
	obj, ok := extra.(map[string]any)
	if !ok {
		return false
	}
	for _, ns := range []string{"google", "vertex"} {
		inner, ok := obj[ns].(map[string]any)
		if !ok {
			continue
		}
		if sig, ok := inner["thought_signature"].(string); ok && strings.TrimSpace(sig) != "" {
			return true
		}
	}
	return false
}

func (p *Proxy) SetStreamIdleTimeout(d time.Duration) {
	if d > 0 {
		// The idle window is a client-visible interruption bound, not an
		// operator preference. A larger value would let a stalled provider
		// hold a session silent for longer than the gateway promises.
		if d > maxSessionInterruption {
			d = maxSessionInterruption
		}
		p.streamIdleTimeout = d
	}
}

func (p *Proxy) StreamIdleTimeout() time.Duration {
	return p.streamIdleTimeout
}

func (p *Proxy) SetToolCalls(enabled bool) {
	p.toolCalls.Store(enabled)
}

func (p *Proxy) ToolCallsEnabled() bool {
	return p.toolCalls.Load()
}

func (p *Proxy) buildRequest(ctx context.Context, body []byte, endpoint ModelEndpoint, providerCfg *ProviderConfig, stream bool, sessionID string, bs *bodyScan) (*http.Request, error) {
	return p.buildRequestOpts(ctx, body, endpoint, providerCfg, stream, sessionID, bs, nil)
}

// ccPartsForBody returns the envelope parts for body: it reuses the
// parts cached on the body's scan (prepared once per request) and
// prepares lazily into the scan when absent. A nil/invalid scan (a body
// the scanner does not understand, or a mid-stream rebuild) prepares
// without caching. The returned parts must only be READ by the caller
// (ccAssembleEnvelope), never mutated.
func ccPartsForBody(body []byte, bs *bodyScan) (*ccEnvelopeParts, error) {
	if bs != nil && bs.ok {
		if bs.ccParts != nil {
			return bs.ccParts, nil
		}
		parts, err := ccPrepareEnvelope(body)
		if err != nil {
			return nil, err
		}
		bs.ccParts = parts
		return parts, nil
	}
	return ccPrepareEnvelope(body)
}

func (p *Proxy) buildRequestOpts(ctx context.Context, body []byte, endpoint ModelEndpoint, providerCfg *ProviderConfig, stream bool, sessionID string, bs *bodyScan, ccParts *ccEnvelopeParts) (*http.Request, error) {
	// Upstream protocol. `chat` is the historical default and every provider
	// understands it; `responses` addresses a model that speaks the Responses
	// API instead. The translation happens here, at the edge, so the router,
	// the fallback loop and the cooldown classifier keep speaking the one
	// canonical shape regardless of what the provider speaks.
	proto := p.effectiveProtocol(&endpoint)

	// The Command Code path replaces the body wholesale with the assembled
	// /v1/generate envelope, whose params.model is stamped with the
	// endpoint's model, so the model-name substitution and the gemini-only
	// sanitization are dead there.
	var backendBody []byte
	if proto != protocolCommandCode {
		var err error
		backendBody, err = ReplaceModelNameScanned(body, endpoint.Model, bs)
		if err != nil {
			return nil, fmt.Errorf("replace model name: %w", err)
		}
		backendBody = sanitizeRequestBody(backendBody, endpoint.Provider)
	} else {
		backendBody = body
	}

	path := proto.upstreamPath()
	if proto == protocolResponses {
		translated, terr := chatBodyToResponses(backendBody, endpoint.Model)
		if terr != nil {
			// Fail toward the shape that always works. A translation bug must
			// never be the reason a provider stops serving this model.
			log.Printf("[debug] provider=%s model=%s -> responses translation failed (%v); using chat/completions",
				endpoint.Provider, endpoint.Model, terr)
			path = protocolChatCompletions.upstreamPath()
		} else {
			backendBody = translated
		}
	}

	// Command Code: translate the Chat Completions request into the
	// /v1/generate envelope and fire the per-key device-fingerprint
	// and lifecycle pre-requests. The envelope is assembled from parts
	// prepared once per request when available (ccParts); otherwise the
	// attempt body is prepared here as before. params.model names the
	// endpoint's model, and the session id is derived from the request
	// content so one logical conversation pins to one upstream thread
	// (prompt-cache affinity). The model-name substitution is
	// skipped on this path (the preparer reads req.Model itself and
	// the assembly takes endpoint.Model), and backendBody is
	// replaced wholesale by the envelope.
	var ccSessionID string
	apiKey := providerCfg.APIKeyAt(endpoint.APIKeyIndex)
	if proto == protocolCommandCode {
		parts := ccParts
		if parts == nil {
			var terr error
			parts, terr = ccPartsForBody(backendBody, bs)
			if terr != nil {
				return nil, terr
			}
		}
		envelope, sid, _ := ccAssembleEnvelope(parts, endpoint.Model, apiKey, nil)
		backendBody = envelope
		ccSessionID = sid
		ccEnsureInitialized(ctx, p.commandCodeClient(), providerCfg.URL, apiKey)
	}

	// OpenCode free-tier gate. The gateway admits a request only when
	// the body carries `stream:true` and a `tools` array holding both
	// `bash` and `read` (measured live 2026-10-11; every other
	// combination answers 403 FreeTierError). The official CLI satisfies
	// this without trying -- it always streams and carries its full
	// coding toolset -- but a bare chat-completion client does not, so
	// the body is rewritten into the gate's shape here, before the
	// protocol translation, on the Chat Completions path only: the
	// Responses translation carries `stream` and `tools` through its own
	// envelope, and the Responses SSE stream it produces is not folded
	// back here.
	if proto == protocolChatCompletions && isOpencodeProvider(endpoint.Provider) {
		backendBody = opencodeGateBody(backendBody)
	}

	upstreamURL := providerCfg.URL + path
	if proto == protocolCommandCode {
		upstreamURL = ccJoinURL(providerCfg.URL, path)
	}
	req, err := http.NewRequestWithContext(ctx, "POST", upstreamURL, newPooledRequestBody(backendBody))
	if err != nil {
		return nil, err
	}
	req.ContentLength = int64(len(backendBody))
	req.GetBody = pooledGetBody(backendBody)

	req.Header.Set("Content-Type", "application/json")
	// The credential header SHAPE is provider-specific. Every
	// OpenAI-compatible gateway takes `Authorization: Bearer <key>`, but
	// the Kilo Code gateway answers ANY Authorization header -- bare,
	// Bearer, even empty -- with `401 {"error":"invalid_token"}` and
	// serves the identical request with the token in `x-api-key` (free
	// models need no credential at all). Sending Authorization there made
	// a live key look dead and demoted every kilocode endpoint in every
	// chain. ApplyAuth owns the shape; this call must not also set
	// Authorization on the x-api-key path.
	if isOpencodeProvider(endpoint.Provider) {
		if apiKey != "" {
			req.Header.Set("Authorization", "Bearer "+apiKey)
		} else {
			req.Header.Set("Authorization", "Bearer public")
		}
	} else {
		providerCfg.ApplyAuth(req, apiKey)
	}
	if stream {
		req.Header.Set("Accept", "text/event-stream")
	}

	// Ensure User-Agent and client attribution headers are robustly set
	if isOpencodeProvider(endpoint.Provider) {
		for k, v := range opencodeRequestHeaders() {
			if req.Header.Get(k) == "" {
				req.Header.Set(k, v)
			}
		}
	}

	// OpenCode gateways (opencode.ai/zen, /zen/go) require client-attribution
	// headers to grant free-tier access and to pin a session to a single
	// upstream for cache affinity. Without them the gateway treats the request
	// as anonymous and rejects free models with
	// `403 FreeTierError: OpenCode's free tier can only be used from within
	// OpenCode` (oh-my-pi#12306). The session/request IDs are synthesized
	// per request so the upstream cannot fingerprint one client across
	// sessions, matching the official opencode CLI. Explicit provider headers
	// in the config always win (set after the synthesized ones below).
	//
	// The session id must be the canonical `ses_<12hex><14base62>`; the gateway
	// measures a 403 for any other shape. Headers alone are not
	// sufficient, though: the gateway also requires stream=true and a
	// `tools` array holding both `bash` and `read`. The official CLI
	// always sends both, and the body gate above (opencodeGateBody)
	// rewrites a bare chat completion into the same shape, so the
	// contract holds for agent and non-agent clients alike — see
	// scripts/fake-opencode-upstream.py, which enforces the same
	// contract.
	if isOpencodeProvider(endpoint.Provider) {
		for k, v := range opencodeRequestHeaders() {
			req.Header.Set(k, v)
		}
		// The free tier asks for a session id that is stable "for each
		// conversation", so it is anchored on the conversation's opening
		// rather than on the gateway session id. `body` is the client's
		// original body on purpose: the logical model is part of the anchor,
		// and using backendBody would key the anchor on the endpoint's
		// substituted model name and split one conversation across a
		// fallback chain.
		// For opencode providers, the official CLI only sends x-opencode-session
		// and x-opencode-session-id (not X-Session-ID or x-session-affinity).
		setSession := func(id string) {
			ses := opencodeSessionFor(id)
			req.Header.Set("x-opencode-session", ses)
			req.Header.Set("x-opencode-session-id", ses)
		}
		if conv := opencodeConversationID(body, bs); conv != "" {
			setSession(conv)
		} else if sessionID != "" {
			// No anchor available (unparseable body). Fall back to the gateway
			// session id, mapped onto the canonical ses_ form rather than
			// forwarded: "ctx:<hex>" is a shape the gateway rejects with 403.
			setSession(sessionID)
		}
	}
	// Command Code client headers. Applied before the provider
	// overrides below so an explicit header in the airouter
	// config still wins, exactly as for the OpenCode attribution
	// headers above.
	if proto == protocolCommandCode {
		ccSetRequestHeaders(req, apiKey, ccSessionID)
	}
	// Provider-level header overrides from config take precedence over the
	// synthesized OpenCode attribution headers.
	for k, v := range providerCfg.Headers {
		req.Header.Set(k, v)
	}
	// Re-apply the credential shape last: providerCfg.Headers is
	// operator-controlled and could reintroduce an Authorization header
	// (or clobber x-api-key), which Kilo answers with invalid_token.
	// For the bearer/raw styles ApplyAuth simply re-sets the same value
	// the override may have intended to replace -- except that a config
	// header named Authorization on a bearer provider is an explicit
	// operator choice ... so only the x-api-key style re-applies here:
	// there the invariant is "no Authorization header at all", and the
	// header map is the only place it could reappear.
	if providerCfg.authStyle() == authStyleXAPIKey && !isOpencodeProvider(endpoint.Provider) {
		req.Header.Del("Authorization")
		if apiKey != "" {
			req.Header.Set("X-Api-Key", apiKey)
		}
	}

	return req, nil
}

// ProxyError is returned when a request routed through a proxy fails at the
// transport/dial layer (the proxy itself is unreachable or misbehaving), as
// distinct from the endpoint returning an HTTP error. The endpoint is not at
// fault, so it must not be cooled down; the proxy is.
//
// Proxy is NIL when no proxy actually carried the attempt: a provider
// configured proxies.mandatory whose pool cannot supply one fails the attempt
// with ProxyError{Proxy: nil} (see attemptClient and its two callers, which
// return it for a nil client). That error is still not the endpoint's fault --
// the refusal is the proxy configuration's -- so it travels as a ProxyError, and
// every consumer must treat a nil Proxy as "nothing to mark down" rather than
// dereferencing it. Measured 2026-11-15: the nil case reached
// handleStream's MarkProxyDown(pErr.Proxy.URL) and panicked with "invalid
// memory address or nil pointer dereference" on POST /v1/chat/completions.
// Use ProxyURL() instead of reading the field.
type ProxyError struct {
	Proxy *ProxyInfo
	Err   error

	// MidStream marks a failure that happened after content had already been
	// written to the client. The caller must NOT retry the attempt: the client
	// already holds partial output, so re-running the same endpoint would
	// duplicate it. The proxy is still marked down and the request still falls
	// back to the next model in the chain, resuming from the replayed context.
	MidStream bool

	// NoProxyPossible marks an attempt that could not use the proxy pool at
	// all -- the request body is over the proxy limit -- and whose provider
	// forbids going direct. Retrying such an attempt DIRECT fails
	// identically, so the caller must advance the chain instead of spending a
	// second attempt on the same key.
	//
	// It is the difference between a dead proxy (worth another try, maybe
	// with another proxy or a direct connection) and a key that can never
	// serve this request. Measured 2026-12-07: every large request spent two
	// of its nineteen chain attempts on opencode's proxied keys, each
	// printing the same "sending ... direct" line and then failing with
	// "no proxy available".
	NoProxyPossible bool
}

// ProxyURL is the URL of the proxy this error is charged to, or "" when no
// proxy carried the attempt. It is the only safe way for a caller to reach the
// proxy: reading e.Proxy.URL directly panics on the nil case documented on the
// struct (a mandatory-proxy provider whose pool is empty).
func (e *ProxyError) ProxyURL() string {
	if e == nil || e.Proxy == nil {
		return ""
	}
	return e.Proxy.URL
}

func (e *ProxyError) Error() string {
	// A nil Proxy means no proxy carried the attempt, so there is no URL to
	// redact and no proxy to blame: say so rather than dereferencing it.
	if e.Proxy == nil {
		return fmt.Sprintf("proxy (none: no proxy carried this attempt): %v", e.Err)
	}
	return fmt.Sprintf("proxy %s: %v", redactProxyURL(e.Proxy.URL), e.Err)
}

func (e *ProxyError) Unwrap() error {
	return e.Err
}

// proxyFault reports whether err should be charged to the proxy that carried the
// request rather than to the endpoint behind it. Callers pass it only when the
// attempt actually went through a proxy.
//
// When a proxy is in the path the tunnel, the certificate and the connection all
// belong to the proxy, so a transport-layer failure is the proxy's doing. Measured
// live on 2026-10-18 against public free proxies, these are the failure modes that
// actually occur, and every one of them was previously classified as an ENDPOINT
// fault -- which cooled the endpoint and left the broken proxy in rotation:
//
//   - CONNECT refused: net.OpError{Op:"proxyconnect"} wrapping the dial error.
//     Go puts "proxyconnect" on the INNER net.OpError, not on url.Error (whose Op
//     is the HTTP method, "Post"/"Get"), so matching on url.Error.Op never fires.
//   - A MITM proxy answering inside the tunnel: an x509 hostname or authority
//     failure for the ORIGIN's host, which the origin itself would not produce.
//   - A proxy too slow to finish the tunnel: context deadline / i/o timeout.
//   - A proxy that drops the connection once the tunnel stood: EOF / reset.
//
// An endpoint's HTTP status never reaches here -- client.Do returns those as a
// response, not an error -- so this cannot steal an endpoint's 429 or 5xx. The one
// thing this CAN over-attribute is a genuine origin outage behind a working
// tunnel: it burns a few proxy attempts and marks those proxies down briefly
// before the chain moves on. Retrying a proxy is cheap and a wrong proxy penalty
// lasts 30s, so the bias is deliberately towards blaming the proxy.
func proxyFault(err error) bool {
	if err == nil {
		return false
	}
	// The client hung up. Not the proxy's fault, and not worth a cooldown on
	// anything: the request is already gone.
	if errors.Is(err, context.Canceled) {
		return false
	}
	// Any network-layer fault: the tunnel never stood, or stood and died. Covers
	// the proxyconnect shape above plus the SOCKS5 dialer's dial errors, and --
	// because resolution happens at the proxy -- DNS failures too.
	var netErr *net.OpError
	if errors.As(err, &netErr) {
		return true
	}
	// The proxy answered where the origin should have.
	if tlsIntercepted(err) {
		return true
	}
	// Timeouts of any flavour: the http client's header timeout, our per-attempt
	// context, or a raw net deadline. context.DeadlineExceeded implements
	// net.Error with Timeout() == true, so one check covers both spellings.
	var timeout net.Error
	if errors.As(err, &timeout) && timeout.Timeout() {
		return true
	}
	return errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF)
}

// proxyAttribution reports whether a transport-layer failure on an attempt that
// ACTUALLY went through a proxy should be charged to that proxy.
//
// proxyFault answers "what KIND of failure is this". This answers "and does this
// attempt belong to the proxy". Both are needed, because the failure that
// matters most here has no writable shape of its own: Go turns a non-200 CONNECT
// response into a bare errors.New(reasonPhrase) (net/http/transport.go:1937),
// so there is no net.OpError, no TLS error, no net.Error timeout and no EOF for
// proxyFault to match on, and the reason phrase is whatever the proxy chose to
// send. Measured live on 2026-10-21, with kilocode and opencode both configured
// proxy:3:
//
//	cooldown kilocode:minimax/minimax-m3.1-flash:free status=0 errors=23
//	  Post "https://api.kilo.ai/api/gateway/v1/chat/completions": Not Allowed
//	cooldown opencode:deepseek-v4.1-flash-free status=0 errors=14
//	  Post "https://opencode.ai/zen/v1/chat/completions": Bad Gateway
//
// Those are free proxies refusing the tunnel, not the providers. status_code 0
// is the tell: a real provider 403/502 arrives as a RESPONSE with a status and
// a body (see the RecordError path in api.go), so it could never be
// recorded as a statusless Post error string. Because proxyFault read them as
// ordinary endpoint failures, Forward returned a ProviderError, api.go recorded
// the errors against the endpoint, error_count climbed to 13-23 and the
// endpoint was scored out of contention -- while the broken proxy stayed in
// rotation and the other two tries of the proxy:3 budget were never spent.
//
// The bias is deliberate and documented on proxyFault: with a proxy in the path
// the tunnel, the certificate and the connection all belong to it, so a
// transport failure is the proxy's doing unless we know better. The one thing
// this must not claim is the client's own disconnect, which arrives string-
// matched as the same network error but is no proxy's fault.
func proxyAttribution(err error, usedProxy bool) bool {
	if err == nil || !usedProxy {
		return false
	}
	// The client hung up: the request is already gone, and blaming a proxy for
	// it would demote a working proxy.
	if errors.Is(err, context.Canceled) {
		return false
	}
	// A failure proxyFault already recognises: the tunnel never stood, stood and
	// died, or the proxy answered where the origin should have.
	if proxyFault(err) {
		return true
	}
	// Everything else client.Do can fail with on an attempt the proxy carried --
	// the bare CONNECT rejection above, net/http's own header timeout, an idle
	// stall -- either travelled the proxy's tunnel or never left it.
	return !isClientDisconnect(err)
}

// tlsIntercepted reports whether err means something other than the origin
// finished the TLS handshake: a certificate that does not verify for the host we
// asked for, an unknown authority, or bytes that are not a TLS record at all.
// Through a direct connection these would be endpoint faults; through a proxy
// that built a CONNECT tunnel they are the proxy answering instead.
func tlsIntercepted(err error) bool {
	var verification *tls.CertificateVerificationError
	if errors.As(err, &verification) {
		return true
	}
	var hostname *x509.HostnameError
	if errors.As(err, &hostname) {
		return true
	}
	var authority *x509.UnknownAuthorityError
	if errors.As(err, &authority) {
		return true
	}
	var record *tls.RecordHeaderError
	return errors.As(err, &record)
}

// Forward executes a non-streaming request with request coalescing.
// Identical concurrent requests (same body + endpoint) share a single upstream call.
func (p *Proxy) Forward(ctx context.Context, body []byte, endpoint ModelEndpoint, sessionID string, bs *bodyScan) (*http.Response, context.CancelFunc, error) {
	return p.ForwardOpts(ctx, body, endpoint, sessionID, bs, nil)
}

// ForwardOpts is Forward with the request's prepared Command Code parts
// (see ccPrepareEnvelope): a non-nil ccParts makes every CC attempt of
// this request reuse the one body decode+convert instead of redoing it
// per attempt. Nil keeps the per-attempt build.
func (p *Proxy) ForwardOpts(ctx context.Context, body []byte, endpoint ModelEndpoint, sessionID string, bs *bodyScan, ccParts *ccEnvelopeParts) (*http.Response, context.CancelFunc, error) {
	key := p.coalesceKey(body, endpoint, false)
	resp, _, cancel, err := p.doCoalesced(ctx, key, func(ctx context.Context) (*http.Response, []byte, context.CancelFunc, error) {
		return p.forwardUncoalesced(ctx, body, endpoint, sessionID, bs, ccParts)
	})
	return resp, cancel, err
}

// forwardUncoalesced is the original Forward implementation without coalescing.
func (p *Proxy) forwardUncoalesced(ctx context.Context, body []byte, endpoint ModelEndpoint, sessionID string, bs *bodyScan, ccParts *ccEnvelopeParts) (*http.Response, []byte, context.CancelFunc, error) {
	release, err := p.acquireUpstream(ctx)
	if err != nil {
		return nil, nil, func() {}, err
	}
	defer release()
	providerCfg, ok := p.config.Load().Providers[endpoint.Provider]
	if !ok {
		return nil, nil, func() {}, fmt.Errorf("unknown provider: %s", endpoint.Provider)
	}
	cancel := func() {}
	if providerCfg.Timeout > 0 {
		// The provider's own timeout is applied as a NESTED context and is
		// honored exactly as configured: it is the operator's explicit
		// per-provider ceiling. The gateway's own default attempt budget is
		// already at least minContextTimeout long (requestTimeout), so a
		// provider that configures nothing gets the floor.
		timeoutCtx, c := context.WithTimeout(ctx, providerCfg.Timeout)
		ctx = timeoutCtx
		cancel = c
	}

	req, err := p.buildRequestOpts(ctx, body, endpoint, &providerCfg, false, sessionID, bs, ccParts)
	if err != nil {
		cancel()
		return nil, nil, func() {}, err
	}

	// Select the client: Command Code upstreams use the command-code client,
	// proxied endpoints use a transport routed through the proxy pool, and
	// everything else uses the shared direct client.
	client := p.client
	if p.effectiveProtocol(&endpoint) == protocolCommandCode {
		client = p.commandCodeClient()
	}
	// Large-context attempts prefill before the upstream writes headers, so the
	// shared transport's 25s ResponseHeaderTimeout is too short. If this request
	// has a larger deadline, use the long transport; the deadline still bounds
	// the attempt.
	if deadline, ok := ctx.Deadline(); ok && p.longClient != nil {
		if remaining := time.Until(deadline); remaining > maxRequestAttemptTimeout {
			client = p.longClient
		}
	}
	// The opencode free tier refuses Go's TLS fingerprint, so its attempts
	// dial with the official client's one.
	isOpencode := isOpencodeProvider(endpoint.Provider) && p.opencodeTransport != nil
	if isOpencode {
		client = &http.Client{Transport: p.opencodeTransport}
		if deadline, ok := ctx.Deadline(); ok {
			if remaining := time.Until(deadline); remaining > maxRequestAttemptTimeout {
				client = &http.Client{Transport: p.opencodeLongTransport}
			}
		}
	}

	// The proxy selected for this attempt, if any. Used to wrap dial failures
	// as ProxyError so the router can cool down the proxy instead of the
	// endpoint and retry with a different proxy.
	var usedProxy *ProxyInfo
	allowProxy := proxyAllowedForBody(len(body))
	if !allowProxy && p.proxyTries(&endpoint) > 0 {
		logProxyUnavailable(&endpoint, len(body), false)
	}
	if allowProxy && p.proxyTries(&endpoint) > 0 {
		p.proxyMu.RLock()
		svc := p.proxySvc
		p.proxyMu.RUnlock()
		if svc != nil {
			proxy := svc.pick()
			if proxy != nil {
				base := p.baseTransport
				if p.effectiveProtocol(&endpoint) == protocolCommandCode {
					base = p.commandCodeTransport()
				}
				if isOpencode {
					base = p.opencodeTransport
				}
				// A nil transport means no proxy could be built for this one:
				// the attempt then leaves the proxy path, and usedProxy stays
				// nil so the proxy is neither credited with a success nor
				// charged with a failure it never had. The transport is pooled
				// for this proxy so a fallback hop back to it reuses its
				// connection instead of re-dialing; the opencode dialer stack
				// was rebuilt on top of the proxy dialer at build time.
				if tr := svc.TransportForCached(base, proxy, 0, isOpencode); tr != nil {
					client = &http.Client{Transport: tr}
					usedProxy = proxy
				} else {
					log.Printf("[proxy] cannot build a transport for %s/%s proxy %s; trying direct",
						endpoint.Provider, endpoint.Model, redactProxyURL(proxy.URL))
				}
			} else {
				// The operator asked for a proxy and none can be used, so this
				// attempt leaves the proxy path entirely. That is deliberate
				// (a request through a dead pool still beats no request), but it
				// must not be silent: without this line the only symptom would be
				// upstream traffic arriving from the gateway's own address.
				log.Printf("[proxy] no usable proxy for %s/%s (pool=%d, ready=%d); trying direct",
					endpoint.Provider, endpoint.Model, svc.pool.len(), svc.ReadyCount())
			}
		}
	}

	// Record proxy routing decision telemetry
	if p.metrics != nil {
		decision := "proxied"
		if p.effectiveProtocol(&endpoint) == protocolCommandCode {
			decision = "direct_command_code"
		} else if !allowProxy {
			if p.proxyTries(&endpoint) <= 0 {
				decision = "direct_no_proxy"
			} else {
				decision = "direct_body_exceeded"
			}
		} else if usedProxy == nil {
			decision = "direct_pool_unavailable"
		}
		p.metrics.ProxyRequestDecision(decision)
	}

	// Enforce mandatory proxy routing: if the provider requires proxy
	// routing for the current API key index and no proxy was selected, fail the
	// attempt instead of falling back to a direct connection.
	if usedProxy == nil && providerCfg.IsProxyMandatoryAt(endpoint.APIKeyIndex) {
		cancel()
		return nil, nil, func() {}, p.mandatoryProxyRefusal(&endpoint, len(body))
	}

	resp, err := p.doWithAuthShapeRetry(client, req)
	if err != nil {
		// Nothing has reached the client yet, so a proxy fault here is safe to
		// retry on the same endpoint with a different proxy. See proxyAttribution
		// for why every transport-layer failure on a proxied attempt belongs to
		// the proxy -- including the CONNECT status-text rejection proxyFault
		// cannot see (which used to land on the endpoint's cooldown instead).
		if proxyAttribution(err, usedProxy != nil) {
			cancel()
			return nil, nil, func() {}, &ProxyError{Proxy: usedProxy, Err: err}
		}
		cancel()
		return nil, nil, func() {}, &ProviderError{Err: err, Proxy: usedProxy}
	}
	// The proxy carried this request as far as a response header. That is the
	// strongest evidence of usability we ever get for a proxy, so it renews the
	// readiness mark.
	if usedProxy != nil {
		p.MarkProxyReady(usedProxy.URL)
	}
	// Read the response body for coalescing
	respBody, readErr := io.ReadAll(resp.Body)
	resp.Body.Close()
	if readErr != nil {
		cancel()
		return nil, nil, func() {}, &ProviderError{Err: readErr, Proxy: usedProxy}
	}
	// Re-create the response with the body we just read
	resp.Body = io.NopCloser(bytes.NewReader(respBody))
	resp.ContentLength = int64(len(respBody))
	if resp.StatusCode >= 400 {
		proxyTag := "direct"
		if usedProxy != nil {
			proxyTag = redactProxyURL(usedProxy.URL)
		}
		keyPrefix := "***"
		if k := providerCfg.APIKeyAt(endpoint.APIKeyIndex); len(k) >= 6 {
			keyPrefix = k[:6] + "..."
		} else if k != "" {
			keyPrefix = k[:1] + "..."
		}
		log.Printf("[debug] upstream error provider=%s model=%s key=%d apikey=%s status=%d proxy=%s body=%s",
			endpoint.Provider, endpoint.Model, endpoint.APIKeyIndex, keyPrefix, resp.StatusCode, proxyTag, truncateErrBytes(respBody, 600))
	}
	return resp, respBody, cancel, nil
}

func (p *Proxy) Warmup(ctx context.Context) {
	cfg := p.config.Load()
	const warmupPrompt = `Answer with ` + "`ready.`" + ` and nothing else.`

	reqBody := map[string]interface{}{
		"messages": []map[string]string{
			{"role": "user", "content": warmupPrompt},
		},
		"max_tokens": 10,
	}
	body, err := json.Marshal(reqBody)
	if err != nil {
		log.Printf("[warmup] failed to marshal request: %v", err)
		return
	}

	for _, modelName := range LogicalModels {
		chain, ok := cfg.GetChain(modelName)
		if !ok || len(chain) == 0 {
			log.Printf("[warmup] no chain for model %s, skipping", modelName)
			continue
		}

		// Pick endpoints at depth 0, 0.33, and 0.66 of the fallback chain.
		// Use math.Round so depth=0.66 on a 3-element chain gives index 2, not 1.
		depths := []float64{0, 0.33, 0.66}
		type slot struct {
			depth float64
			ep    ModelEndpoint
		}
		var slots []slot
		for _, depth := range depths {
			idx := int(math.Round(float64(len(chain)-1) * depth))
			if idx >= len(chain) {
				idx = len(chain) - 1
			}
			slots = append(slots, slot{depth: depth, ep: chain[idx]})
		}

		// Fire 3 rounds of warmups at each of those depths, sequentially per
		// depth but the three depth-slots run in parallel. This stresses every
		// model in the chain enough that a dead/slow provider shows up as a
		// cooldown before the first user request.
		var wg sync.WaitGroup
		for _, s := range slots {
			wg.Add(1)
			go func(s slot) {
				defer wg.Done()
				for round := 1; round <= 3; round++ {
					if ctx.Err() != nil {
						return
					}
					warmupCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
					resp, fwdCancel, err := p.Forward(warmupCtx, body, s.ep, "", nil)
					if err != nil {
						fwdCancel()
						cancel()
						log.Printf("[warmup] %s/%s depth=%.2f round=%d: %v", s.ep.Provider, s.ep.Model, s.depth, round, err)
						continue
					}
					io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
					fwdCancel()
					cancel()
					if resp.StatusCode != 200 {
						log.Printf("[warmup] %s/%s depth=%.2f round=%d: status %d", s.ep.Provider, s.ep.Model, s.depth, round, resp.StatusCode)
						continue
					}
					log.Printf("[warmup] %s/%s depth=%.2f round=%d: ok", s.ep.Provider, s.ep.Model, s.depth, round)
				}
			}(s)
		}
		wg.Wait()
	}
}

// StartConnectionPoolWarmer runs a background goroutine that periodically
// makes lightweight requests to each upstream endpoint's base URL, keeping
// TCP connections warm in the transport's idle pool. This eliminates
// cold-start dial latencies under bursty traffic. The goroutine stops when
// ctx is cancelled.
func (p *Proxy) StartConnectionPoolWarmer(ctx context.Context, interval time.Duration) {
	if interval <= 0 {
		interval = 60 * time.Second
	}
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		// Warm immediately on start, then on each tick.
		p.warmConnectionPool(ctx)
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				p.warmConnectionPool(ctx)
			}
		}
	}()
}

// warmConnectionPool makes a lightweight HEAD request to each endpoint's base
// URL to keep the connection pool warm. Errors are logged but not propagated.
func (p *Proxy) warmConnectionPool(ctx context.Context) {
	cfg := p.config.Load()
	if cfg == nil {
		return
	}
	// Collect unique endpoint URLs.
	seen := make(map[string]bool)
	var urls []string
	for _, modelCfg := range cfg.Models {
		for _, ep := range modelCfg.Chain {
			providerCfg, ok := cfg.Providers[ep.Provider]
			if !ok {
				continue
			}
			baseURL := strings.TrimSuffix(strings.TrimSpace(providerCfg.URL), "/")
			if baseURL == "" || seen[baseURL] {
				continue
			}
			seen[baseURL] = true
			urls = append(urls, baseURL)
		}
	}
	if len(urls) == 0 {
		return
	}
	var wg sync.WaitGroup
	for _, u := range urls {
		wg.Add(1)
		go func(baseURL string) {
			defer wg.Done()
			warmCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
			defer cancel()
			req, err := http.NewRequestWithContext(warmCtx, http.MethodHead, baseURL, nil)
			if err != nil {
				return
			}
			resp, err := p.client.Do(req)
			if err != nil {
				log.Printf("[pool-warmer] %s: %v", baseURL, err)
				return
			}
			resp.Body.Close()
		}(u)
	}
	wg.Wait()
}

// The size-based timeout used to cover only the response-header wait. The
// connection phases before it -- the TCP dial and the TLS handshake -- were
// governed by the transport's global 15s, so a provider that accepted the
// connection and then went silent could hold a single attempt for 15s even
// though the request's budget said 5s. That is the "long consecutive failure"
// this closes: an attempt now costs at most the timeout the request budget
// allows, whatever phase it dies in.
//
// The dialer is wrapped rather than replaced: a SOCKS5 proxy transport carries
// its own DialContext, and overwriting it would silently turn a proxied
// request into a direct one. The wrapper only adds a deadline to the context
// the underlying dialer already receives.
//
// The body phase is deliberately NOT bounded here. A long generation must not
// be cut off; firstByteReader guards time-to-first-token and idleTimeoutReader
// guards a stalled stream.
func applyAttemptTimeouts(tr *http.Transport, timeout time.Duration) {
	if tr == nil || timeout <= 0 {
		return
	}
	// The transport phases are bounded by the attempt budget EXACTLY as the
	// caller computed it. The floor lives in the budget itself (requestTimeout
	// and the fallback walk), so an attempt the gateway sizes itself is always
	// at least minContextTimeout long -- and a caller that deliberately asks
	// for a shorter window (a provider's own max_interruption ceiling, a
	// direct-retry probe) gets it, instead of a transport that silently
	// ignores the budget it was handed.
	tr.ResponseHeaderTimeout = timeout
	tr.TLSHandshakeTimeout = timeout
	base := tr.DialContext
	if base == nil {
		base = (&net.Dialer{Timeout: timeout, KeepAlive: 30 * time.Second}).DialContext
	}
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		dialCtx, cancel := context.WithTimeout(ctx, timeout)
		defer cancel()
		return base(dialCtx, network, addr)
	}
}

// staleKeepAlive reports whether err is the shape of a pooled keep-alive
// connection the upstream closed between the transport parking it and the next
// request reusing it. Go's transport retries that case itself only while it
// has written nothing; once the request is on the wire it hands the EOF back
// to the caller. Without the retry declared next to it, a perfectly healthy
// fallback endpoint fails its attempt over an upstream that never refused
// anything, and a client that asked for content gets a degraded answer.
func staleKeepAlive(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	for _, shape := range []string{
		"EOF",
		"connection reset by peer",
		"broken pipe",
		"server closed idle connection",
	} {
		if strings.Contains(msg, shape) {
			return true
		}
	}
	return false
}

// doWithStaleRetry performs one upstream request, rebuilding and retrying it
// when the transport reports a stale keep-alive connection. The retry is safe:
// nothing has reached the client, no response bytes were consumed, and the
// body is replayable (a nil GetBody declines the retry).
func (p *Proxy) doWithStaleRetry(client *http.Client, req *http.Request) (*http.Response, error) {
	// Pin the pooled body for the whole retry window: the Transport closes
	// the body inside writeLoop, possibly before client.Do returns, and an
	// unpinned Close would recycle the bytes into the pool while this call
	// may still replay them through GetBody after a stale keep-alive.
	if pb, ok := req.Body.(*pooledRequestBody); ok {
		pb.pin()
		defer pb.unpin()
	}
	resp, err := client.Do(req)
	if err == nil || req.GetBody == nil || !staleKeepAlive(err) {
		return resp, err
	}
	replay, berr := req.GetBody()
	if berr != nil {
		return resp, err
	}
	req.Body = replay
	return client.Do(req)
}

func (p *Proxy) StreamToClient(ctx context.Context, w io.Writer, flusher http.Flusher, body []byte, endpoint ModelEndpoint, timeout time.Duration, sessionID string, options ...StreamAttemptOptions) (string, []streamToolCall, int, error) {
	release, err := p.acquireUpstream(ctx)
	if err != nil {
		return "", nil, 0, err
	}
	defer release()
	providerCfg, ok := p.config.Load().Providers[endpoint.Provider]
	if !ok {
		return "", nil, 0, fmt.Errorf("unknown provider: %s", endpoint.Provider)
	}

	opts := StreamAttemptOptions{}
	if len(options) > 0 {
		opts = options[0]
	}
	// The provider's configured timeout is a CEILING on how long one call to it
	// may take, never a floor. Raising the caller's timeout to it let one
	// stalled attempt outlast the request's fallback budget, so the walk gave
	// up with "budget exhausted after 1 attempts" instead of trying the next
	// model. Measured 2026-11-02: a 9.9k-token `work` request had a 6s attempt
	// budget, the nvidia2 provider's configured `timeout: 20s` raised the
	// attempt to 20s, the upstream stayed silent, and the client got a 503 with
	// a healthy model still untried in the chain.
	//
	// The provider's own ceiling is honored exactly as configured: it is the
	// operator's explicit per-provider timeout, and the caller already
	// clamped the attempt to the fallback budget it was given.
	if providerCfg.Timeout > 0 {
		providerTimeout := providerCfg.Timeout
		if timeout <= 0 || providerTimeout < timeout {
			timeout = providerTimeout
		}
	}
	// Deliberately no `max_interruption` floor here. Callers that need one
	// apply it BEFORE the fallback walk clamps the attempt to the budget that
	// is left (api.go's perAttemptBase, commandcode_api.go's own floor). Doing
	// it again here undid the walk's first-attempt reserve: a Command Code
	// attempt was raised back to 30s while the entire interruption budget was
	// 30s, so it timed out and the client got "budget exhausted after 1
	// attempt" with every other endpoint untried (measured 2026-11-06, every
	// ~2 minutes). Same failure class as the 2026-11-02 provider-timeout floor.
	ceiling := maxSessionInterruption
	if opts.AllowLongPrefill {
		// A very large prompt cannot produce its first event inside the
		// normal interruption window. The caller opts in and supplies a
		// timeout derived from the prompt size.
		ceiling = maxLargeContextAttemptTimeout
	}
	if timeout > ceiling {
		timeout = ceiling
	}
	maxIdle := p.streamIdleTimeout
	if opts.MaxIdleTimeout > 0 {
		maxIdle = minDuration(maxIdle, opts.MaxIdleTimeout)
	}
	// The idle watchdog also starts before the first byte, so it must cover
	// prefill too when the attempt is allowed to outlast the normal ceiling.
	if opts.AllowLongPrefill && timeout > maxIdle {
		maxIdle = timeout
	}
	if maxIdle > ceiling {
		maxIdle = ceiling
	}

	// One deadline covers the WHOLE pre-output attempt: DNS, dial, TLS,
	// response headers, and the wait for the first client-visible event.
	// Per-transport timeouts alone are not enough because they are sequential
	// (a 15s dial plus a 15s TLS handshake plus a 30s header wait can consume
	// 60s), and a request context with a fixed deadline would also kill a
	// legitimate long generation after the first byte.
	//
	// WithCancelCause lets us stop the timer when output actually reaches the
	// client without cancelling the request context. The body then remains
	// governed by the client-visible idle watchdog instead of the initial
	// attempt deadline.
	attemptCtx, attemptCancel := context.WithCancelCause(ctx)
	attemptTimeoutCause := errors.New("upstream attempt timeout")
	var attemptTimer *time.Timer
	var releaseOnce sync.Once
	releaseAttempt := func() {
		releaseOnce.Do(func() {
			if attemptTimer != nil {
				attemptTimer.Stop()
			}
		})
	}
	defer func() {
		releaseAttempt()
		attemptCancel(nil)
	}()
	if timeout > 0 {
		attemptTimer = time.AfterFunc(timeout, func() {
			attemptCancel(attemptTimeoutCause)
		})
	}

	// Use the attempt context for the request so the timer can interrupt the
	// connection/header phase. It is cancelled on timeout, but NOT when the
	// first output arrives: only the timer is stopped then, so a long body
	// phase stays alive.
	req, err := p.buildRequestOpts(attemptCtx, body, endpoint, &providerCfg, true, sessionID, opts.Scan, opts.CCParts)
	if err != nil {
		return "", nil, 0, err
	}

	// A long prefill emits no bytes the client can use. Without a keepalive the
	// client's own low-speed timer kills the connection before the upstream
	// answers, so the attempt gets no chance to use its extended budget.
	//
	// This starts before client.Do because Command Code may do its prefill
	// before sending the response headers. The first comment is delayed by a
	// full interval, so an upstream that refuses immediately (429/401) still
	// returns its real status and the caller can fail over; only a genuinely
	// slow attempt commits the 200 + SSE response.
	if opts.KeepaliveInterval > 0 {
		keepalive, stop := startSSEKeepalive(w, flusher, opts.KeepaliveInterval)
		defer stop()
		// If the caller's writer already carries the handler-level idle
		// keepalive, hand it the suppression hook so the two writers keep one
		// cadence instead of resetting each other's silence clock (which
		// halves the comment rate on long prefills).
		if ik, ok := w.(idleKeepaliveResponseWriter); ok && ik.keepalive != nil {
			ik.keepalive.mu.Lock()
			ik.keepalive.suppress = keepalive.active
			ik.keepalive.mu.Unlock()
			keepalive.onWrite = ik.keepalive.markWrite
		}
		w = keepalive
	}

	// The header wait is bounded by the SAME size-based budget as
	// time-to-first-token, not by the transport's global 30s.
	//
	// This was a live failure, not a theoretical one. The streaming path passed
	// the unbounded parent context, so `timeout` only started counting once the
	// headers had already arrived -- and for a large prompt the provider does
	// its prefill BEFORE sending them. A ~44k-token request against NVIDIA
	// therefore sat for the full 30s ResponseHeaderTimeout on every endpoint,
	// and two of those exhausted the 45s fallback budget:
	//
	//	request -> nvidia/z-ai/glm-5.3 (timeout=10s, ~44473 tokens)
	//	... 30s later ...
	//	stream fallback budget exhausted after 3 attempts in 1m0.718s (budget 45s)
	//
	// The client saw "all models unavailable" when the real problem was that
	// each attempt was allowed to run three times longer than its own budget.
	//
	// A cloned transport carries a per-attempt ResponseHeaderTimeout. The
	// clone's connection pool is new, so the attempt re-dials rather than
	// reusing base's idle connections: ResponseHeaderTimeout is a transport
	// setting with no per-request equivalent, and a request context would
	// have to also bound the body, which a long generation must not be. The
	// body phase is deliberately left unbounded: this deadline governs
	// headers only.
	//
	// Select the transport and client for this attempt; see attemptClient.
	// A prefill-sized body goes direct: the pool exists to rotate source IPs
	// for rate limits, not to carry megabytes through a free proxy. A call
	// that asks for Direct skips it too (the proxy-failure retry).
	allowProxy := proxyAllowedForBody(len(body)) && !opts.Direct
	if !allowProxy && p.proxyTries(&endpoint) > 0 {
		logProxyUnavailable(&endpoint, len(body), opts.Direct)
	}
	client, usedProxy, proxyErr := p.attemptClient(&endpoint, timeout, allowProxy, len(body))

	// Record proxy routing decision telemetry
	if p.metrics != nil {
		decision := "proxied"
		if p.effectiveProtocol(&endpoint) == protocolCommandCode {
			decision = "direct_command_code"
		} else if opts.Direct {
			decision = "direct_explicit"
		} else if !allowProxy {
			if p.proxyTries(&endpoint) <= 0 {
				decision = "direct_no_proxy"
			} else {
				decision = "direct_body_exceeded"
			}
		} else if usedProxy == nil {
			decision = "direct_pool_unavailable"
		}
		if proxyErr != nil {
			// The attempt was REFUSED, not sent direct: the operator's
			// mandatory-proxy rule forbade the only route that was left.
			// Counting it as "direct_body_exceeded" hid the refusal inside a
			// bucket that reads like a routing preference.
			decision = "proxy_mandatory_unavailable"
		}
		p.metrics.ProxyRequestDecision(decision)
	}
	if client == nil {
		// Mandatory proxy routing is enabled but no proxy is available.
		// Fail this attempt so the fallback chain can advance.
		return "", nil, 0, proxyErr
	}

	resp, err := p.doWithAuthShapeRetry(client, req)
	if err != nil {
		if errors.Is(context.Cause(attemptCtx), attemptTimeoutCause) {
			err = fmt.Errorf("upstream attempt timed out after %v: %w", timeout, context.DeadlineExceeded)
		}
		proxyTag := "direct"
		if usedProxy != nil {
			proxyTag = redactProxyURL(usedProxy.URL)
		}
		keyPrefix := "***"
		if k := providerCfg.APIKeyAt(endpoint.APIKeyIndex); len(k) >= 6 {
			keyPrefix = k[:6] + "..."
		} else if k != "" {
			keyPrefix = k[:1] + "..."
		}
		log.Printf("[debug] upstream error provider=%s model=%s key=%d apikey=%s status=0 (transport) proxy=%s err=%v",
			endpoint.Provider, endpoint.Model, endpoint.APIKeyIndex, keyPrefix, proxyTag, err)
		// Nothing has reached the client yet, so a proxy fault here is safe to
		// retry on the same endpoint with a different proxy. See proxyAttribution
		// for why every transport-layer failure on a proxied attempt belongs to
		// the proxy -- including the CONNECT status-text rejection proxyFault
		// cannot see (which used to land on the endpoint's cooldown instead).
		if proxyAttribution(err, usedProxy != nil) {
			return "", nil, 0, &ProxyError{Proxy: usedProxy, Err: err}
		}
		return "", nil, 0, &ProviderError{Err: err, Proxy: usedProxy}
	}
	// The proxy carried this request as far as a response header, so it counts
	// as proven usable and renews its readiness mark.
	if usedProxy != nil {
		p.MarkProxyReady(usedProxy.URL)
	}
	defer resp.Body.Close()

	if resp.StatusCode != 200 {
		bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamErrorBytes))
		// Keep the upstream's own words in the log. A "reason=unknown" with a
		// body truncated to its first two bytes is what made the Google 400s
		// undiagnosable: the message that names the offending field is in there.
		proxyTag := "direct"
		if usedProxy != nil {
			proxyTag = redactProxyURL(usedProxy.URL)
		}
		keyPrefix := "***"
		if k := providerCfg.APIKeyAt(endpoint.APIKeyIndex); len(k) >= 6 {
			keyPrefix = k[:6] + "..."
		} else if k != "" {
			keyPrefix = k[:1] + "..."
		}
		log.Printf("[debug] upstream error provider=%s model=%s key=%d apikey=%s status=%d proxy=%s body=%s",
			endpoint.Provider, endpoint.Model, endpoint.APIKeyIndex, keyPrefix, resp.StatusCode, proxyTag, truncateErrBytes(bodyBytes, 600))
		// Command Code error statuses go through the same CC_STATUS_MAP
		// the non-streaming path applies (api.go), so the cooldown
		// classifier sees the OpenAI-equivalent status on streaming
		// attempts too. Without it a raw 402 bypasses the transient 429
		// escalation curve and walks into a soft ban after three
		// consecutive failures.
		if p.effectiveProtocol(&endpoint) == protocolCommandCode {
			if mapped := ccMapError(resp.StatusCode, bodyBytes); mapped != nil {
				if ra := ParseRetryAfter(resp.Header.Get("Retry-After")); ra > mapped.RetryAfter {
					mapped.RetryAfter = ra
				}
				return "", nil, 0, mapped
			}
		}
		// Treat LB health check / maintenance responses as transient transport
		// failures so they trigger fallback without penalizing the endpoint.
		if isLBHealthCheckResponse(resp.StatusCode, resp.Header, bodyBytes) {
			return "", nil, 0, &ProviderError{StatusCode: 0, Body: bodyBytes, RetryAfter: ParseRetryAfter(resp.Header.Get("Retry-After")), Proxy: usedProxy}
		}
		return "", nil, 0, &ProviderError{StatusCode: resp.StatusCode, Body: bodyBytes, RetryAfter: ParseRetryAfter(resp.Header.Get("Retry-After")), Proxy: usedProxy}
	}

	// A 200 without an SSE content type means the provider ignored stream:true
	// and returned a plain JSON body. Forwarding that as SSE would garble the
	// client's stream (abrupt / malformed termination), so treat it as a failure
	// and fall back to the next model in the chain. Command Code is exempt: its
	// /v1/generate always answers with an NDJSON event stream whose Content-
	// Type is not text/event-stream, and the translator below turns it into SSE.
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") && p.effectiveProtocol(&endpoint) != protocolCommandCode {
		bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamErrorBytes))
		resp.Body.Close()
		if isLBHealthCheckResponse(resp.StatusCode, resp.Header, bodyBytes) {
			return "", nil, 0, &ProviderError{StatusCode: 0, Body: bodyBytes, RetryAfter: ParseRetryAfter(resp.Header.Get("Retry-After")), Proxy: usedProxy}
		}
		return "", nil, 0, &ProviderError{StatusCode: resp.StatusCode, Body: bodyBytes, RetryAfter: ParseRetryAfter(resp.Header.Get("Retry-After")), Proxy: usedProxy}
	}

	// Guard only the first byte with the size-based timeout. Once the stream
	// starts producing output we stream the rest under the parent context so a
	// long generation is never cut off mid-stream. The idleTimeoutReader on top
	// catches upstream stalls that neither emit an SSE error nor close the
	// connection: if no chunk arrives within the configured stream idle timeout
	// we treat it as a failure and fall back to the next model instead of
	// hanging the client indefinitely.
	firstCtx, firstCancel := context.WithTimeout(attemptCtx, timeout)
	defer firstCancel()

	// When the endpoint was addressed with the Responses API, translate the
	// upstream stream back into Chat Completions SSE before anything else sees
	// it. Everything downstream -- the buffering-until-first-content rule, the
	// tool-call accumulation, the [DONE] framing -- is protocol-agnostic and
	// works unchanged on the translated bytes. Command Code's NDJSON event
	// stream is translated the same way.
	var src io.Reader = resp.Body
	switch p.effectiveProtocol(&endpoint) {
	case protocolResponses:
		src = newResponsesSSEToChatReader(resp.Body)
	case protocolCommandCode:
		src = newCCStreamToChatReader(resp.Body, ccBodyModel(body, endpoint.Model), time.Now().Unix())
	}

	guarded := &firstByteReader{r: src, firstCtx: firstCtx}
	idle := newIdleTimeoutReader(guarded, maxIdle)
	defer idle.Close()

	// Every write that reaches the client is progress: release the initial
	// attempt deadline, reset the client-visible idle watchdog, and tell the
	// gateway to start a fresh interruption window for a possible failover.
	progress := func() {
		idle.MarkProgress()
		releaseAttempt()
		if opts.OnProgress != nil {
			opts.OnProgress()
		}
	}
	streamOut := io.Writer(w)
	streamOut = &progressWriter{w: streamOut, progress: progress}

	partial, toolCalls, completionTokens, sErr := p.streamSSE(streamOut, flusher, idle, endpoint.Model, opts.Reasoning, opts)
	if sErr != nil && errors.Is(context.Cause(attemptCtx), attemptTimeoutCause) {
		sErr = fmt.Errorf("upstream attempt timed out after %v: %w", timeout, context.DeadlineExceeded)
	}
	if sErr != nil && usedProxy != nil && proxyFault(sErr) {
		// The stream died at the transport layer with a proxy in the path, so the
		// proxy takes the penalty. MidStream is set because content may already
		// have been flushed: the caller must move to the NEXT model rather than
		// re-run this endpoint, which would repeat what the client already saw.
		return partial, toolCalls, completionTokens, &ProxyError{Proxy: usedProxy, Err: sErr, MidStream: true}
	}
	return partial, toolCalls, completionTokens, sErr
}

// firstByteReader applies firstCtx (the size-based timeout) to only the first
// byte(s) of the stream. One background goroutine serves every Read until
// the first byte arrives (or the context expires); after that, reads go
// straight to the underlying reader with no goroutine and no channel. The
// previous shape spawned a goroutine per Read attempt, so a provider that
// dribbles (0, nil) replies paid a goroutine + channel per call.
type firstByteReader struct {
	r        io.Reader
	firstCtx context.Context
	once     sync.Once
	released bool
	// startOnce launches the single reader goroutine; reqCh carries the
	// caller's buffer per attempt and resCh its result. The goroutine exits
	// once the first byte (or a terminal error) has been delivered.
	startOnce sync.Once
	reqCh     chan []byte
	resCh     chan firstByteResult
}

type firstByteResult struct {
	n   int
	err error
}

func (f *firstByteReader) start() {
	f.startOnce.Do(func() {
		f.reqCh = make(chan []byte, 1)
		f.resCh = make(chan firstByteResult, 1)
		go func() {
			for p := range f.reqCh {
				n, err := f.r.Read(p)
				f.resCh <- firstByteResult{n, err}
				if n > 0 || err != nil {
					return
				}
			}
		}()
	})
}

func (f *firstByteReader) Read(p []byte) (int, error) {
	if f.released {
		return f.r.Read(p)
	}
	f.start()
	// Hand the caller's buffer to the goroutine. It is not touched again
	// until the matching result arrives below, so the handoff is safe.
	f.reqCh <- p
	select {
	case <-f.firstCtx.Done():
		// The goroutine may still be blocked in f.r.Read. Close the
		// underlying reader so that Read returns and the goroutine can exit,
		// avoiding a leak. The deferred idle.Close()/resp.Body.Close() will close
		// it again (idempotent for a net/http body).
		//
		// SAFETY: f.r is always a *http.Response.Body (set in StreamToClient),
		// which implements io.Closer. If a future change wraps f.r in a
		// non-closer reader, this type assertion will fail and the goroutine
		// will leak until the connection is closed by some other means. Always
		// ensure f.r implements io.Closer.
		if c, ok := f.r.(io.Closer); ok {
			c.Close()
		}
		// Wait for the background read to finish and send on resCh before
		// returning, so the caller's buffer is no longer being written when
		// Read returns.
		res := <-f.resCh
		return res.n, f.firstCtx.Err()
	case res := <-f.resCh:
		// Only release the first-byte timeout once we actually received data.
		// An io.Reader may return (0, nil) which doesn't count as "first byte".
		if res.n > 0 || res.err != nil {
			f.once.Do(func() { f.released = true })
		}
		return res.n, res.err
	}
}

// Close closes the underlying reader so an idle watchdog (idleTimeoutReader) can
// unblock a Read that is blocked inside the firstByteReader goroutine.
func (f *firstByteReader) Close() error {
	if c, ok := f.r.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

// streamIdleTimeout bounds the time the CLIENT may see no output while an
// upstream stream is active. It is reset when output reaches the client, and
// also when the upstream produces tokens the client cannot see yet: tool-call
// deltas held until the call is complete, or a reasoning block still buffered
// before the release point. What does NOT reset it is traffic that carries no
// model output at all — role-only preambles and keepalive comments — because a
// provider can send those for minutes without producing anything, and that is
// the stall the watchdog exists to catch.
//
// In other words this is a liveness detector for the upstream, not a cap on
// how long the client waits for output: a tool call whose arguments stream
// for two minutes is a working model, not a hung one.
//
// If an upstream stalls (rate limit, dropped connection that never returns EOF,
// etc.) without emitting an SSE error event, we detect it here and fall back to
// the next model instead of hanging the client indefinitely. The value is
// configurable through Proxy.SetStreamIdleTimeout, but is capped at the
// maximum session interruption so no setting can break the 30s contract.
const defaultStreamIdleTimeout = maxSessionInterruption

// idleTimeoutReader wraps an io.Reader and returns an error if no data is read
// for longer than timeout. It is used to detect mid-stream stalls that produce
// neither an SSE error event nor a connection close. On idle expiry it closes
// the underlying reader (when it implements io.Closer) to unblock any in-flight
// Read so the error can propagate and trigger a fallback.
//
// SAFETY: A dedicated watchdog goroutine waits on the timer channel. Only a
// progress event (client-visible output, or upstream token activity) sends a
// reset signal; the watchdog drains the timer channel and resets it. This
// avoids the classic timer.Reset-after-fire race: with time.AfterFunc there is
// no channel to drain, so Reset on a fired timer is undefined. Using
// time.NewTimer + an explicit drain in the watchdog goroutine makes the reset
// safe. The goroutine exits when the timer fires (timeout) or when Close() is
// called (stream done).
type idleTimeoutReader struct {
	r       io.Reader
	timeout time.Duration
	mu      sync.Mutex
	timer   *time.Timer
	closed  atomic.Bool
	resetCh chan struct{}
	// idle records that the watchdog fired. Without it the Read that follows
	// returns whatever closing the body produced -- an io.EOF, a bare
	// "read on closed response body", or a reset -- and the caller cannot tell a
	// deliberate idle timeout from a stream that simply ended. See Read.
	idle atomic.Bool
}

// errStreamIdle is returned by idleTimeoutReader.Read once the watchdog has
// fired. It is a net.Error timeout rather than a bare error so that proxyFault
// can charge the proxy in the path (and, on a direct connection, so the
// cooldown classifier sees a retryable timeout rather than an EOF that looks
// like a normally ended stream).
type streamIdleError struct{}

func (streamIdleError) Error() string {
	return "stream idle timeout: no data within the configured window"
}
func (streamIdleError) Timeout() bool   { return true }
func (streamIdleError) Temporary() bool { return true }

var errStreamIdle error = streamIdleError{}

func newIdleTimeoutReader(r io.Reader, timeout time.Duration) *idleTimeoutReader {
	if timeout <= 0 {
		timeout = defaultStreamIdleTimeout
	}
	i := &idleTimeoutReader{
		r:       r,
		timeout: timeout,
		resetCh: make(chan struct{}, 1),
	}
	// Start the client-visible watchdog when the attempt starts, not on the
	// first raw upstream read. A provider can send role-only preambles or
	// keepalives for minutes without sending anything the client can use;
	// those bytes must not reset this timer.
	i.timer = time.NewTimer(i.timeout)
	go i.watchdog()
	return i
}

// MarkProgress records that output reached the client and starts a fresh idle
// window. Upstream bytes alone do not call this: only the write path knows
// whether an event was visible to the client or was still being buffered.
func (i *idleTimeoutReader) MarkProgress() {
	i.resetWindow()
}

// MarkUpstreamActivity records that the upstream is still producing output
// even though nothing has reached the client yet. streamSSE calls it for every
// event carrying model tokens -- tool-call deltas coalesced until [DONE]
// time, and a reasoning block still held before the release point. The
// watchdog's job is to catch a stalled upstream, not to cap how long the
// client waits for output, so a live model must never be charged for it.
func (i *idleTimeoutReader) MarkUpstreamActivity() {
	i.resetWindow()
}

// resetWindow asks the watchdog for one more full idle window. Deliberately
// not evidence of client-visible output: it only proves the other side is
// alive, which is why both entry points share it.
func (i *idleTimeoutReader) resetWindow() {
	if i.closed.Load() {
		return
	}
	// Non-blocking send: if a reset is already pending, the watchdog will
	// reset once and the latest progress is covered by that reset.
	select {
	case i.resetCh <- struct{}{}:
	default:
	}
}

func (i *idleTimeoutReader) Read(p []byte) (int, error) {
	i.mu.Lock()
	if i.closed.Load() {
		timedOut := i.idle.Load()
		i.mu.Unlock()
		if timedOut {
			return 0, errStreamIdle
		}
		return 0, io.EOF
	}
	i.mu.Unlock()

	n, err := i.r.Read(p)

	i.mu.Lock()
	if err != nil {
		// Read failed: stop the timer so the watchdog can exit promptly.
		if i.timer != nil {
			i.timer.Stop()
		}
	}
	timedOut := i.idle.Load()
	i.mu.Unlock()
	if err != nil && timedOut {
		// The watchdog closed the body to end a stalled stream, and the error we
		// got back is that close, not the stream itself. Report the timeout so the
		// proxy in the path is charged and the chain moves on.
		return 0, errStreamIdle
	}
	return n, err
}

// watchdog blocks on the timer channel. On timeout it closes the reader
// (triggering a fallback). On reset signal it drains the timer channel and
// resets for another cycle. Exits on timeout or when Close() sets i.closed.
func (i *idleTimeoutReader) watchdog() {
	for {
		select {
		case <-i.timer.C:
			i.onIdle()
			return
		case <-i.resetCh:
			i.mu.Lock()
			if i.closed.Load() {
				i.mu.Unlock()
				return
			}
			// Drain the timer channel before resetting. If the timer fired
			// between our select cases, the channel has a value we must consume
			// before Reset, otherwise the next cycle could fire immediately.
			select {
			case <-i.timer.C:
			default:
			}
			i.timer.Reset(i.timeout)
			i.mu.Unlock()
		}
	}
}

func (i *idleTimeoutReader) onIdle() {
	i.mu.Lock()
	defer i.mu.Unlock()
	if i.closed.Swap(true) {
		return
	}
	i.idle.Store(true)
	if c, ok := i.r.(io.Closer); ok {
		c.Close()
	}
}

// Close stops the idle timer and closes the underlying reader. It is called
// when the stream completes normally so the watchdog can't fire afterwards.
// It also signals the watchdog goroutine to exit.
func (i *idleTimeoutReader) Close() error {
	i.mu.Lock()
	if i.closed.Swap(true) {
		i.mu.Unlock()
		return nil
	}
	if i.timer != nil {
		i.timer.Stop()
	}
	i.mu.Unlock()

	// Wake the watchdog so it sees i.closed == true and exits.
	select {
	case i.resetCh <- struct{}{}:
	default:
	}

	if c, ok := i.r.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

// sseScanBufPool recycles the bufio.Scanner's initial buffer. Every streaming
// attempt allocated a fresh 16KB slice (measured at ~21% of the gateway's
// streaming allocations); the scan is bounded and the buffer is not retained
// past the attempt, so it is safe to reuse.
var sseScanBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 16*1024)
		return &b
	},
}

// streamTCIndex maps a tool-call Index to its slot in the replay
// accumulator slice, so commitAccumulate's per-delta lookup is O(1)
// instead of a linear scan of *tcs (Round 60: the 50-index fixture
// showed commitAccumulate at 22% cum; the scan is O(deltas*calls),
// the map is O(1) per delta). Insertion order is the slice order:
// the map only records positions, never reorders. A nil map (tests
// and legacy call sites that pass nil) falls back to the linear scan,
// which keeps every existing caller byte-identical. Entries are
// added when a slot is created and never removed (the slice never
// shrinks inside a stream), so no invalidation is needed. The
// append sites that grow *tcs outside the folds (patch/scrub tails)
// must register through streamTCIndexAdd, or the map would miss a
// live slot; syncForSlot covers the case where they append directly.
type streamTCIndex map[int]int

// lookup resolves idx to its slot, answering (slot, true) on a hit.
// It reports false for a miss or a nil map.
func (m streamTCIndex) lookup(idx int) (int, bool) {
	if m == nil {
		return 0, false
	}
	pos, ok := m[idx]
	return pos, ok
}

// observe records the slice position of a slot created by a caller
// that appends to *tcs directly (the patch/scrub tails). A nil map
// is a no-op: the linear scan remains authoritative.
func (m streamTCIndex) observe(idx, pos int) {
	if m == nil {
		return
	}
	if _, ok := m[idx]; !ok {
		m[idx] = pos
	}
}

// slotFor returns the position of the slot for idx in *tcs, creating
// it (appended at the end, exactly as the linear scan did) when
// absent. fresh reports whether the slot was just created. A nil
// map scans linearly and records nothing; a map that misses a slot
// the slice already holds (a direct append that skipped observe)
// rescues it by scanning and recording before returning, so the map
// can never answer a wrong slot.
func (m streamTCIndex) slotFor(tcs *[]streamToolCall, idx int) (pos int, fresh bool) {
	if m != nil {
		if p, ok := m[idx]; ok && p < len(*tcs) && (*tcs)[p].Index == idx {
			return p, false
		}
	}
	for i := range *tcs {
		if (*tcs)[i].Index == idx {
			if m != nil {
				m[idx] = i
			}
			return i, false
		}
	}
	*tcs = append(*tcs, streamToolCall{Index: idx})
	pos = len(*tcs) - 1
	if m != nil {
		m[idx] = pos
	}
	return pos, true
}

// chatStreamScratch bundles the per-stream working state both streaming
// surfaces (streamSSE and the Responses translator) allocate fresh per
// attempt: the decode targets, the span folds and the markup scrubber.
// Escape analysis moved all five to the heap per stream (the fold captures
// by ref, the decode targets are passed by address, the scrubber is built
// by a constructor); pooled, one allocation serves every attempt and the
// slice capacities ride along. reset() re-zeroes everything the previous
// stream left behind, keeping capacities; it is called on every Get and
// before every Put, so a recycled value is indistinguishable from fresh.
type chatStreamScratch struct {
	scratch     chunkDecode
	fold        fastChunkFold
	evFold      eventFold
	scratchTool toolDecode
	markup      markupStreamState
	// tcIndex is the recycled replay-slot index (streamTCIndex): the
	// per-stream map from a provider's tool-call index to its accumulator
	// slot. Cleared -- not dropped -- by reset(), so a tool-heavy stream stops
	// paying the map's growth ladder once per attempt.
	tcIndex streamTCIndex
	// pendingTCs is the recycled pending-tool-call map. Its shells are
	// pool-owned (see pendingTCNew), so clearing the map loses no state and
	// keeps the bucket array for the next stream.
	pendingTCs map[int]*pendingTC
	// Per-stream tool-call pre-sizing (Round 38): argsGrow is the
	// largest arguments length any tool call on this stream has
	// presented. It starts at zero (reset) and doubles as the stream's
	// own peak tracker: commitPending/commitAccumulate grow a new
	// slot's argsB straight to it (floored by argsInitCap, Round 59, so
	// the first slot on a stream skips the append ladder too) so the
	// append ladder stops re-doubling from zero on every fold (200 events
	// x ~13B pieces = 200 reallocations and ~1300B of copies per stream
	// on the fixture shape). reset zeroes it: the peak is a stream
	// property, never carried across streams.
	argsGrow int
}

func (s *chatStreamScratch) reset() {
	s.scratch.reset()
	s.fold.reset()
	s.evFold.reset()
	s.scratchTool.reset()
	s.markup = markupStreamState{}
	// clear, not nil: the buckets are the capacity we are keeping.
	if len(s.tcIndex) > 0 {
		clear(s.tcIndex)
	}
	if len(s.pendingTCs) > 0 {
		clear(s.pendingTCs)
	}
	// The arguments peak is a stream property: zeroed per stream.
	s.argsGrow = 0
}

var chatStreamScratchPool = sync.Pool{
	New: func() any { return new(chatStreamScratch) },
}

func chatStreamScratchGet() *chatStreamScratch {
	s := chatStreamScratchPool.Get().(*chatStreamScratch)
	s.reset()
	return s
}

func chatStreamScratchPut(s *chatStreamScratch) {
	s.reset()
	chatStreamScratchPool.Put(s)
}

// sseBufPool recycles streamSSE's three per-event buffers. Each is fresh per
// attempt today, so every attempt pays the growth-from-zero doublings (and
// the copies) to reach the largest event size; pooled, an attempt reuses a
// buffer already at that size. The buffers never escape streamSSE: their
// bytes are written to the client synchronously inside the call.
var sseBufPool = sync.Pool{
	New: func() any { return new(bytes.Buffer) },
}

func sseBufGet() *bytes.Buffer {
	b := sseBufPool.Get().(*bytes.Buffer)
	b.Reset()
	return b
}

func sseBufPut(b *bytes.Buffer) {
	// A runaway event would leave a huge backing array in the pool; drop
	// anything past the scanner's own comfort bound (64KB) to the GC.
	if b.Cap() <= 64*1024 {
		sseBufPool.Put(b)
	}
}

// terminalFramePool recycles the [DONE]-time tool-call frame buffer across
// attempts. A synthesized frame carries the whole escaped arguments payload --
// the tool call the model produced -- so a fresh buffer paid the exact-size
// allocation once per attempt (7.3 KiB/op on the tool-bearing fixture, 40% of
// its alloc bytes) and, before the capacity rode along, one per call in a
// parallel turn. The bytes are written to the client synchronously before the
// buffer is recycled, exactly like sseBufPool's three buffers. An oversized
// frame is dropped to the GC rather than pinned between requests.
var terminalFramePool = sync.Pool{New: func() any { b := make([]byte, 0, 512); return &b }}

func terminalFrameGet() *[]byte {
	b := terminalFramePool.Get().(*[]byte)
	*b = (*b)[:0]
	return b
}

func terminalFramePut(b *[]byte) {
	if cap(*b) <= 64*1024 {
		terminalFramePool.Put(b)
	}
}

// streamTCIndexPool and pendingTCMapPool recycle the two per-stream tool-call
// maps. Both are PROMOTION-gated in production (a stream builds one only once it
// proves tool-heavy), so they are drawn at that promotion site and returned once
// per stream -- never on scratch Get, which would hand a live map to a
// content-only stream and defeat the R60/R86 laziness. Returned maps are cleared
// rather than dropped, so the bucket array is the capacity being kept. A map
// that grew past maxRecycledMapLen came from a pathological turn: it is dropped
// to the GC instead of being pinned between requests.
var (
	streamTCIndexPool = sync.Pool{New: func() any {
		return make(streamTCIndex, 16)
	}}
	pendingTCMapPool = sync.Pool{New: func() any {
		return map[int]*pendingTC{}
	}}
)

// maxRecycledMapLen is the entry count past which a per-stream tool-call map is
// dropped instead of recycled (see streamTCIndexPool).
const maxRecycledMapLen = 4096

func streamTCIndexGet() streamTCIndex {
	m := streamTCIndexPool.Get().(streamTCIndex)
	clear(m)
	return m
}

func streamTCIndexPut(m streamTCIndex) {
	if m == nil || len(m) > maxRecycledMapLen {
		return
	}
	clear(m)
	streamTCIndexPool.Put(m)
}

func pendingTCMapGet() map[int]*pendingTC {
	m := pendingTCMapPool.Get().(map[int]*pendingTC)
	clear(m)
	return m
}

func pendingTCMapPut(m map[int]*pendingTC) {
	if m == nil || len(m) > maxRecycledMapLen {
		return
	}
	clear(m)
	pendingTCMapPool.Put(m)
}

// requestBodyBufPool recycles the rewritten request bodies that buildRequest
// hands to the upstream. ReplaceModelName splices the model name into (almost)
// the whole client body, so every attempt of every request paid for a fresh
// copy of the entire conversation -- 38% of allocated bytes under load, and
// the GC scanning it. The buffer's lifetime is owned by the request body: the
// transport closes it exactly once on every path (transferWriter.writeBody
// always closes BodyCloser after copying; every early-error return in
// Transport.roundTrip and Client.send closes it too), so the closer returns
// it to the pool. A GetBody replay mints a reader over a snapshot copy and
// never owns the buffer, so a stale-connection retry can never read bytes a
// concurrent request has since recycled and overwritten.
var requestBodyBufPool = sync.Pool{
	New: func() any {
		b := make([]byte, 0, 64*1024)
		return &b
	},
}

const maxPooledRequestBody = 8 << 20 // 8 MiB: cap one pooled buffer so a 32 MiB large-context body cannot linger

// pooledRequestBody is a request body whose backing array is owned by
// requestBodyBufPool. Its Close returns the array to the pool, exactly once,
// but only when the buffer is not pinned for a stale-retry window: the first
// attempt's Transport.Close fires inside writeLoop, before doWithStaleRetry
// has decided whether to replay the body through GetBody. Recycling at that
// point let a concurrent request overwrite the bytes before the replay read
// them. doWithStaleRetry pins the body across its whole window (pin/unpin);
// GetBody mints a fresh reader over the same, still-pinned bytes; the
// buffer returns to the pool when both the transport is done and the pin is
// released.
type pooledRequestBody struct {
	r        *bytes.Reader
	buf      *[]byte
	mu       sync.Mutex
	done     bool // Transport.Close has fired
	held     bool // doWithStaleRetry's retry window is open
	recycled bool // buffer already returned to the pool
}

func newPooledRequestBody(buf []byte) *pooledRequestBody {
	bp := new([]byte)
	*bp = buf
	return &pooledRequestBody{r: bytes.NewReader(buf), buf: bp}
}

func (p *pooledRequestBody) Read(d []byte) (int, error) { return p.r.Read(d) }

func (p *pooledRequestBody) Close() error {
	p.mu.Lock()
	if p.done {
		p.mu.Unlock()
		return nil
	}
	p.done = true
	recycle := !p.held
	p.mu.Unlock()
	if recycle {
		p.recycle()
	}
	return nil
}

// pin opens the stale-retry window: Close stops recycling until unpin.
func (p *pooledRequestBody) pin() {
	p.mu.Lock()
	p.held = true
	p.mu.Unlock()
}

// unpin closes the window; if the transport already closed the body, this
// is the moment the buffer goes back to the pool.
func (p *pooledRequestBody) unpin() {
	p.mu.Lock()
	p.held = false
	done := p.done
	p.mu.Unlock()
	if done {
		p.recycle()
	}
}

func (p *pooledRequestBody) recycle() {
	p.mu.Lock()
	if p.recycled || !p.done {
		p.mu.Unlock()
		return
	}
	p.recycled = true
	p.mu.Unlock()
	b := *p.buf
	*p.buf = nil
	// Keep the capacity for the next body of about this size; an outsized
	// buffer is dropped so a single huge request cannot pin memory.
	if cap(b) <= maxPooledRequestBody {
		*p.buf = b
		requestBodyBufPool.Put(p.buf)
	}
}

// pooledGetBody replays the body bytes. It serves doWithStaleRetry's retry
// while the body is pinned, so the reader may share the backing array: the
// pin guarantees no recycle (and therefore no refill) can happen until the
// retry window closes. The replayed reader is a NopCloser: it owns nothing,
// and the primary body's recycle remains the single return path.
func pooledGetBody(data []byte) func() (io.ReadCloser, error) {
	return func() (io.ReadCloser, error) {
		return io.NopCloser(bytes.NewReader(data)), nil
	}
}

// streamSSE translates an upstream SSE stream into the client-facing SSE
// stream. The optional options carry the per-attempt hooks; the zero value
// keeps the historical behaviour (no first-output notification).
func (p *Proxy) streamSSE(w io.Writer, flusher http.Flusher, body io.Reader, upstreamModel string, reasoning *strings.Builder, options ...StreamAttemptOptions) (string, []streamToolCall, int, error) {
	eventBuf := sseBufGet()
	scanner := bufio.NewScanner(body)
	bufp := sseScanBufPool.Get().(*[]byte)
	buf := *bufp
	scanner.Buffer(buf, 16*1024*1024)
	defer func() {
		// The scanner holds only the slice it was handed; if it had to grow
		// past this, leave the grown buffer to the GC rather than cache a
		// runaway size.
		if cap(buf) <= 64*1024 {
			*bufp = buf[:0]
			sseScanBufPool.Put(bufp)
		}
	}()

	// Buffer events until the first real content token, first tool call, or
	// [DONE] arrives. Upstream errors (SSE error events, or non-200 status
	// handled by the caller) almost always occur before any content, so
	// discarding the buffer on error means the client receives nothing and we
	// can fall back to the next model with no duplicated output.
	buffered := sseBufGet()
	// out carries one event to the client: the event bytes and the blank line
	// that terminates it, in a single write.
	out := sseBufGet()
	defer func() {
		sseBufPut(buffered)
		sseBufPut(out)
		sseBufPut(eventBuf)
	}()
	var acc strings.Builder
	// The accumulator holds the whole streamed reply for a possible
	// mid-stream replay. It starts unsized so tool-only and short replies
	// (the common -tool-calls case) pay no 16 KiB buffer; growAccumulator
	// below promotes to 16 KiB once the reply crosses 4 KiB, preserving
	// the round-63 win for text replies without taxing streams that never
	// reach it.
	// One decode target for the whole stream: the events it is fed arrive
	// one at a time, and reusing it keeps the decoder's slice capacity.
	// The working state lives in a pooled chatStreamScratch: escape
	// analysis moved each piece to the heap per stream.
	ss := chatStreamScratchGet()
	defer chatStreamScratchPut(ss)
	scratch := &ss.scratch
	fold := &ss.fold
	evFold := &ss.evFold
	scratchTool := &ss.scratchTool
	markupState := &ss.markup
	tcs := []streamToolCall{}
	// Slot index for the replay accumulator (Round 60): allocated
	// lazily on the first tool-bearing fold, so a content-only stream
	// never pays the map. commitAccumulate and the accumulate* folds
	// resolve idx -> slot through it; the patch/scrub append sites
	// below register through observe. Round 105: it is drawn from a pool at
	// the promotion sites below and returned there, so its bucket array is
	// recycled without disturbing the nil-means-lazy contract.
	var tcIndex streamTCIndex
	released := false
	completionTokens := 0
	// onFirstOutput fires once, when the first content-bearing event is
	// released to the client. That is the exact moment the session has
	// produced its first token: before it, the upstream has only sent
	// keepalives, role-only preambles or nothing at all.
	var onFirstOutput func()
	if len(options) > 0 {
		onFirstOutput = options[0].OnFirstOutput
	}
	firstOutputSent := false
	markFirstOutput := func() {
		if firstOutputSent || onFirstOutput == nil {
			return
		}
		firstOutputSent = true
		onFirstOutput()
	}
	// sseComments counts the comment lines dropped by the scan loop below, so
	// the router can expose how much upstream chatter is being filtered out of
	// the event path. Reported to metrics after the loop, on every return path
	// that touches the scanner.
	sseComments := 0
	// Deferred rather than reported at each return: the drop can happen on a
	// clean finish, a mid-stream error that triggers fallback, or a flush
	// failure, and an error path is exactly when the upstream chatter is
	// worth knowing about.
	defer func() { p.recordSSEComments(sseComments) }()

	// When toolCalls is disabled, forward all events verbatim without any
	// coalescing. This preserves compatibility with clients that handle raw
	// tool-call deltas themselves.
	toolCalls := p.toolCalls.Load()

	// The reader body is the idle watchdog on the normal paths (see
	// StreamToClient). Upstream token activity feeds it even when nothing
	// reaches the client: a tool call buffered until complete, or a
	// reasoning block held before the release point, is a working upstream,
	// not a stalled one. Tests pass a plain reader and get nothing to mark.
	var markUpstreamActivity func()
	if m, ok := body.(interface{ MarkUpstreamActivity() }); ok {
		markUpstreamActivity = m.MarkUpstreamActivity
	}

	// A model patch rewrites one upstream model's output (e.g. tool
	// calls a model traps inside its thinking block). It is nil for
	// every model without a registered patch, in which case the
	// stream is untouched. Tool-call handling is ONE feature: with
	// -tool-calls off no patch runs, so the client sees the stream
	// exactly as the upstream produced it.
	var patch ModelPatch
	if toolCalls {
		patch = modelPatchFor(upstreamModel)
	}
	var patchState PatchStreamState
	// markupState (from the pooled scratch above) scrubs leaked tool-call
	// markup out of the content field of every chunk, whatever the
	// upstream model. Same flag.
	if patch != nil {
		if sb, ok := patch.(interface{ SetToolSchemas(*toolSchemaSet) }); ok {
			var ts *toolSchemaSet
			if len(options) > 0 {
				ts = options[0].ToolsSchema
			}
			sb.SetToolSchemas(ts)
		}
		patchState = patch.BeginStream()
	}

	// Capture the model name from the stream so synthesized tool call events
	// can mirror it back to the client.
	streamModel := ""

	// Per-index tool call accumulator. Providers stream tool calls as multiple
	// deltas (name, then arguments across chunks). We suppress tool-only delta
	// events from the client and only emit the complete tool call once at
	// [DONE] time. Half-formed or truncated tool calls produce artifacts like
	// `maki_unknown_tool` on the client side; coalescing them atomically
	// avoids that entirely.
	//
	// R86: the map is lazy -- most streams never carry a tool call, and an
	// eager map paid one allocation (plus hash seed) per attempt for
	// nothing. ensurePending runs before every write cluster; reads
	// (takePendingToolCallIndex, the synthesis range, the release defer)
	// are nil-safe in Go and need no guard.
	// Round 105: the map is drawn from a pool at first promotion (below), so
	// a tool-heavy stream pays its growth ladder once per process instead of
	// once per attempt. A stream that never promotes one sees nil, exactly as
	// R86 intended.
	var pendingToolCalls map[int]*pendingTC
	ensurePending := func() {
		if pendingToolCalls == nil {
			pendingToolCalls = pendingTCMapGet()
		}
	}
	// R85: shells in pendingToolCalls are pool-owned; every return path
	// releases them through this defer. Entries are value mirrors of tcs
	// slots after the first fold (seedPendingFromStreamTC), so aliasing
	// their buffers is safe and the release never touches tcs state.
	//
	// Round 105: the map is pooled too, and its return is registered FIRST
	// so it runs LAST -- the shells must be back in their own pool before the
	// map that held them is cleared and reused.
	defer func() { pendingTCMapPut(pendingToolCalls) }()
	defer func() {
		pendingTCReleaseAll(pendingToolCalls)
		streamTCIndexPut(tcIndex)
	}()

	// buffered is the pre-release prefix. flushBuffered folds it into the
	// accumulator and writes it, in that order, so the fallback replay sees
	// exactly what the client received. heldSince is when the FIRST held
	// event arrived; the hold is time-boxed by maxPreReleaseHold so the
	// client sees an update at least once per second even when the stream
	// never releases.
	heldSince := time.Time{}
	flushBuffered := func() error {
		if buffered.Len() == 0 {
			return nil
		}
		accumulateDelta(&acc, &tcs, buffered.Bytes(), reasoning, scratch, fold, &ss.argsGrow, tcIndex)
		if _, err := w.Write(buffered.Bytes()); err != nil {
			return err
		}
		buffered.Reset()
		heldSince = time.Time{}
		flusher.Flush()
		return nil
	}
	// synthesizeTextDelta builds one SSE event carrying a text or reasoning
	// delta. The upstream's own event was already forwarded with the
	// fragment the scrubber held back missing from it, so the remainder
	// needs an event of its own.
	synthesizeTextDelta := func(field, text, model string) []byte {
		// HTML escaping is off: the upstream's own event carried the text
		// verbatim, and a client that reads the stream as bytes must see
		// the same characters here ("<" must not become "\\u003c").
		var buf bytes.Buffer
		enc := json.NewEncoder(&buf)
		enc.SetEscapeHTML(false)
		if err := enc.Encode(map[string]any{
			"id":      "airouter-tail",
			"object":  "chat.completion.chunk",
			"created": time.Now().Unix(),
			"model":   model,
			"choices": []map[string]any{{
				"index": 0,
				"delta": map[string]any{field: text},
			}},
		}); err != nil {
			return nil
		}
		return []byte("data: " + strings.TrimRight(buf.String(), "\n") + "\n\n")
	}

	// processEvent handles one fully-formed SSE event (raw bytes, ending in a
	// blank line). It extracts errors, decides whether the stream is now
	// "released" (safe to flush), and either flushes or buffers the event.
	processEvent := func(raw []byte) error {
		// loggedRaw is the event as it arrived; raw may be rewritten by the
		// patch and scrubber below, which re-derive the payload each time they
		// change it. finalPayload is the payload of the event as processEvent
		// finally forwards it, and every check below reads it instead of
		// re-walking the framing to find the data line.
		// Framing span of the payload inside raw, computed once: the
		// payload, the needle scan, the payload gates and both fused
		// folds read it instead of re-walking the framing. sseFraming
		// derives finalPayload from the same walk (sseDataPayload
		// would walk the lines a second time). Recomputed when the
		// patch or scrubber rewrites raw (rewriteSSEEventData returns
		// a fresh event).
		finalPayload, spanStart, spanEnd, spanAt, spanLead, spanStop, spanOK := sseFraming(raw)
		if spanOK && !bytes.Equal(raw[spanStart:spanEnd], finalPayload) {
			spanOK = false
		}
		// A model patch rewrites the event before anything else
		// sees it: tags are stripped from the thinking fields and
		// any tool call the event completes is registered like an
		// upstream tool call, so it is synthesized at [DONE] time
		// (see the post-loop code below).
		if patch != nil {
			payload := finalPayload
			cleaned, extracted := patch.TransformStreamChunk(patchState, payload)
			for _, c := range extracted {
				ensurePending()
				idx := takePendingToolCallIndex(pendingToolCalls)
				ptc := pendingTCNew()
				ptc.idB = append(ptc.idB, c.ID...)
				ptc.nameB = append(ptc.nameB, c.Name...)
				ptc.argsB = append(ptc.argsB, c.Arguments...)
				ptc.argsReceived = true
				ptc.complete = true
				pendingToolCalls[idx] = ptc
				// Also accumulate for the fallback replay: a
				// mid-stream failure must replay an already-
				// extracted call via appendAssistantMessage.
				tcs = append(tcs, streamToolCall{
					Index: idx,
					idB:   []byte(c.ID),
					typB:  []byte("function"),
					nameB: []byte(c.Name),
				})
				tcs[len(tcs)-1].appendArgs([]byte(c.Arguments))
				tcIndex.observe(idx, len(tcs)-1)
			}
			if !bytes.Equal(cleaned, payload) {
				raw = rewriteSSEEventData(raw, cleaned)
				finalPayload, spanStart, spanEnd, spanAt, spanLead, spanStop, spanOK = sseFraming(raw)
				if spanOK && !bytes.Equal(raw[spanStart:spanEnd], finalPayload) {
					spanOK = false
				}
			}
		}
		// One fused span walk per event (round 31): scanEventFold reads
		// the payload once and derives BOTH its fold facts and the needle
		// verdict (error/usage/tool_calls/tokens key presence) the gates
		// below consume -- the separate scanKeyNeedles quote walk over
		// the same bytes is gone on every event the fold accepts. The
		// fold runs here, before the scrub and the error gate, but
		// commits nothing: pending/accumulator commits stay in the
		// released branches below (reusing this walk), so an event the
		// error gate rejects or the scrub rewrites never commits from
		// the stale read. A shape the fold declines (non-object payload,
		// [DONE], escaped keys, malformed JSON) and every rewrite of raw
		// fall back to scanKeyNeedles over the (rewritten) span, exactly
		// as before. The fold's needle facts are conservative admissions
		// in the needle's own semantics -- each consumer re-checks
		// structurally -- so a superset verdict changes no behavior.
		foldPayload := false
		if spanOK {
			evFold.reset()
			foldPayload = scanEventFold(raw[spanStart:spanEnd], evFold, reasoning != nil, !toolCalls)
		}
		var hasErrNeedle, hasUsageNeedle, hasToolCallsNeedle, hasTokens bool
		if foldPayload {
			hasErrNeedle, hasUsageNeedle, hasToolCallsNeedle, hasTokens = evFold.needleError, evFold.needleUsage, evFold.needleToolCalls, evFold.needleTokens
		} else if spanOK {
			hasErrNeedle, hasUsageNeedle, hasToolCallsNeedle, hasTokens, _ = scanKeyNeedlesWant(raw[spanStart:spanEnd], false)
		} else {
			hasErrNeedle, hasUsageNeedle, hasToolCallsNeedle, hasTokens, _ = scanKeyNeedlesWant(raw, false)
		}
		// Leaked Hermes-style tool markup in the content field is garbage
		// to the client and never executes: drop it, and re-emit the call.
		// It runs for every upstream model, not only the patched ones, but
		// only while tool-call handling is enabled: with the feature off
		// the client's stream is forwarded untouched. The needle verdict
		// gates it (a content/reasoning key present, or a fragment held
		// from an earlier chunk); the scrubber's own '<' sweep is the
		// second gate inside.
		if toolCalls {
			if payload := finalPayload; len(payload) > 0 && (hasTokens || markupState.holdsFragment()) {
				if cleaned, calls := scrubMarkupChunk(markupState, payload); len(calls) > 0 || !bytes.Equal(cleaned, payload) {
					for _, c := range calls {
						ensurePending()
						idx := takePendingToolCallIndex(pendingToolCalls)
						ptc := pendingTCNew()
						ptc.idB = append(ptc.idB, c.ID...)
						ptc.nameB = append(ptc.nameB, c.Name...)
						ptc.argsB = append(ptc.argsB, c.Arguments...)
						ptc.argsReceived = true
						ptc.complete = true
						pendingToolCalls[idx] = ptc
						tcs = append(tcs, streamToolCall{Index: idx, idB: []byte(c.ID), typB: []byte("function"), nameB: []byte(c.Name)})
						tcs[len(tcs)-1].appendArgs([]byte(c.Arguments))
						tcIndex.observe(idx, len(tcs)-1)
					}
					raw = rewriteSSEEventData(raw, cleaned)
					finalPayload, spanStart, spanEnd, spanAt, spanLead, spanStop, spanOK = sseFraming(raw)
					if spanOK && !bytes.Equal(raw[spanStart:spanEnd], finalPayload) {
						spanOK = false
					}
					// The scrub changed the payload: the early fold read
					// the pre-scrub bytes, so re-run it over the rewritten
					// span -- the released branches commit this read, and
					// its needle facts are what the gates below consume.
					// One extra walk, only on events the scrub actually
					// changed.
					foldPayload = false
					if spanOK {
						evFold.reset()
						foldPayload = scanEventFold(raw[spanStart:spanEnd], evFold, reasoning != nil, !toolCalls)
					}
					if foldPayload {
						hasErrNeedle, hasUsageNeedle, hasToolCallsNeedle, hasTokens = evFold.needleError, evFold.needleUsage, evFold.needleToolCalls, evFold.needleTokens
					} else if spanOK {
						hasErrNeedle, hasUsageNeedle, hasToolCallsNeedle, hasTokens, _ = scanKeyNeedlesWant(raw[spanStart:spanEnd], false)
					} else {
						hasErrNeedle, hasUsageNeedle, hasToolCallsNeedle, hasTokens, _ = scanKeyNeedlesWant(raw, false)
					}
				}
			}
		}
		// The needle scan only proves a token KEY is present, not that it
		// carries a model token: one role-only preamble arrives as
		// "content":"". That chatty-but-empty traffic is exactly the stall
		// the watchdog exists to catch, so the cheap hit is confirmed against
		// the actual delta before it resets the window.
		// Round 62: on a folded event the walk already proved whether a
		// delta carried non-empty output, so the five-scan byte oracle is
		// only paid on declined folds (unframed/malformed payloads).
		carriesOutput := foldPayload && (evFold.outputNonEmpty || evFold.reasoningNonEmpty || evFold.outerTokens)
		if markUpstreamActivity != nil && (hasTokens || hasToolCallsNeedle) &&
			(carriesOutput || (!foldPayload && sseEventCarriesModelOutputPayload(finalPayload))) {
			// The upstream is producing output, so the model is working even
			// though this event may be buffered (a pre-release reasoning
			// block) or suppressed (a tool-call delta held until complete).
			// The watchdog exists to catch a stalled upstream, not to cap
			// how long a tool call may take to stream.
			markUpstreamActivity()
		}
		if err := extractSSEError(raw, hasErrNeedle); err != nil {
			// Early upstream error: discard buffered output so far and signal the
			// caller to fall back.
			return err
		}
		// The [DONE] sentinel is intercepted here and NEVER forwarded. The
		// post-loop code emits the single sentinel that terminates the client
		// stream, so any sentinel that reached the write path would be a
		// duplicate — and a client stops parsing at the FIRST [DONE], so a
		// duplicate (or an early one) truncates the response.
		//
		// Two distinct bugs came from forwarding it, both observed live
		// 2026-09-29 and both fixed here:
		//
		//  1. Early, when the stream had not yet been released. A provider
		//     whose deltas carry nothing the client counts as content
		//     (kilocode/dots-studio: role-only deltas, `content:""`, plus a
		//     `reasoning` field) never satisfies sseEventIsRelease, so [DONE]
		//     was the event that first set released=true. It then got buffered
		//     and the post-loop flush emitted that buffer ahead of its own
		//     [DONE] — a stream STARTING with [DONE], with every real chunk
		//     after it, silently dropped by the client.
		//
		//  2. Duplicated, when the stream was already released. With
		//     toolCalls disabled (the daemon's shipped default) the write
		//     path forwards every event verbatim, so upstream's [DONE] went
		//     out AND the post-loop one followed: two sentinels.
		//
		// Flush the pending buffer first so ordering is preserved, then stop.
		if bytes.Equal(finalPayload, []byte("[DONE]")) {
			return flushBuffered()
		}
		// An event that satisfies sseEventIsRelease ends the hold-and-discard
		// window: everything after it is real output. Flush what we held
		// BEFORE forwarding this event.
		//
		// Without this ordering the releasing event itself jumped ahead of the
		// buffered prefix. sseEventIsRelease only becomes true for an event
		// carrying content or a tool call, so the pre-release prefix is exactly
		// the role-only / reasoning-only opener — and the client received its
		// `role: "assistant"` delta *after* the first content token. That
		// inverts SSE delta ordering and breaks clients that treat a late role
		// marker as the start of a new message, so the output looked like two
		// responses.
		// Round 62: a folded event's release verdict comes from the walk
		// itself -- a non-empty delta content/tool_calls (or an
		// outerTokens shape the oracle would also see) releases; anything
		// else holds. Declined folds pay the byte oracle as before.
		releaseEvent := false
		if foldPayload {
			releaseEvent = evFold.outputNonEmpty || evFold.outerTokens
		} else {
			releaseEvent = sseEventIsReleasePayload(finalPayload)
		}
		if !released && releaseEvent {
			released = true
			// The first token of this attempt is on its way to the client.
			markFirstOutput()
			if err := flushBuffered(); err != nil {
				return err
			}
		}
		// Capture completion token usage from SSE usage events emitted before
		// [DONE] so we can report TPS for streaming requests.
		if ct := extractStreamUsage(finalPayload, hasUsageNeedle); ct > 0 {
			completionTokens = ct
		}
		// Capture the model name from the first chunk that carries it, so
		// synthesized tool call events can mirror it back to the client.
		// Gated on the flag (Round 61): OFF never synthesizes, and the
		// scrubber tail that also reads it is always empty OFF.
		if toolCalls && streamModel == "" {
			// Span read first: the top-level "model" member as a plain JSON
			// string. Any shape the span walk declines (escaped key,
			// duplicate member, non-string value, malformed payload) runs
			// the decode below with its original semantics; a proven-equal
			// string value answers identically (decoder resolves
			// duplicates last-wins, the walk walks to the end too).
			if span, _, found, sok := scanTopLevelMember(finalPayload, "model"); sok && found {
				if s, uok := jsonStringValue(finalPayload, span, true); uok && s != "" {
					streamModel = s
				}
			}
			if streamModel == "" {
				var mv struct {
					Model string `json:"model"`
				}
				if err := json.Unmarshal(finalPayload, &mv); err == nil && mv.Model != "" {
					streamModel = mv.Model
				}
			}
		}
		if released {
			if toolCalls {
				// Fold any tool call deltas from this event into our per-index
				// accumulators. Tool-only delta events are suppressed from the
				// client; any event that also carries content (or usage) is
				// forwarded verbatim. We emit synthesized complete tool call
				// events only at [DONE] time, when the final accumulated
				// arguments are known. This guarantees the client only ever
				// receives complete, well-formed tool call events (no partial
				// deltas, no duplicates).
				//
				// [DONE] never reaches here: processEvent returns early for it
				// so the post-loop code can emit synthesized tool calls first
				// and then the single terminating sentinel. Clients finalize
				// parsing at [DONE], so a tool call after it would be dropped.
				//
				// One fused span walk reads the event for all three jobs --
				// pending fold, replay fold, strip spans -- where three
				// walks used to read it. The needle scan above still gates
				// the legacy fallback below; the fused walk needs no gate
				// because the replay fold already walked every released
				// event. A shape the fused walk declines runs the legacy
				// sequence verbatim.
				//
				// R85: commitAccumulate runs FIRST (the replay accumulator
				// is the single definition, seeded straight from the
				// fold), then pending shells alias the tcs slots via
				// seedPendingFromStreamTC. The legacy pending fold
				// (commitPending) is skipped on fused events; the shells
				// exist only so a later decline can fold into them
				// identically without re-deriving state. Shell bytes are
				// identical to the slots' (same growSet/appendArgs
				// sequence) and complete latches exactly as
				// commitPending did.
				toolDeltaOnly := false
				fused := foldPayload
				if fused {
					if tcIndex == nil && (len(tcs) >= 4 || len(evFold.tools) > 4) {
						tcIndex = streamTCIndexGet()
						for i := range tcs {
							tcIndex[tcs[i].Index] = i
						}
						// R89: pre-size the slot array alongside its
						// index. Once the map exists the stream is
						// tool-heavy, and slotFor otherwise re-doubles
						// the 104B structs from empty: on the 50-index
						// fixture that ladder was 23% of alloc bytes
						// (11.5MB of 49MB sampled). 64 slots (~6.6KiB)
						// covers common parallel-call turns in one
						// allocation; longer streams still ladder
						// from there, geometrically.
						if cap(tcs) < 64 {
							grown := make([]streamToolCall, len(tcs), 64)
							copy(grown, tcs)
							tcs = grown
						}
					}
					evFold.commitAccumulate(&acc, &tcs, reasoning, &ss.argsGrow, tcIndex)
					for _, fd := range evFold.tools {
						pos, found := streamTCIndex(tcIndex).lookup(fd.index)
						if !found {
							for i := range tcs {
								if tcs[i].Index == fd.index {
									pos, found = i, true
									break
								}
							}
						}
						if !found {
							continue
						}
						ptc, ok := pendingToolCalls[fd.index]
						if !ok {
							ensurePending()
							ptc = pendingTCNew()
							pendingToolCalls[fd.index] = ptc
						}
						seedPendingFromStreamTC(ptc, &tcs[pos])
						// An empty-but-present arguments member
						// leaves no bytes in the slot; the
						// fold's presence fact is the only
						// record of it (commitPending latches
						// argsReceived on it).
						if fd.argsPresent {
							ptc.argsReceived = true
							if len(ptc.nameB) > 0 {
								ptc.complete = true
							}
						}
					}
					toolDeltaOnly = evFold.toolDeltaOnly()
				}
				if fused {
					if !toolDeltaOnly {
						// Same single write as the legacy branch: the folded
						// tool deltas are stripped by splicing the recorded
						// spans out of the event as it is written -- no
						// second walk, no second copy of the payload.
						out.Reset()
						switch {
						case len(evFold.strip) == 0:
							out.Write(raw)
						default:
							if edits, okEdits := evFold.removalEdits(raw[spanStart:spanEnd]); okEdits {
								spliceStrippedEvent(out, raw, spanAt, spanLead, spanStop, spanStart, spanEnd, edits)
							} else {
								out.Write(stripToolCallDeltas(raw))
							}
						}
						out.WriteByte('\n')
						if _, err := w.Write(out.Bytes()); err != nil {
							return err
						}
						flusher.Flush()
					}
					// toolDeltaOnly events are suppressed; both folds are
					// already committed above.
				} else if hasToolCallsNeedle {
					ensurePending()
					toolDeltaOnly = mergeToolDeltas(finalPayload, pendingToolCalls, scratchTool)
					if !toolDeltaOnly {
						accumulateDeltaPayload(&acc, &tcs, finalPayload, reasoning, scratch, fold, &ss.argsGrow, tcIndex)
						// If this content-bearing event also carries tool call
						// deltas, strip them before forwarding. The client would
						// otherwise see a partial delta (e.g. empty arguments)
						// followed by the synthesized complete event — which
						// produces duplicate/confusing tool call output. The
						// accumulated deltas will be synthesized at [DONE] time.
						forwarded := stripToolCallDeltas(raw)
						// forwarded already ends with '\n' (from eventBuf.WriteByte('\n')),
						// so add just one more '\n' to form the SSE blank-line delimiter.
						// Both go out in ONE write: every write crosses the
						// keepalive mutex, the progress callback and the client's
						// chunked writer, and two writes per event doubled all of it.
						out.Reset()
						out.Write(forwarded)
						out.WriteByte('\n')
						if _, err := w.Write(out.Bytes()); err != nil {
							return err
						}
						flusher.Flush()
					} else {
						accumulateDeltaPayload(&acc, &tcs, finalPayload, reasoning, scratch, fold, &ss.argsGrow, tcIndex)
					}
				} else {
					// No tool_calls needle and no fused walk: nothing to
					// fold on the pending side, but the replay fold still
					// runs, exactly as before.
					accumulateDeltaPayload(&acc, &tcs, finalPayload, reasoning, scratch, fold, &ss.argsGrow, tcIndex)
					out.Reset()
					out.Write(raw)
					out.WriteByte('\n')
					if _, err := w.Write(out.Bytes()); err != nil {
						return err
					}
					flusher.Flush()
				}
			} else {
				// Tool calls disabled: forward all events verbatim to the client.
				// "Verbatim" still normalizes the one field strict clients
				// require and some upstreams omit (tool_calls[].index).
				//
				// One fused span walk reads the event for the replay fold
				// and the index inserts together (Round 24): the normalize
				// walk used to scan the event separately and its span
				// slices dominated the OFF path's allocations. The inserts
				// splice into the event as it is written, exactly as the
				// ON path's strip spans do. A shape the fused walk declines
				// runs the legacy sequence verbatim.
				fused := foldPayload
				if fused {
					if tcIndex == nil && (len(tcs) >= 4 || len(evFold.tools) > 4) {
						tcIndex = streamTCIndexGet()
						for i := range tcs {
							tcIndex[tcs[i].Index] = i
						}
						// R89: pre-size the slot array alongside its
						// index. Once the map exists the stream is
						// tool-heavy, and slotFor otherwise re-doubles
						// the 104B structs from empty: on the 50-index
						// fixture that ladder was 23% of alloc bytes
						// (11.5MB of 49MB sampled). 64 slots (~6.6KiB)
						// covers common parallel-call turns in one
						// allocation; longer streams still ladder
						// from there, geometrically.
						if cap(tcs) < 64 {
							grown := make([]streamToolCall, len(tcs), 64)
							copy(grown, tcs)
							tcs = grown
						}
					}
					evFold.commitAccumulate(&acc, &tcs, reasoning, &ss.argsGrow, tcIndex)
					out.Reset()
					switch {
					case len(evFold.inserts) == 0 && !evFold.declines:
						out.Write(raw)
					case evFold.declines:
						// An escaped key on a tool-call object: the
						// decode sees an index the span walk missed,
						// so forward the decode's result verbatim.
						// The replay fold above already read the
						// original payload identically.
						out.Write(normalizeToolCallIndicesDecode(raw, finalPayload))
					default:
						// fold.inserts was built during the scan (Round 61);
						// splice it directly -- no re-derivation.
						spliceStrippedEvent(out, raw, spanAt, spanLead, spanStop, spanStart, spanEnd, evFold.inserts)
					}
					out.WriteByte('\n')
					if _, err := w.Write(out.Bytes()); err != nil {
						return err
					}
					flusher.Flush()
				}
				if !fused {
					forwarded := raw
					if hasToolCallsNeedle {
						forwarded = normalizeToolCallIndicesPayload(raw, finalPayload)
					}
					if bytes.Equal(forwarded, raw) {
						accumulateDeltaPayload(&acc, &tcs, finalPayload, reasoning, scratch, fold, &ss.argsGrow, tcIndex)
					} else {
						accumulateDelta(&acc, &tcs, forwarded, reasoning, scratch, fold, &ss.argsGrow, tcIndex)
					}
					// One write per event: see the tool-call branch above.
					out.Reset()
					out.Write(forwarded)
					out.WriteByte('\n')
					if _, err := w.Write(out.Bytes()); err != nil {
						return err
					}
					flusher.Flush()
				}
			}
		} else {
			buffered.Write(raw)
			buffered.Write(newlineBytes)
			if heldSince.IsZero() {
				heldSince = time.Now()
			}
			// The pre-release hold exists so an early upstream error can be
			// discarded before the client sees it, but it is time-boxed:
			// a reasoning/role preamble lasting past maxPreReleaseHold is
			// released as-is, so the client sees an update at least once a
			// second. markFirstOutput is NOT fired here: no real content
			// token has reached the client yet.
			if !released && meetHoldDeadline(time.Now(), heldSince, true) {
				released = true
				if err := flushBuffered(); err != nil {
					return err
				}
			}
		}
		return nil
	}

	for scanner.Scan() {
		line := scanner.Bytes()

		// SSE comment lines (":" prefixed) carry no payload — they are keepalives
		// or upstream hints. Per the SSE spec they are ignored entirely.
		//
		// They must not be appended to eventBuf: an event is dispatched on the
		// next blank line, so a buffered ": keepalive" would be dispatched as
		// if it were a complete event. sseEventIsRelease cannot parse it (it is
		// not JSON), so it releases and the accumulated buffer — including any
		// real chunks — gets flushed at a moment dictated by a comment. It also
		// inflates the buffer with bytes the client has no use for. Observed live
		// 2026-09-29: commandcode2 relays emit ": keepalive" between chunks.
		if len(line) > 0 && bytes.HasPrefix(bytes.TrimSpace(line), colonBytes) {
			sseComments++
			continue
		}

		if len(line) == 0 {
			if eventBuf.Len() > 0 {
				raw := eventBuf.Bytes()
				if err := processEvent(raw); err != nil {
					return acc.String(), tcs, completionTokens, err
				}
				eventBuf.Reset()
			}
			continue
		}

		eventBuf.Write(line)
		eventBuf.WriteByte('\n')
	}

	if err := scanner.Err(); err != nil {
		// If we never released, this is an upstream failure before any content
		// reached the client: discard the buffer and fall back.
		return acc.String(), tcs, completionTokens, err
	}

	// Process any remaining event in the buffer. The upstream may close the
	// connection without a trailing blank line, leaving the last SSE event in
	// eventBuf. Without this, the final event (which could be the only content
	// or a usage payload) would be silently dropped.
	if eventBuf.Len() > 0 {
		raw := eventBuf.Bytes()
		if err := processEvent(raw); err != nil {
			return acc.String(), tcs, completionTokens, err
		}
		eventBuf.Reset()
	}

	// Flush any trailing buffered events (content that arrived before the
	// release point and was held back). [DONE] is never in the buffer when
	// toolCalls is enabled because processEvent intercepts it; for non-tool
	// mode it passes through normally.
	if err := flushBuffered(); err != nil {
		return acc.String(), tcs, completionTokens, err
	}

	// Close the model patch's stream: text it still holds back (a `<`
	// that never resolved, or a block whose closer never arrived) is
	// emitted as one final event so no thinking text is lost, and any
	// call completed by the flush is registered like the ones below.
	// patch is nil unless tool-call handling is enabled.
	if patch != nil {
		final, extracted := patch.FlushStream(patchState)
		for _, c := range extracted {
			ensurePending()
			idx := takePendingToolCallIndex(pendingToolCalls)
			ptc := pendingTCNew()
			ptc.idB = append(ptc.idB, c.ID...)
			ptc.nameB = append(ptc.nameB, c.Name...)
			ptc.argsB = append(ptc.argsB, c.Arguments...)
			ptc.argsReceived = true
			ptc.complete = true
			pendingToolCalls[idx] = ptc
			tcs = append(tcs, streamToolCall{
				Index: idx,
				idB:   []byte(c.ID),
				typB:  []byte("function"),
				nameB: []byte(c.Name),
			})
			tcs[len(tcs)-1].appendArgs([]byte(c.Arguments))
			tcIndex.observe(idx, len(tcs)-1)
		}
		if final != nil {
			if _, err := w.Write([]byte("data: " + string(final) + "\n\n")); err != nil {
				return acc.String(), tcs, completionTokens, err
			}
			flusher.Flush()
		}
	}
	// Close the markup scrubber: a held-back tail inside an
	// unterminated block is dropped with the block, and any call it
	// rescued while flushing is synthesized like the patch's. With
	// tool-call handling disabled the scrubber never ran, so this flush
	// has an empty tail and costs nothing.
	tail := markupState.scrubMarkupTail()
	for _, c := range tail.calls {
		ensurePending()
		idx := takePendingToolCallIndex(pendingToolCalls)
		ptc := pendingTCNew()
		ptc.idB = append(ptc.idB, c.ID...)
		ptc.nameB = append(ptc.nameB, c.Name...)
		ptc.argsB = append(ptc.argsB, c.Arguments...)
		ptc.argsReceived = true
		ptc.complete = true
		pendingToolCalls[idx] = ptc
		tcs = append(tcs, streamToolCall{Index: idx, idB: []byte(c.ID), typB: []byte("function"), nameB: []byte(c.Name)})
		tcs[len(tcs)-1].appendArgs([]byte(c.Arguments))
		tcIndex.observe(idx, len(tcs)-1)
	}
	// Text the scrubber held back is text the upstream sent: the client
	// must receive it (and the fallback replay must carry it) or the
	// answer arrives truncated.
	if tail.content != "" {
		acc.WriteString(tail.content)
		if synth := synthesizeTextDelta("content", tail.content, streamModel); synth != nil {
			if _, err := w.Write(synth); err != nil {
				return acc.String(), tcs, completionTokens, err
			}
			flusher.Flush()
		}
	}
	if tail.reasoning != "" {
		if reasoning != nil {
			reasoning.WriteString(tail.reasoning)
		}
		if synth := synthesizeTextDelta("reasoning_content", tail.reasoning, streamModel); synth != nil {
			if _, err := w.Write(synth); err != nil {
				return acc.String(), tcs, completionTokens, err
			}
			flusher.Flush()
		}
	}

	// Emit synthesized tool calls BEFORE [DONE] so the client parser still
	// processes them as part of the stream. Arriving after [DONE] they would
	// be silently dropped. Iterate in deterministic index order so the
	// client receives tool calls in the same order the upstream intended.
	//
	// This runs only with toolCalls enabled: every producer of a
	// pending tool call (upstream deltas, a model patch, the markup
	// scrubber) is itself gated on that flag, so a disabled stream
	// forwards the upstream's own tool-call events verbatim.
	if toolCalls {
		// synthBuf is reused across the finalized calls below: one event is
		// written and flushed before the next is built into it. Round 105:
		// it rides in a pool, so the biggest frame is sized once per process
		// instead of once per attempt.
		synthBufOwn := terminalFrameGet()
		defer terminalFramePut(synthBufOwn)
		synthBuf := (*synthBufOwn)[:0]
		// One right-sized slice: the append ladder from empty re-allocated
		// seven times for a 50-slot turn.
		indices := make([]int, 0, len(pendingToolCalls))
		for idx := range pendingToolCalls {
			indices = append(indices, idx)
		}
		sort.Ints(indices)
		for _, idx := range indices {
			ptc := pendingToolCalls[idx]
			// Skip incomplete tool calls: a name with no arguments (or no name
			// at all) produces an invalid tool call event. If the upstream was
			// simply slow, the next Read would have given us more data; if it
			// genuinely omitted them, emitting empty args would break the
			// client parser.
			if len(ptc.nameB) == 0 || !ptc.complete {
				continue
			}
			synth := synthesizeToolCallEvent(synthBuf, idx, ptc, streamModel)
			synthBuf = synth
			*synthBufOwn = synthBuf
			if synth != nil {
				if _, err := w.Write(synth); err != nil {
					return acc.String(), tcs, completionTokens, err
				}
				flusher.Flush()
			}
		}
	}

	// Emit the [DONE] sentinel exactly once, always last. Clients finalize
	// parsing here, after any synthesized tool calls.
	//
	// This is unconditional (it no longer checks sawDone): [DONE] is no
	// longer forwarded by the streaming path at all, so this is the single
	// point that terminates the response. Emitting it unconditionally also
	// covers an upstream that closed the stream without sending [DONE].
	if _, err := w.Write(sseDoneEvent); err != nil {
		return acc.String(), tcs, completionTokens, err
	}
	flusher.Flush()
	return acc.String(), tcs, completionTokens, nil
}

// synthesizeToolCallEvent builds a single SSE event that represents a complete
// tool call, ready to be flushed to the client. It mirrors the shape of the
// upstream deltas so client-side parsers see the same schema, just with the full
// payload already present. The choice carries finish_reason: "tool_calls" so the
// client parser recognizes this as a terminal tool-call response (without it the
// client keeps waiting for more deltas and eventually drops the stream).
//
// It is package level (Round 105) so the frame it builds can be parity-tested
// against a fresh buffer directly.
func synthesizeToolCallEvent(dst []byte, index int, tc *pendingTC, model string) []byte {
	// Typed encode (appendToolCallEventJSONBytes): the old map marshal
	// allocated three nested maps plus the payload and its string copy per
	// synthesized call -- once per tool call in the turn. Pre-size from the
	// pending byte lengths (no string() copies): literal ~190B + escaped
	// args/name/id/model; 2x headroom for escapes makes growth rare in one
	// pass.
	//
	// dst is the caller's reusable buffer, reset here (Round 105: it rides in
	// terminalFramePool, so a turn's frames share one array). The only write of
	// this event happens and returns before the next one is built, and
	// progressWriter plus the ResponseWriter forward without retaining, so no
	// writer can observe a buffer that is still being appended to.
	buf := dst[:0]
	if need := 256 + 2*(len(tc.argsB)+len(tc.nameB)+len(tc.idB)) + len(model); cap(buf) < need {
		grown := make([]byte, 0, need)
		buf = grown
	}
	buf = append(buf, "data: "...)
	buf = appendToolCallEventJSONBytes(buf, index, tc.idB, tc.nameB, tc.argsB, model, time.Now().Unix())
	buf = append(buf, "\n\n"...)
	return buf
}

// rawReasoningText extracts a reasoning delta that is a JSON string, and
// ignores the object shapes some routers send (they carry no text we can
// replay, and a typed string field would fail the whole event's decode,
// dropping the content and tool calls that share it).
func rawReasoningText(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return ""
	}
	return s
}

// normalizeToolCallIndices makes every tool-call delta carry an explicit
// `index`, which the OpenAI schema requires and strict clients reject without.
//
// Gemini's OpenAI-compatible surface emits a COMPLETE tool call in a single
// chunk with no index, and the gateway forwards chunks verbatim when
// synthesized tool calls are disabled (the daemon default). Measured
// 2026-11-03 in maki's log: "failed to parse SSE chunk: missing field `index`"
// for every Gemini tool call; the client drops the chunk, so the turn ends
// with no tool call and the stream just stops.
//
// The position inside the chunk is the only correlation available when the
// upstream omits the field, and a complete single call (the Gemini shape) is
// index 0. Chunks that already carry an index are returned untouched, so this
// costs one needle check + one Unmarshal only on the offending shape.
func normalizeToolCallIndices(raw []byte) []byte {
	_, _, hasToolCalls, _, _ := scanKeyNeedlesWant(raw, false)
	return normalizeToolCallIndicesNeedle(raw, hasToolCalls)
}

func normalizeToolCallIndicesNeedle(raw []byte, hasToolCalls bool) []byte {
	if !hasToolCalls {
		return raw
	}
	return normalizeToolCallIndicesPayload(raw, sseDataPayload(raw))
}

// normalizeToolCallIndicesPayload is normalizeToolCallIndicesNeedle for a
// caller that already holds the event's payload.
//
// The span path inserts "index":<position> into every tool-call object
// that lacks one, splicing it at the object's opening brace -- one splice
// per event instead of the decode->mutate->remarshal the fallback below
// still pays. Any shape the walker cannot prove (unscannable payload, a
// choice/delta/tool-call that is not an object, an escaped "index" key)
// declines to the decode, whose semantics it preserves byte-for-byte.
func normalizeToolCallIndicesPayload(raw, payload []byte) []byte {
	if edits, ok := indexInsertEdits(payload); ok {
		if len(edits) == 0 {
			return raw
		}
		out := applyJSONEdits(payload, edits)
		if !bytes.Equal(out, payload) {
			return rewriteSSEEventData(raw, out)
		}
		return raw
	}
	return normalizeToolCallIndicesDecode(raw, payload)
}

// indexInsertEdits walks choices[].delta.tool_calls[] structurally and
// returns insert edits for the tool calls without an index member.
func indexInsertEdits(payload []byte) ([]jsonEdit, bool) {
	root, ok := scanJSONObject(payload)
	if !ok {
		return nil, false
	}
	choicesSpan, found := findJSONMember(root, "choices")
	if !found {
		return nil, true
	}
	choices, ok := jsonArrayElements(payload, choicesSpan)
	if !ok {
		return nil, false
	}
	var edits []jsonEdit
	for _, chSpan := range choices {
		choice, ok := scanJSONObjectAt(payload, chSpan.Start, nil)
		if !ok {
			return nil, false
		}
		deltaSpan, found := findJSONMember(choice, "delta")
		if !found {
			continue
		}
		delta, ok := scanJSONObjectAt(payload, deltaSpan.Start, nil)
		if !ok {
			return nil, false
		}
		tcsSpan, found := findJSONMember(delta, "tool_calls")
		if !found {
			continue
		}
		tcs, ok := jsonArrayElements(payload, tcsSpan)
		if !ok {
			return nil, false
		}
		for i, tcSpan := range tcs {
			tc, ok := scanJSONObjectAt(payload, tcSpan.Start, nil)
			if !ok {
				return nil, false
			}
			if _, has := findJSONMember(tc, "index"); has {
				continue
			}
			// Member presence via the raw key understates an escaped
			// "index" key (\u0069ndex): the decode would see one and
			// skip the insert. Decline instead of double-indexing.
			if hasEscapedKey(payload, tc) {
				return nil, false
			}
			at := tcSpan.Start + 1
			member := []byte(`"index":` + strconv.Itoa(i))
			if len(tc.Spans) > 0 {
				// Insert after the opening brace: the first member
				// follows, so the new member needs its trailing comma.
				member = append(member, ',')
			}
			edits = append(edits, jsonEdit{Start: at, End: at, Replacement: member})
		}
	}
	return edits, true
}

func hasEscapedKey(payload []byte, obj jsonObject) bool {
	for _, sp := range obj.Spans {
		if bytes.IndexByte(sp.Key, '\\') >= 0 {
			return true
		}
	}
	return false
}

// normalizeToolCallIndicesDecode is the decode this replaced, kept for
// every shape the span walker declines.
func normalizeToolCallIndicesDecode(raw, payload []byte) []byte {
	var obj map[string]any
	if err := json.Unmarshal(payload, &obj); err != nil {
		return raw
	}
	choices, ok := obj["choices"].([]any)
	if !ok {
		return raw
	}
	changed := false
	for _, c := range choices {
		ch, ok := c.(map[string]any)
		if !ok {
			continue
		}
		delta, ok := ch["delta"].(map[string]any)
		if !ok {
			continue
		}
		tcs, ok := delta["tool_calls"].([]any)
		if !ok {
			continue
		}
		for i, tc := range tcs {
			m, ok := tc.(map[string]any)
			if !ok {
				continue
			}
			if _, has := m["index"]; !has {
				m["index"] = i
				changed = true
			}
		}
	}
	if !changed {
		return raw
	}
	out, err := json.Marshal(obj)
	if err != nil {
		return raw
	}
	return rewriteSSEEventData(raw, out)
}

// sseValueNonEmptyForKey reports whether the quoted key in payload maps to a
// non-empty value (a string longer than "" or an array with an element). It
// avoids the json.Unmarshal the per-event gates used to pay; the keys are
// given in their quoted form (e.g. `"content"`) and every occurrence is
// checked, so a key repeated across choices is not missed.
func sseValueNonEmptyForKey(payload []byte, key string) bool {
	// The keys are package constants ("content", "tool_calls", ...). Passing
	// them as []byte avoids one []byte(key) allocation per call, which runs
	// several times per streamed event.
	return sseValueNonEmptyForKeyBytes(payload, []byte(key))
}

func sseValueNonEmptyForKeyBytes(payload, keyB []byte) bool {
	i := 0
	for {
		idx := bytes.Index(payload[i:], keyB)
		if idx < 0 {
			return false
		}
		q := i + idx
		after := q + len(keyB)
		for after < len(payload) && (payload[after] == ' ' || payload[after] == '\t' || payload[after] == '\n' || payload[after] == '\r') {
			after++
		}
		if after < len(payload) && payload[after] == ':' {
			val := after + 1
			for val < len(payload) && (payload[val] == ' ' || payload[val] == '\t' || payload[val] == '\n' || payload[val] == '\r') {
				val++
			}
			if val < len(payload) {
				switch payload[val] {
				case '"':
					// Non-empty string: the byte after the opening quote is
					// not the closing quote.
					if val+1 < len(payload) && payload[val+1] != '"' {
						return true
					}
				case '[':
					a := val + 1
					for a < len(payload) && (payload[a] == ' ' || payload[a] == '\t' || payload[a] == '\n' || payload[a] == '\r') {
						a++
					}
					if a < len(payload) && payload[a] != ']' {
						return true
					}
				default:
					if payload[val] != 'n' { // not null
						return true
					}
				}
			}
			i = val
		} else {
			i = q + 1
		}
	}
}

// sseEventIsRelease reports whether an SSE event is safe to flush to the
// client: either it is the [DONE] sentinel or it carries the first non-empty
// content delta. Before this point we keep events buffered so an error can be
// swallowed without the client noticing.
func sseEventIsRelease(raw []byte) bool {
	return sseEventIsReleasePayload(sseDataPayload(raw))
}

func sseEventIsReleasePayload(payload []byte) bool {
	if bytes.Equal(payload, []byte("[DONE]")) {
		return true
	}
	// Byte-level instead of a json.Unmarshal of every event: the release gate
	// runs on each pre-release event of every stream (a long role/reasoning
	// preamble pays it per event), and it was ~4% of a request's CPU.
	//
	// A payload that is not a balanced JSON object is unparseable (truncated,
	// or a plain-text body): the decoder failed open on it -- release rather
	// than stall -- and the byte check does the same. A balanced object that
	// simply carries no content and no tool call is an empty event, so it is
	// held: exactly what the decoder answered.
	t := bytes.TrimSpace(payload)
	if len(t) < 2 || t[0] != '{' || t[len(t)-1] != '}' {
		return true
	}
	return sseValueNonEmptyForKeyBytes(t, needleContent) ||
		sseValueNonEmptyForKeyBytes(t, needleToolCalls)
}

// sseEventCarriesModelOutput reports whether a Chat Completions SSE event
// carries an actual model token (content, reasoning, or a tool call), as
// opposed to a chatty but empty preamble. The needle scan only proves a key is
// present; `"content":""` is not output.
//
// This used to json.Unmarshal the whole event on every call (15% of the
// streaming CPU and ~27MB of allocations per benchmark run). The needle scan
// in the caller has already proved the relevant key is present, so only the
// value's emptiness needs checking: a byte-level walk avoids the decode and
// its allocations entirely.
func sseEventCarriesModelOutput(raw []byte) bool {
	return sseEventCarriesModelOutputPayload(sseDataPayload(raw))
}

// sseValueSpanNonEmpty reports whether a validated JSON value span is
// non-empty in sseValueNonEmptyForKeyBytes' semantics: a string with at
// least one interior byte, an array with a non-space interior, or any
// other non-null literal.
func sseValueSpanNonEmpty(v []byte) bool {
	for len(v) > 0 && (v[0] == ' ' || v[0] == '\t' || v[0] == '\n' || v[0] == '\r') {
		v = v[1:]
	}
	if len(v) == 0 {
		return false
	}
	switch v[0] {
	case '"':
		return len(v) > 2
	case '[':
		for _, c := range v[1:] {
			if c == ' ' || c == '\t' || c == '\n' || c == '\r' {
				continue
			}
			return c != ']'
		}
		return false
	default:
		return !(len(v) == 4 && string(v) == "null")
	}
}

// reasoningValueNonEmpty reports whether a reasoning member's raw value
// span carries model output, in sseValueNonEmptyForKeyBytes' semantics: a
// non-empty string, or any non-null non-string. The span was already
// validated by scanJSONValue, so no whitespace handling beyond the value's
// own first byte is needed.
func reasoningValueNonEmpty(v []byte) bool {
	if len(v) == 0 {
		return false
	}
	switch v[0] {
	case '"':
		return len(v) > 2
	default:
		return !(len(v) == 4 && string(v) == "null")
	}
}

func sseEventCarriesModelOutputPayload(payload []byte) bool {
	// Longest first so "reasoning" does not shadow
	// "reasoning_content"/"reasoning_text".
	return sseValueNonEmptyForKeyBytes(payload, needleContent) ||
		sseValueNonEmptyForKeyBytes(payload, needleReasoningContent) ||
		sseValueNonEmptyForKeyBytes(payload, needleReasoningText) ||
		sseValueNonEmptyForKeyBytes(payload, needleReasoning) ||
		sseValueNonEmptyForKeyBytes(payload, needleToolCalls)
}

// sseDataPayload extracts the JSON payload from the first "data:" line of an
// SSE event buffer.
func sseDataPayload(raw []byte) []byte {
	// Allocation-free line walk: bytes.Split made a slice per event and this
	// runs several times per event on the streaming hot path.
	for rest := raw; ; {
		var line []byte
		if i := bytes.IndexByte(rest, '\n'); i >= 0 {
			line, rest = rest[:i], rest[i+1:]
		} else {
			line, rest = rest, nil
		}
		line = bytes.TrimSpace(line)
		if bytes.HasPrefix(line, []byte("data:")) {
			return bytes.TrimSpace(line[len("data:"):])
		}
		if rest == nil {
			break
		}
	}
	return bytes.TrimSpace(raw)
}

// extractStreamUsage returns the completion token count from an SSE event that
// carries an OpenAI-style usage payload. Some providers emit this after [DONE]
// so we can measure TPS for streaming requests. The needle presence must be
// precomputed by the caller (scanKeyNeedles), which is what keeps the per-event
// path memchr-cheap.
//
// The span path reads the usage object structurally and declines every
// shape it cannot prove (non-object usage, a non-integer count, a span
// failure), falling back to the decode that answered before. The one
// decline that does NOT fall back: the span walk proves there is no
// top-level "usage" member at all (found=false with ok=true), in which
// case the decode can only answer 0 too -- a nested or in-string "usage"
// is exactly what the needle over-reports. Without the fast-out, a
// content event whose text merely contains the word "usage" paid a full
// json.Unmarshal per event (the 2026-12-12 ON profile: Unmarshal was
// ~1.3 allocs/op on a stream with exactly one usage event).
func extractStreamUsage(payload []byte, hasUsageNeedle bool) int {
	if !hasUsageNeedle {
		return 0
	}
	if bytes.Equal(payload, []byte("[DONE]")) {
		return 0
	}
	if span, _, found, ok := scanTopLevelMember(payload, "usage"); ok {
		if !found {
			// Proven absent at the top level: the decode below can
			// only answer 0, and a nested/in-string needle hit is
			// not a usage payload.
			return 0
		}
		if ct, cok := completionTokensSpan(payload, span); cok {
			return ct
		}
	}
	var out struct {
		Usage *struct {
			CompletionTokens int `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(payload, &out); err != nil {
		return 0
	}
	if out.Usage != nil {
		return out.Usage.CompletionTokens
	}
	return 0
}

// completionTokensSpan reads completion_tokens from the usage object at
// payload[span.Start:span.End]. Returns ok=false for any shape the decoder
// judges differently (non-object, missing member, non-integer or negative
// count, duplicate resolved differently), so the caller falls back.
func completionTokensSpan(payload []byte, span jsonSpan) (int, bool) {
	i := skipJSONSpace(payload, span.Start)
	if i >= span.End || payload[i] != '{' {
		return 0, false
	}
	i++
	ct := 0
	found := false
	for {
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false
		}
		if payload[i] == '}' {
			return ct, found
		}
		if payload[i] != '"' {
			return 0, false
		}
		keyStart := i
		keyEnd, kok := scanJSONString(payload, i)
		if !kok {
			return 0, false
		}
		key := payload[keyStart+1 : keyEnd-1]
		i = skipJSONSpace(payload, keyEnd)
		if i >= len(payload) || payload[i] != ':' {
			return 0, false
		}
		i = skipJSONSpace(payload, i+1)
		if len(key) == len(needleCTKey) && bytes.Equal(key, needleCTKey) {
			end := i
			for end < len(payload) && payload[end] >= '0' && payload[end] <= '9' {
				end++
			}
			if end == i {
				return 0, false
			}
			nv, nok := parseSmallInt(payload[i:end])
			if !nok {
				return 0, false
			}
			ct = nv
			found = true
			i = end
		} else {
			end, vok := scanJSONValue(payload, i)
			if !vok {
				return 0, false
			}
			i = end
		}
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false
		}
		switch payload[i] {
		case ',':
			i++
		case '}':
			return ct, found
		default:
			return 0, false
		}
	}
}

var needleCTKey = []byte("completion_tokens")

// streamToolCall accumulates a streamed tool_call across multiple SSE deltas so
// it can be replayed as part of an assistant message when resuming after a
// mid-stream failure. Arguments are concatenated across deltas for the same
// index (matching how providers stream them). All values accumulate as
// bytes (copies owned by the call); the string accessors materialize once
// for the consumers that need them.
type streamToolCall struct {
	Index int
	idB   []byte
	typB  []byte
	nameB []byte
	argsB []byte
}

func (t *streamToolCall) ID() string        { return string(t.idB) }
func (t *streamToolCall) Type() string      { return string(t.typB) }
func (t *streamToolCall) Name() string      { return string(t.nameB) }
func (t *streamToolCall) Arguments() string { return string(t.argsB) }

// growAppend appends b to dst, growing at 2x when the append does not fit.
// Kept for the decode-fallback folds; on the span hot paths plain append
// measured faster (the larger average copies outweighed the saved
// reallocations in three interleaved A/B runs, 2026-12-12).
func growAppend(dst, b []byte) []byte {
	if cap(dst)-len(dst) < len(b) {
		want := len(dst) + len(b)
		ncap := 2 * cap(dst)
		if ncap < want {
			ncap = want
		}
		if ncap < 64 {
			ncap = 64
		}
		grown := make([]byte, len(dst), ncap)
		copy(grown, dst)
		dst = grown
	}
	return append(dst, b...)
}

// growSet replaces dst's contents with b, keeping dst's capacity: the
// per-delta id/name sets below re-append the same short values every event.
// An equal-bytes repeat (the common delta shape: id/type/name restated
// verbatim on every chunk) is a no-op -- no copy, no reallocation.
func growSet(dst, b []byte) []byte {
	if bytes.Equal(dst, b) {
		return dst
	}
	if cap(dst) < len(b) {
		grown := make([]byte, len(b))
		copy(grown, b)
		return grown
	}
	return append(dst[:0], b...)
}

// argsGrowThreshold is the accumulator capacity at which appendArgs stops
// growing at append's 2x and starts pre-growing at 4x. Below it the ladder is
// left alone on purpose: a call whose arguments land in 256..1024 bytes
// overflows exactly once, and 4x would hand it 1024 where 2x hands it 512
// (R108 measured +34% bytes on that shape). At and above it the call has
// already proven it is a large one, and the drip case -- many small deltas
// into ONE call -- stops walking 256->512->1024->2048->4096 for a ~2.6KB
// result.
const argsGrowThreshold = 1024

func (t *streamToolCall) appendArgs(b []byte) {
	if need := len(t.argsB) + len(b); need > cap(t.argsB) {
		ncap := 2 * cap(t.argsB)
		if cap(t.argsB) >= argsGrowThreshold {
			ncap = 4 * cap(t.argsB)
		}
		if ncap < need {
			ncap = need
		}
		grown := make([]byte, len(t.argsB), ncap)
		copy(grown, t.argsB)
		t.argsB = append(grown, b...)
		return
	}
	t.argsB = append(t.argsB, b...)
}

// minArgsInitCap is the floor for a fresh tool-call accumulator's first
// allocation (Round 59): the stream-peak pre-grow sizes later slots, but
// the FIRST slot on a stream starts at peak 0 and paid the full append
// ladder (64B floor doubling: ~6 reallocations and prefix copies for a
// typical 200B-2KB arguments string). 256B covers the common small-call
// arguments in one allocation; larger calls still ladder from there, and
// a stream spending 256B of capacity on a call that turns out empty
// pays one small, short-lived buffer.
const minArgsInitCap = 256

// minArgsObservedFloor is the floor once the stream has observed a
// non-empty arguments peak: a 16-byte call does not justify a 256-byte
// buffer for every later call, while 64B still absorbs the common next
// delta without an immediate ladder (Round 101).
const minArgsObservedFloor = 64

// argsInitCap sizes a fresh accumulator: the stream peak when known,
// never below minArgsInitCap for a first call, floored by
// minArgsObservedFloor once a smaller peak has been observed. peak is
// nil on paths without a tracker.
func argsInitCap(peak *int) int {
	if peak != nil && *peak > 0 {
		if *peak < minArgsObservedFloor {
			return minArgsObservedFloor
		}
		return *peak
	}
	return minArgsInitCap
}

// argsAppendInit sizes a fresh accumulator that is about to receive
// current bytes: the observed/floor capacity, or the incoming chunk
// itself when it is larger, so a large first delta does not pay an
// immediate append-ladder copy.
func argsAppendInit(peak *int, current int) int {
	want := argsInitCap(peak)
	if current > want {
		return current
	}
	return want
}

// functionTypeBytes is the only type an upstream tool-call delta carries in
// practice. setType shares this read-only slot instead of allocating the same
// eight bytes on every fresh call; no caller mutates typB in place.
var functionTypeBytes = []byte("function")

func (t *streamToolCall) setID(b []byte) { t.idB = growSet(t.idB, b) }
func (t *streamToolCall) setType(b []byte) {
	if len(b) == len(functionTypeBytes) && bytes.Equal(b, functionTypeBytes) {
		t.typB = functionTypeBytes
		return
	}
	t.typB = growSet(t.typB, b)
}
func (t *streamToolCall) setName(b []byte) { t.nameB = growSet(t.nameB, b) }

// appendToolCallEventJSON encodes the synthesized complete-tool-call
// chunk streamSSE emits at [DONE] time: exactly the bytes the old
// map marshal produced (sorted keys), minus HTML escaping ('<' in
// arguments travels raw, as it does on every span-spliced field).
func appendToolCallEventJSON(dst []byte, index int, id, name, args, model string, created int64) []byte {
	dst = append(dst, `{"choices":[{"delta":{"content":null,"role":"assistant","tool_calls":[{"function":{"arguments":`...)
	dst = appendJSONString(dst, args)
	dst = append(dst, `,"name":`...)
	dst = appendJSONString(dst, name)
	dst = append(dst, `},"id":`...)
	dst = appendJSONString(dst, id)
	dst = append(dst, `,"index":`...)
	dst = strconv.AppendInt(dst, int64(index), 10)
	dst = append(dst, `,"type":"function"}]},"finish_reason":"tool_calls","index":0}],"created":`...)
	dst = strconv.AppendInt(dst, created, 10)
	dst = append(dst, `,"id":`...)
	dst = append(dst, `"airouter-tc-`...)
	dst = strconv.AppendInt(dst, int64(index), 10)
	dst = append(dst, `","model":`...)
	dst = appendJSONString(dst, model)
	dst = append(dst, `,"object":"chat.completion.chunk"}`...)
	return dst
}

// appendToolCallEventJSONBytes is appendToolCallEventJSON over the pending
// accumulator's byte fields: the string form copied id/name/args once each
// per synthesized call just to re-encode them. Model stays a string.
func appendToolCallEventJSONBytes(dst []byte, index int, idB, nameB, argsB []byte, model string, created int64) []byte {
	dst = append(dst, `{"choices":[{"delta":{"content":null,"role":"assistant","tool_calls":[{"function":{"arguments":`...)
	dst = appendJSONBytes(dst, argsB)
	dst = append(dst, `,"name":`...)
	dst = appendJSONBytes(dst, nameB)
	dst = append(dst, `},"id":`...)
	dst = appendJSONBytes(dst, idB)
	dst = append(dst, `,"index":`...)
	dst = strconv.AppendInt(dst, int64(index), 10)
	dst = append(dst, `,"type":"function"}]},"finish_reason":"tool_calls","index":0}],"created":`...)
	dst = strconv.AppendInt(dst, created, 10)
	dst = append(dst, `,"id":`...)
	dst = append(dst, `"airouter-tc-`...)
	dst = strconv.AppendInt(dst, int64(index), 10)
	dst = append(dst, `","model":`...)
	dst = appendJSONString(dst, model)
	dst = append(dst, `,"object":"chat.completion.chunk"}`...)
	return dst
}

// appendJSONBytes appends s as a JSON string (HTML escaping off, the emit
// path's wire form). Same rules as appendJSONString, over bytes.
func appendJSONBytes(dst, s []byte) []byte {
	return appendJSONEncoded(dst, s)
}

// pendingTC is the in-flight accumulator used by streamSSE to coalesce tool
// call deltas before forwarding them to the client. A pending tool call is
// only emitted to the client once complete=true, which means we have the
// name and have received at least one arguments chunk (even if it's empty
// string — some functions legitimately take no arguments).
// argsB accumulates the arguments as bytes: a streamed call's arguments
// arrive in many deltas, and string += reallocates the whole prefix each
// time, while a byte slice appends amortized. args() materializes the
// string once, at synthesis time.
type pendingTC struct {
	idB, nameB   []byte
	argsB        []byte
	argsReceived bool
	complete     bool
}

// pendingTCPool recycles pendingTC shells across streams (R85): a fresh
// &pendingTC{} per index per stream was a top allocator on the multi-index
// tool-calls bench. The reset keeps capacities, so a recycled shell's
// growSet/growAppend appends land in buffers already sized for the shape.
// Factories (patch/scrub tails, legacy folds) must construct through
// pendingTCNew and the streamSSE map must return its shells via
// pendingTCReleaseAll before the map dies; the Responses translator owns
// its entries for its whole run and never releases.
var pendingTCPool = sync.Pool{New: func() any { return new(pendingTC) }}

func pendingTCNew() *pendingTC {
	p := pendingTCPool.Get().(*pendingTC)
	p.idB, p.nameB, p.argsB = p.idB[:0], p.nameB[:0], p.argsB[:0]
	p.argsReceived, p.complete = false, false
	return p
}

func pendingTCReleaseAll(m map[int]*pendingTC) {
	for _, p := range m {
		pendingTCPool.Put(p)
	}
}

// seedPendingFromStreamTC mirrors a tcs slot into a pending shell (R85).
// streamSSE's fused branch folds pending through the legacy walkers;
// those walkers only ever READ idB/nameB/argsB/argsReceived/complete, so
// zero-copy aliasing of the slot's buffers is safe within the event.
// argsReceived mirrors commitPending's latch: a name or any arguments
// delta seen. argsPresent carries the empty-but-present arguments
// member the slot's bytes cannot show (a no-arg call's only delta):
// commitPending latches argsReceived on it, and the seeded shell must
// too, or the synthesized event would be dropped. The shell's
// predecessor state is preserved: a later event's fold ORs its own
// presence fact in before re-seeding.
func seedPendingFromStreamTC(p *pendingTC, t *streamToolCall) {
	argsSeen := p.argsReceived || len(t.nameB) > 0 || len(t.argsB) > 0
	p.idB, p.nameB, p.argsB = t.idB, t.nameB, t.argsB
	p.argsReceived = argsSeen
	p.complete = len(p.nameB) > 0 && p.argsReceived
}

func (p *pendingTC) id() string   { return string(p.idB) }
func (p *pendingTC) name() string { return string(p.nameB) }

func (p *pendingTC) args() string { return string(p.argsB) }

// chunkDecode is the part of one chat.completion.chunk the replay accumulator
// reads. It is named (and reused per stream) because a fresh anonymous value
// was allocated and reflection-walked for every streamed event: reusing the
// same decode target cut the accumulator's cost by about a third.
type chunkDecode struct {
	Choices []chunkChoice `json:"choices"`
}

type chunkChoice struct {
	Delta chunkDelta `json:"delta"`
}

type chunkDelta struct {
	Content          string          `json:"content"`
	ReasoningContent json.RawMessage `json:"reasoning_content"`
	Reasoning        json.RawMessage `json:"reasoning"`
	ReasoningText    json.RawMessage `json:"reasoning_text"`
	ToolCalls        []chunkToolCall `json:"tool_calls"`
}

type chunkToolCall struct {
	Index    int    `json:"index"`
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

// reset zeroes the previous event's values but keeps the slice capacity the
// decoder reuses. The decoder does not clear fields a later event omits, so
// without this a chunk that carries no content would replay the previous one.
func (c *chunkDecode) reset() {
	elems := c.Choices[:cap(c.Choices)]
	for i := range elems {
		elems[i] = chunkChoice{}
	}
	c.Choices = c.Choices[:0]
}

// accumulateDeltaPayload folds one already-framed event's payload into the
// replay accumulator without re-walking the event framing. streamSSE knows
// the payload of the event it is holding, so the accumulator does not walk
// the bytes a second time to find it.
func accumulateDeltaPayload(acc *strings.Builder, tcs *[]streamToolCall, payload []byte, reasoning *strings.Builder, obj *chunkDecode, fold *fastChunkFold, argsGrow *int, index streamTCIndex) {
	if bytes.Equal(payload, []byte("[DONE]")) {
		return
	}
	accumulateChunkPayloadIdx(acc, tcs, payload, reasoning, obj, fold, argsGrow, index)
}

// accumulateChunkPayload folds one event's payload into acc/tcs with no
// slot map (the linear scan stays authoritative; used by tests).
func accumulateChunkPayload(acc *strings.Builder, tcs *[]streamToolCall, payload []byte, reasoning *strings.Builder, obj *chunkDecode, fold *fastChunkFold, argsGrow *int) {
	accumulateChunkPayloadIdx(acc, tcs, payload, reasoning, obj, fold, argsGrow, nil)
}

// accumulateChunkPayloadIdx is the per-event body of accumulateDelta.
// It folds one event into acc/tcs/reasoning. The
// span walk (fastChunk*) handles every standard chunk shape --
// including tool-bearing deltas, which previously bailed to a full
// json.Unmarshal -- and the decode below remains the fallback for
// shapes the walker declines. Both paths must produce identical folds
// (TestAccumulateChunkPayloadSpanEquivalence pins that to the decoder
// oracle); a bail leaves acc/tcs/reasoning untouched (fastChunkFold).
func accumulateChunkPayloadIdx(acc *strings.Builder, tcs *[]streamToolCall, payload []byte, reasoning *strings.Builder, obj *chunkDecode, fold *fastChunkFold, argsGrow *int, idxMap streamTCIndex) {
	fold.reset()
	if fastChunkContent(payload, fold, reasoning) {
		growAccumulator(acc, fold.content)
		for _, piece := range fold.content {
			acc.Write(piece)
		}
		if reasoning != nil {
			reasoning.WriteString(fold.reasoning.String())
		}
		for _, f := range fold.toolCalls {
			pos, _ := idxMap.slotFor(tcs, f.index)
			target := &(*tcs)[pos]
			if len(f.idB) > 0 {
				target.setID(f.idB)
			}
			if len(f.typB) > 0 {
				target.setType(f.typB)
			}
			if len(f.nameB) > 0 {
				target.setName(f.nameB)
			}
			// Fresh-target peak pre-grow only, mirroring
			// commitAccumulate (Round 39): an existing target's
			// length IS the peak, so a length-guarded grow would
			// copy the prefix on every delta. Pre-grow only when
			// this delta actually contributes arguments: a name-
			// only or empty-arg first delta leaves argsB empty
			// and pays nothing, while a later args delta still
			// picks up the observed peak (or the floor when none
			// has been seen yet).
			if argsGrow != nil && len(target.argsB) == 0 && len(f.argsB) > 0 {
				target.argsB = make([]byte, 0, argsAppendInit(argsGrow, len(f.argsB)))
			}
			target.appendArgs(f.argsB)
			if argsGrow != nil && len(target.argsB) > *argsGrow {
				*argsGrow = len(target.argsB)
			}
		}
		return
	}
	obj.reset()
	if err := json.Unmarshal(payload, obj); err != nil {
		return
	}
	for _, ch := range obj.Choices {
		if ch.Delta.Content != "" {
			acc.WriteString(ch.Delta.Content)
		}
		if reasoning != nil {
			reasoning.WriteString(rawReasoningText(ch.Delta.ReasoningContent))
			reasoning.WriteString(rawReasoningText(ch.Delta.Reasoning))
			reasoning.WriteString(rawReasoningText(ch.Delta.ReasoningText))
		}
		for _, tc := range ch.Delta.ToolCalls {
			pos, _ := idxMap.slotFor(tcs, tc.Index)
			target := &(*tcs)[pos]
			if argsGrow != nil && len(target.argsB) == 0 && tc.Function.Arguments != "" {
				target.argsB = make([]byte, 0, argsAppendInit(argsGrow, len(tc.Function.Arguments)))
			}
			if tc.ID != "" {
				target.setID([]byte(tc.ID))
			}
			if tc.Type != "" {
				target.setType([]byte(tc.Type))
			}
			if tc.Function.Name != "" {
				target.setName([]byte(tc.Function.Name))
			}
			target.appendArgs([]byte(tc.Function.Arguments))
		}
	}
}

// accumulateDelta extracts content and tool_call deltas from already-flushed SSE
// events and appends them to acc / tcs, so a mid-stream fallback can resume on
// the next model by replaying what the client already received as an assistant
// message. It safely ignores [DONE] sentinels and unparseable events.
func accumulateDelta(acc *strings.Builder, tcs *[]streamToolCall, raw []byte, reasoning *strings.Builder, obj *chunkDecode, fold *fastChunkFold, argsGrow *int, index streamTCIndex) {
	// Walk the event separators instead of bytes.Split: this runs for every
	// streamed event (almost always exactly one), and Split allocated a fresh
	// slice per call -- 84% of the accumulator's allocations.
	sep := sseDoubleNewline
	for len(raw) > 0 {
		var ev []byte
		if i := bytes.Index(raw, sep); i >= 0 {
			ev, raw = raw[:i], raw[i+len(sep):]
		} else {
			ev, raw = raw, nil
		}
		if len(bytes.TrimSpace(ev)) == 0 {
			continue
		}
		accumulateDeltaPayload(acc, tcs, sseDataPayload(ev), reasoning, obj, fold, argsGrow, index)
	}
}

// toolDecode is one chat.completion.chunk decoded for the tool-call branch of
// streamSSE. It is reused per stream (the decoder keeps the slice capacity),
// and ONE decode answers both questions that branch used to ask with two
// separate json.Unmarshal calls of the same payload: which tool-call deltas
// to fold, and whether the event is a tool-only delta to suppress.
type toolDecode struct {
	Choices []toolChoice `json:"choices"`
	Usage   *struct{}    `json:"usage"`
}

type toolChoice struct {
	Delta toolDelta `json:"delta"`
}

type toolDelta struct {
	Content   string          `json:"content"`
	ToolCalls []chunkToolCall `json:"tool_calls"`
}

// reset zeroes the previous event's values but keeps the slice capacity: the
// decoder does not clear a field a later event omits, so without this a chunk
// that carries no tool calls would fold the previous one's again.
func (t *toolDecode) reset() {
	elems := t.Choices[:cap(t.Choices)]
	for i := range elems {
		elems[i] = toolChoice{}
	}
	t.Choices = t.Choices[:0]
	t.Usage = nil
}

// mergeToolDeltas folds one SSE event's tool-call deltas into the per-index
// pendingToolCalls map and reports whether the event is a tool-delta-only
// event: it carries a tool call delta, no content, and no usage. Those events
// are suppressed from the client (the complete call is synthesized once, at
// [DONE] time) so the client never sees a partial delta.
//
// The fold is a structural span walk (the fastChunk* family), not a
// whole-payload decode: each event of a long stream is visited once here
// and once by the replay accumulator, and the decoder's reflection walk
// plus allocations per event were the tool-calls branch's dominant cost
// (2.9ms and ~10.5k allocs per 200-event tool-bearing stream). Anything
// the walker cannot read with certainty (a non-string/non-null content,
// a malformed tool-call object, a non-object delta) bails to the
// decode fallback with the same semantics.
//
// Semantics pinned by TestMergeToolDeltasMatchesTheTwoDecoders (kept as
// the oracle): every choice's delta.tool_calls folds into pending;
// argsReceived is set when a delta carries a non-empty function.name or
// a non-empty function.arguments OR an empty-but-present arguments/name
// member (the "function field present" no-arg rule -- preserved below as
// an explicit presence check); complete latches once name+argsReceived;
// tool-delta-only requires choices[0].delta to carry tool_calls, no
// content, and no usage member.
func mergeToolDeltas(payload []byte, pending map[int]*pendingTC, t *toolDecode) (toolDeltaOnly bool) {
	if bytes.Equal(payload, []byte("[DONE]")) {
		return false
	}
	if only, ok := mergeToolDeltasFast(payload, pending); ok {
		return only
	}
	// Fallback: the decode path this replaced, for every shape the span
	// walker declines. Byte-identical semantics.
	t.reset()
	if err := json.Unmarshal(payload, t); err != nil {
		return false
	}
	for _, tc := range t.Choices {
		for _, d := range tc.Delta.ToolCalls {
			ptc, ok := pending[d.Index]
			if !ok {
				ptc = pendingTCNew()
				pending[d.Index] = ptc
			}
			if d.ID != "" {
				ptc.idB = growSet(ptc.idB, []byte(d.ID))
			}
			if d.Function.Name != "" {
				ptc.nameB = growSet(ptc.nameB, []byte(d.Function.Name))
			}
			if d.Function.Name != "" || d.Function.Arguments != "" {
				ptc.argsReceived = true
			}
			ptc.argsB = growAppend(ptc.argsB, []byte(d.Function.Arguments))
			if len(ptc.nameB) > 0 && ptc.argsReceived {
				ptc.complete = true
			}
		}
	}
	if len(t.Choices) == 0 {
		return false
	}
	delta := t.Choices[0].Delta
	if delta.Content != "" {
		return false
	}
	if len(delta.ToolCalls) > 0 {
		return t.Usage == nil
	}
	return false
}

// mergeToolDeltasFast is the span-scoped half of mergeToolDeltas: it
// folds pending identically and answers tool-delta-only, returning
// ok=false for any shape it cannot prove. It never writes to the
// accumulator, so a bail leaves pending untouched by THIS call --
// except folds already applied, which the fallback's re-fold would
// double. Callers therefore only reach the fallback for shapes whose
// fold is empty or idempotent... except a mid-object bail, where the
// already-folded deltas would fold twice. To keep it safe, the walk
// folds into pending only after the whole event scanned clean: deltas
// are collected in a scratch slice first.
func mergeToolDeltasFast(payload []byte, pending map[int]*pendingTC) (bool, bool) {
	i := skipJSONSpace(payload, 0)
	if i >= len(payload) || payload[i] != '{' {
		return false, false
	}
	i++
	var sawChoices bool
	firstContentEmpty := true
	firstHasTools := false
	hasUsage := false
	var scratch []toolDeltaFold
	var esc []byte
scan:
	for {
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return false, false
		}
		if payload[i] == '}' {
			break scan
		}
		if payload[i] != '"' {
			return false, false
		}
		keyStart := i
		keyEnd, ok := scanJSONString(payload, i)
		if !ok {
			return false, false
		}
		key := payload[keyStart+1 : keyEnd-1]
		i = skipJSONSpace(payload, keyEnd)
		if i >= len(payload) || payload[i] != ':' {
			return false, false
		}
		i = skipJSONSpace(payload, i+1)
		switch {
		case len(key) == 7 && key[0] == 'c' && string(key) == "choices":
			sawChoices = true
			ce, tools, contentEmpty, cok := scanChoicesForMerge(payload, i, &scratch, &esc)
			if !cok {
				return false, false
			}
			firstHasTools = tools
			firstContentEmpty = contentEmpty
			i = ce
		case len(key) == 5 && key[0] == 'u' && string(key) == "usage":
			if !(i+4 <= len(payload) && string(payload[i:i+4]) == "null") {
				hasUsage = true
			}
			end, ok := scanJSONValue(payload, i)
			if !ok {
				return false, false
			}
			i = end
		default:
			end, ok := scanJSONValue(payload, i)
			if !ok {
				return false, false
			}
			i = end
		}
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return false, false
		}
		switch payload[i] {
		case ',':
			i++
		case '}':
			break scan
		default:
			return false, false
		}
	}
	if !sawChoices {
		return false, false
	}
	for _, f := range scratch {
		ptc, ok := pending[f.index]
		if !ok {
			ptc = pendingTCNew()
			pending[f.index] = ptc
		}
		if len(f.idB) > 0 {
			ptc.idB = growSet(ptc.idB, f.idB)
		}
		if len(f.nameB) > 0 {
			ptc.nameB = growSet(ptc.nameB, f.nameB)
		}
		if len(f.nameB) > 0 || f.argsPresent {
			ptc.argsReceived = true
		}
		ptc.argsB = append(ptc.argsB, f.argsB...)
		if len(ptc.nameB) > 0 && ptc.argsReceived {
			ptc.complete = true
		}
	}
	only := firstHasTools && firstContentEmpty && !hasUsage
	return only, true
}

// toolDeltaFold is one folded tool-call delta, collected by the span
// walk and applied to pending only after the whole event scanned clean.
// idB, typB, nameB, argsB carry the string values as bytes: unescaped
// spans point into the scanned payload (zero-copy, valid until that
// event is processed), escaped ones are materialized once. The string
// forms are derived in the commits (id, typ, name) or not at all (args,
// appended as bytes to both accumulators), so one unescape per delta
// serves the pending and replay folds instead of two.
type toolDeltaFold struct {
	index       int
	idB, typB   []byte
	nameB       []byte
	argsB       []byte
	argsPresent bool // function.arguments member present (even empty) or name non-empty
	// Index-normalizer facts for the -tool-calls OFF path (Round 24):
	// present reports an "index" member was seen; pos is the tool call's
	// array position; start is the offset of the object's opening brace
	// in the scanned payload; anyEscapedKey reports some member key
	// carried a backslash (the normalize walk declines on those).
	present       bool
	pos           int
	start         int
	anyEscapedKey bool
	haveFirstKey  bool
}

func (f *toolDeltaFold) id() string   { return string(f.idB) }
func (f *toolDeltaFold) typ() string  { return string(f.typB) }
func (f *toolDeltaFold) name() string { return string(f.nameB) }

// eventFold collects one event's reads for the -tool-calls branch of
// streamSSE in a single structural walk: the replay fold
// (accumulateChunkPayload's span half), the pending fold
// (mergeToolDeltasFast) and the strip spans the legacy sequence re-walks
// for (stripJSONFieldFast). One walk replaced three -- on a tool-bearing
// stream the merge and accumulate walks parsed the same delta objects
// twice and the strip walk a third time, unescaping the same arguments
// strings twice per event.
//
// The walker declines the whole event the moment any legacy walker would:
// commits happen only after a clean scan, so a decline leaves pending,
// acc, tcs, reasoning and the forwarded bytes exactly as the legacy
// sequence produces them. A tool_calls member outside a delta declines
// too -- the legacy strip removes those anywhere in the document, and
// the fused walk only owns the delta positions it scans.
type eventFold struct {
	content   [][]byte
	reasoning strings.Builder
	tools     []toolDeltaFold
	strip     []jsonEdit // tool_calls members at delta positions, document order
	inserts   []jsonEdit // index inserts at delta tool calls, document order (OFF path)
	// esc is the unescape scratch shared by this event's members: one
	// buffer reused across every escaped string instead of a fresh
	// allocation per arguments/name/content value. Retained across
	// events (reset only zeroes its length), so capacity is paid once
	// per stream rather than per event.
	esc []byte
	// contentEsc is the escaped-content decode buffer. It is separate
	// from esc because the delta flush is deferred to the end of the
	// walk, past any intervening tool_calls decodes into esc: a header
	// appended to content at flush must still hold the decoded bytes.
	// Consumers copy pieces out (commitAccumulate Write) before the
	// next reset zeroes it. Capacity is paid once per stream.
	contentEsc []byte
	// declines report shapes the index walker declines that the fold
	// walker tolerates: an escaped key on a tool-call object. With
	// inserts they send the event to the decode fallback; without,
	// the forwarded bytes are unchanged and no fallback is needed.
	declines bool

	sawChoices        bool
	firstHasTools     bool
	firstContentEmpty bool
	hasUsage          bool
	// Needle facts (round 31): the conservative key-presence verdicts
	// scanKeyNeedles computes, derived here while the walk already
	// visits every key it owns. Admission semantics are the needle's:
	// top-level "error"/"usage" keys, and content/reasoning/tool_calls
	// keys at the delta positions the walk owns. A successful scan's
	// facts are a superset of what its consumers need (each consumer
	// re-checks structurally); a declined scan reports nothing and the
	// caller falls back to scanKeyNeedles.
	needleError     bool
	needleUsage     bool
	needleToolCalls bool
	needleTokens    bool
	// Output facts (round 62): whether a delta the walk owns carried a
	// non-empty content/reasoning/tool_calls value, in the exact semantics
	// sseEventCarriesModelOutputPayload used to re-derive with up to five
	// bytes.Index scans per event. Tracked for EVERY choice (not only the
	// first) because the release/activity gates ask about the event, not the
	// first choice; content emptiness for the tool-delta-only predicate
	// stays first-choice-only above. Only meaningful when the scan
	// succeeded, which is the only case the caller consults it.
	outputNonEmpty    bool
	reasoningNonEmpty bool
	// outerTokens (round 62): a content/tool_calls key with a non-empty
	// value appeared somewhere the walk does NOT own -- a choice-level
	// member or a delta member in a non-string/non-null shape the delta
	// cases decline without failing (content as an array). The byte-scan
	// oracle sees those; the fold facts do not. When set, the release gate
	// must consult the oracle instead of the fold facts alone.
	outerTokens bool
}

func (f *eventFold) reset() {
	f.content = f.content[:0]
	f.reasoning.Reset()
	f.tools = f.tools[:0]
	f.strip = f.strip[:0]
	f.inserts = f.inserts[:0]
	f.esc = f.esc[:0]
	f.contentEsc = f.contentEsc[:0]
	f.declines = false
	f.sawChoices = false
	f.firstHasTools = false
	f.firstContentEmpty = true
	f.hasUsage = false
	f.needleError = false
	f.needleUsage = false
	f.needleToolCalls = false
	f.needleTokens = false
	f.outputNonEmpty = false
	f.reasoningNonEmpty = false
	f.outerTokens = false
}

// toolDeltaOnly is mergeToolDeltasFast's predicate over the collected facts.
func (f *eventFold) toolDeltaOnly() bool {
	return f.sawChoices && f.firstHasTools && f.firstContentEmpty && !f.hasUsage
}

// commitPending folds the collected tool deltas into pending, exactly as
// mergeToolDeltasFast does after a clean scan. argsGrow is the per-stream
// arguments peak (see chatStreamScratch.argsGrow): a new slot's argsB is
// pre-grown to it so the append ladder stops re-doubling from zero; nil
// keeps the growAppend path. The peak tracks the slot's final length.
//
// Production note (R85): streamSSE's fused branch no longer calls this
// -- it commits the fold into the replay accumulator first and seeds
// pending shells from the slots (seedPendingFromStreamTC). commitPending
// remains as the parity oracle both paths are pinned against
// (TestFusedEventFoldMatchesLegacySequence, TestSeedPending*).
func (f *eventFold) commitPending(pending map[int]*pendingTC, argsGrow *int) {
	for _, fd := range f.tools {
		ptc, ok := pending[fd.index]
		if !ok {
			ptc = pendingTCNew()
			pending[fd.index] = ptc
		}
		if len(fd.idB) > 0 {
			ptc.idB = growSet(ptc.idB, fd.idB)
		}
		if len(fd.nameB) > 0 {
			ptc.nameB = growSet(ptc.nameB, fd.nameB)
		}
		if len(fd.nameB) > 0 || fd.argsPresent {
			ptc.argsReceived = true
		}
		if argsGrow != nil && len(ptc.argsB) == 0 && len(fd.argsB) > 0 {
			ptc.argsB = make([]byte, 0, argsAppendInit(argsGrow, len(fd.argsB)))
		}
		ptc.argsB = growAppend(ptc.argsB, fd.argsB)
		if argsGrow != nil && len(ptc.argsB) > *argsGrow {
			*argsGrow = len(ptc.argsB)
		}
		if len(ptc.nameB) > 0 && ptc.argsReceived {
			ptc.complete = true
		}
	}
}

// growAccumulator pre-grows the replay accumulator so a long reply pays
// a doubling ladder instead of the Builder's smooth (~1.25x) growslice
// ladder: at ~1MiB of content the smooth ladder allocates ~5x the final
// size (round-66 memprofile: 96% of stream alloc bytes in acc.Write),
// while Grow-to-double allocates ~2x. The check is once per event
// commit, only when the buffer is more than half full, so small replies
// (under the 16KiB seed) never pay it.
func growAccumulator(acc *strings.Builder, pieces [][]byte) {
	need := 0
	for _, p := range pieces {
		need += len(p)
	}
	if need == 0 {
		return
	}
	l, c := acc.Len(), acc.Cap()
	if l+need <= c {
		return
	}
	// Grow to at least double the current length (or fit need). Once the
	// reply crosses 4 KiB, promote to the 16 KiB seed so a long reply pays
	// one allocation instead of the doubling ladder's repeated copies
	// (round 63); below that, the ladder stays small and tool-only streams
	// never allocate the 16 KiB buffer at all.
	grow := 2 * l
	if l+need > grow {
		grow = l + need
	}
	if l+need > 4096 && grow < 16384 {
		grow = 16384
		if l+need > grow {
			grow = l + need
		}
	}
	// Builder.Grow allocates 2*cap+n, so passing (grow-l) lands the rung
	// ~cap past the target (the seed promotion measured 20.4 KiB where 16
	// was asked for). At or past the 16 KiB seed, size n so the rung lands
	// on grow -- mirrors the Responses path's textDelta (R112). The sub-seed
	// ladder keeps the plain call: its rungs are tiny, and the free space
	// the plain call leaves is cheaper than the extra rung a doubled ladder
	// adds on short replies.
	if grow >= 16384 {
		n := c - l + 1
		if t := grow - 2*c; t > n {
			n = t
		}
		acc.Grow(n)
	} else {
		acc.Grow(grow - l)
	}
}

// commitAccumulate folds content, reasoning and tool calls into the replay
// accumulator, exactly as accumulateChunkPayload's span commit does.
// argsGrow is the per-stream arguments peak shared with the pending fold
// (see chatStreamScratch.argsGrow): nil keeps the plain append ladder.
func (f *eventFold) commitAccumulate(acc *strings.Builder, tcs *[]streamToolCall, reasoning *strings.Builder, argsGrow *int, m streamTCIndex) {
	growAccumulator(acc, f.content)
	for _, piece := range f.content {
		acc.Write(piece)
	}
	if reasoning != nil {
		reasoning.WriteString(f.reasoning.String())
	}
	for _, fd := range f.tools {
		pos, _ := m.slotFor(tcs, fd.index)
		target := &(*tcs)[pos]
		if len(fd.idB) > 0 {
			target.setID(fd.idB)
		}
		if len(fd.typB) > 0 {
			target.setType(fd.typB)
		}
		if len(fd.nameB) > 0 {
			target.setName(fd.nameB)
		}
		if argsGrow != nil && len(target.argsB) == 0 && len(fd.argsB) > 0 {
			// Pre-grow a NEW accumulator to the stream peak (the
			// largest arguments length seen so far, floored by
			// argsInitCap so the first slot skips the ladder) so its
			// append ladder does not re-double from zero event by event.
			// An EXISTING target keeps plain append: its length is
			// already the peak by construction, so a length-guarded
			// pre-grow would fire -- and copy the whole prefix --
			// on every delta (quadratic; measured 207 allocs/op on
			// the tool-bearing OFF bench). Geometric append growth
			// is the right answer once the buffer exists, and the
			// peak only sizes first allocations. A delta that
			// carries no arguments leaves argsB empty and pays no
			// allocation; the first args-bearing delta still gets
			// the floor/peak.
			target.argsB = make([]byte, 0, argsAppendInit(argsGrow, len(fd.argsB)))
		}
		target.appendArgs(fd.argsB)
		if argsGrow != nil && len(target.argsB) > *argsGrow {
			*argsGrow = len(target.argsB)
		}
	}
}

// removalEdits extends the recorded tool_calls spans with comma ownership
// (stripJSONFieldFast's rule) and reports whether they stay
// non-overlapping in document order. False asks the caller to fall back
// to stripToolCallDeltas, whose applyJSONEdits rejects overlaps wholesale.
func (f *eventFold) removalEdits(payload []byte) ([]jsonEdit, bool) {
	edits := f.strip
	for i := range edits {
		e := &edits[i]
		if j := skipJSONSpace(payload, e.End); j < len(payload) && payload[j] == ',' {
			e.End = j + 1
			continue
		}
		j := e.Start
		for j > 0 {
			switch payload[j-1] {
			case ' ', '\t', '\n', '\r':
				j--
				continue
			}
			break
		}
		if j > 0 && payload[j-1] == ',' {
			e.Start = j - 1
		}
	}
	for i := 1; i < len(edits); i++ {
		if edits[i].Start < edits[i-1].End {
			return nil, false
		}
	}
	return edits, true
}

// scanEventFold walks one chat.completion.chunk payload collecting the
// eventFold: every choice's content pieces and reasoning text (the
// accumulate read), every tool-call delta (both folds) and the
// tool-delta-only facts. It returns false for any shape either legacy
// walker declines -- see eventFold.
func scanEventFold(payload []byte, fold *eventFold, wantReasoning bool, wantInserts bool) bool {
	i := skipJSONSpace(payload, 0)
	if i >= len(payload) || payload[i] != '{' {
		return false
	}
	i++
scan:
	for {
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return false
		}
		if payload[i] == '}' {
			break scan
		}
		if payload[i] != '"' {
			return false
		}
		keyStart := i
		keyEnd, ok := scanJSONString(payload, i)
		if !ok {
			return false
		}
		key := payload[keyStart+1 : keyEnd-1]
		i = skipJSONSpace(payload, keyEnd)
		if i >= len(payload) || payload[i] != ':' {
			return false
		}
		i = skipJSONSpace(payload, i+1)
		switch {
		case len(key) == 7 && key[0] == 'c' && string(key) == "choices":
			fold.sawChoices = true
			ce, tools, contentEmpty, cok := scanChoicesFold(payload, i, fold, wantReasoning, wantInserts)
			if !cok {
				return false
			}
			fold.firstHasTools = tools
			fold.firstContentEmpty = contentEmpty
			i = ce
		case len(key) == 5 && key[0] == 'u' && string(key) == "usage":
			fold.needleUsage = true
			if !(i+4 <= len(payload) && string(payload[i:i+4]) == "null") {
				fold.hasUsage = true
			}
			end, ok := scanJSONValue(payload, i)
			if !ok {
				return false
			}
			i = end
		case len(key) == 10 && key[0] == 't' && string(key) == "tool_calls":
			// A tool_calls member outside a delta: the legacy strip
			// removes it wherever it sits; the fused walk owns only
			// delta positions, so it declines.
			return false
		case len(key) == 5 && key[0] == 'e' && string(key) == "error":
			fold.needleError = true
			end, ok := scanJSONValue(payload, i)
			if !ok {
				return false
			}
			i = end
		default:
			end, ok := scanJSONValue(payload, i)
			if !ok {
				return false
			}
			i = end
		}
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return false
		}
		switch payload[i] {
		case ',':
			i++
		case '}':
			break scan
		default:
			return false
		}
	}
	return fold.sawChoices
}

// scanChoicesFold walks the choices array into fold, reporting the first
// choice's tool-call presence and content emptiness (the tool-delta-only
// facts), exactly as scanChoicesForMerge does.
func scanChoicesFold(payload []byte, i int, fold *eventFold, wantReasoning bool, wantInserts bool) (int, bool, bool, bool) {
	if i >= len(payload) || payload[i] != '[' {
		return 0, false, false, false
	}
	i++
	first := true
	firstHasTools := false
	firstContentEmpty := true
	for {
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false, false, false
		}
		if payload[i] == ']' {
			return i + 1, firstHasTools, firstContentEmpty || first, true
		}
		ce, hasTools, contentEmpty, cok := scanChoiceFold(payload, i, fold, wantReasoning, wantInserts)
		if !cok {
			return 0, false, false, false
		}
		if first {
			firstHasTools = hasTools
			firstContentEmpty = contentEmpty
			first = false
		}
		i = skipJSONSpace(payload, ce)
		if i >= len(payload) {
			return 0, false, false, false
		}
		switch payload[i] {
		case ',':
			i++
		case ']':
			return i + 1, firstHasTools, firstContentEmpty, true
		default:
			return 0, false, false, false
		}
	}
}

// scanChoiceFold walks one choice object: its delta folds into fold; the
// choice's own tool-call presence and content emptiness are reported.
func scanChoiceFold(payload []byte, i int, fold *eventFold, wantReasoning bool, wantInserts bool) (int, bool, bool, bool) {
	if i >= len(payload) || payload[i] != '{' {
		return 0, false, false, false
	}
	i++
	hasTools := false
	contentEmpty := true
	for {
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false, false, false
		}
		if payload[i] == '}' {
			return i + 1, hasTools, contentEmpty, true
		}
		if payload[i] != '"' {
			return 0, false, false, false
		}
		keyStart := i
		keyEnd, ok := scanJSONString(payload, i)
		if !ok {
			return 0, false, false, false
		}
		key := payload[keyStart+1 : keyEnd-1]
		i = skipJSONSpace(payload, keyEnd)
		if i >= len(payload) || payload[i] != ':' {
			return 0, false, false, false
		}
		i = skipJSONSpace(payload, i+1)
		if len(key) == 5 && key[0] == 'd' && string(key) == "delta" {
			de, ht, ce, dok := scanDeltaFold(payload, i, fold, wantReasoning, wantInserts)
			if !dok {
				return 0, false, false, false
			}
			hasTools = ht
			contentEmpty = ce
			i = de
		} else if len(key) == 10 && key[0] == 't' && string(key) == "tool_calls" {
			return 0, false, false, false
		} else {
			end, vok := scanJSONValue(payload, i)
			if !vok {
				return 0, false, false, false
			}
			if (len(key) == 7 && key[0] == 'c' && string(key) == "content") ||
				(len(key) == 10 && key[0] == 't' && string(key) == "tool_calls") {
				if sseValueSpanNonEmpty(payload[i:end]) {
					fold.outerTokens = true
				}
			}
			i = end
		}
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false, false, false
		}
		switch payload[i] {
		case ',':
			i++
		case '}':
			return i + 1, hasTools, contentEmpty, true
		default:
			return 0, false, false, false
		}
	}
}

// scanDeltaFold walks one delta: content pieces and reasoning text into
// fold (accumulateChunkPayload's read, flush-locals and all), tool calls
// into fold.tools, and the tool_calls member span into fold.strip. It
// reports the delta's tool-call presence (non-empty array) and content
// emptiness (every content member absent, "" or null) for the
// tool-delta-only predicate. Any shape either legacy delta reader
// declines declines the whole event.
func scanDeltaFold(payload []byte, i int, fold *eventFold, wantReasoning bool, wantInserts bool) (int, bool, bool, bool) {
	if i >= len(payload) || payload[i] != '{' {
		return 0, false, false, false
	}
	i++
	hasTools := false
	contentEmpty := true
	var contentSpan []byte
	escStart := len(fold.contentEsc)
	var rc, rf, rt []byte
	flush := func() {
		if esc := fold.contentEsc[escStart:]; len(esc) > 0 {
			fold.content = append(fold.content, esc)
		} else if len(contentSpan) > 0 {
			fold.content = append(fold.content, contentSpan)
		}
		if wantReasoning {
			fold.reasoning.WriteString(rawReasoningText(rc))
			fold.reasoning.WriteString(rawReasoningText(rf))
			fold.reasoning.WriteString(rawReasoningText(rt))
		}
	}
	for {
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false, false, false
		}
		if payload[i] == '}' {
			flush()
			return i + 1, hasTools, contentEmpty, true
		}
		if payload[i] != '"' {
			return 0, false, false, false
		}
		keyStart := i
		keyEnd, ok := scanJSONString(payload, i)
		if !ok {
			return 0, false, false, false
		}
		key := payload[keyStart+1 : keyEnd-1]
		i = skipJSONSpace(payload, keyEnd)
		if i >= len(payload) || payload[i] != ':' {
			return 0, false, false, false
		}
		i = skipJSONSpace(payload, i+1)
		switch {
		case len(key) == 7 && key[0] == 'c' && string(key) == "content":
			fold.needleTokens = true
			if i < len(payload) && payload[i] == '"' {
				text, escaped, end, sok := fastJSONString(payload, i)
				if !sok {
					return 0, false, false, false
				}
				if escaped {
					b, uok := unescapeJSONStringInto(fold.contentEsc[:escStart], payload, i, end)
					if !uok {
						return 0, false, false, false
					}
					fold.contentEsc = b
					if len(b) > escStart {
						contentEmpty = false
						fold.outputNonEmpty = true
					}
				} else {
					contentSpan = text
					if len(text) > 0 {
						contentEmpty = false
						fold.outputNonEmpty = true
					}
				}
				i = end
				break
			}
			if i < len(payload) && payload[i] == 'n' {
				end, vok := scanJSONValue(payload, i)
				if !vok {
					return 0, false, false, false
				}
				i = end
				break
			}
			if i < len(payload) && payload[i] == '[' {
				// Content as a parts array: the fold does not accumulate
				// it (the legacy delta reader declines the same shape),
				// so record the oracle-visible fact and skip the value.
				end, vok := scanJSONValue(payload, i)
				if !vok {
					return 0, false, false, false
				}
				if sseValueSpanNonEmpty(payload[i:end]) {
					fold.outerTokens = true
				}
				i = end
				break
			}
			return 0, false, false, false
		case len(key) == 17 && key[0] == 'r' && string(key) == "reasoning_content":
			fold.needleTokens = true
			end, vok := scanJSONValue(payload, i)
			if !vok {
				return 0, false, false, false
			}
			if wantReasoning {
				rc = payload[i:end]
			}
			if reasoningValueNonEmpty(payload[i:end]) {
				fold.reasoningNonEmpty = true
			}
			i = end
		case len(key) == 9 && key[0] == 'r' && string(key) == "reasoning":
			fold.needleTokens = true
			end, vok := scanJSONValue(payload, i)
			if !vok {
				return 0, false, false, false
			}
			if wantReasoning {
				rf = payload[i:end]
			}
			if reasoningValueNonEmpty(payload[i:end]) {
				fold.reasoningNonEmpty = true
			}
			i = end
		case len(key) == 14 && key[0] == 'r' && string(key) == "reasoning_text":
			fold.needleTokens = true
			end, vok := scanJSONValue(payload, i)
			if !vok {
				return 0, false, false, false
			}
			if wantReasoning {
				rt = payload[i:end]
			}
			if reasoningValueNonEmpty(payload[i:end]) {
				fold.reasoningNonEmpty = true
			}
			i = end
		case len(key) == 10 && key[0] == 't' && string(key) == "tool_calls":
			fold.needleToolCalls = true
			before := len(fold.tools)
			te, tok := scanToolCallsForMerge(payload, i, &fold.tools, &fold.esc)
			if !tok {
				return 0, false, false, false
			}
			// OFF-path facts (Round 24): index inserts and escaped-key
			// declines ride the same folded tool calls. The ON path
			// ignores both; the facts cost nothing there beyond the
			// slice appends a declined event would have paid anyway.
			// fd.pos is the slot index into fold.tools (base+array
			// position from scanToolCallsForMerge), so recover the
			// array position by subtracting the member's base.
			if wantInserts {
				for _, fd := range fold.tools[before:] {
					if fd.anyEscapedKey {
						fold.declines = true
					} else if !fd.present {
						member := []byte(`"index":` + strconv.Itoa(fd.pos-before))
						if fd.haveFirstKey {
							member = append(member, ',')
						}
						fold.inserts = append(fold.inserts, jsonEdit{Start: fd.start + 1, End: fd.start + 1, Replacement: member})
					}
				}
			}
			if n := skipJSONSpace(payload, i+1); n < len(payload) && payload[n] != ']' {
				hasTools = true
				fold.outputNonEmpty = true
			}
			fold.strip = append(fold.strip, jsonEdit{Start: keyStart, End: te})
			i = te
		default:
			end, vok := scanJSONValue(payload, i)
			if !vok {
				return 0, false, false, false
			}
			i = end
		}
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false, false, false
		}
		switch payload[i] {
		case ',':
			i++
		case '}':
			flush()
			return i + 1, hasTools, contentEmpty, true
		default:
			return 0, false, false, false
		}
	}
}

// sseDataSpan locates the first data line in raw the way sseDataPayload
// and rewriteSSEEventData see it: payloadStart/payloadEnd bracket the
// trimmed payload inside raw, at is the data line's start, lead its
// leading-whitespace width (computed exactly as rewriteSSEEventData
// computes it), lineStop the line's end. ok=false when the event carries
// no data line (sseDataPayload's TrimSpace fallback), where the fused
// strip has no framing to splice into. Trims are the ASCII space set
// bytes.TrimSpace starts with: a line carrying a high byte at either
// edge goes through TrimSpace, whose unicode fallback might trim
// further, so offsets stay identical on every shape.
func sseDataSpan(raw []byte) (payloadStart, payloadEnd, at, lead, lineStop int, ok bool) {
	for at < len(raw) {
		stop := len(raw)
		if i := bytes.IndexByte(raw[at:], '\n'); i >= 0 {
			stop = at + i
		}
		lo, hi := trimASCIISpace(raw[at:stop])
		if lo < hi && (raw[at+lo] >= utf8.RuneSelf || raw[at+hi-1] >= utf8.RuneSelf) {
			lo, hi = 0, stop-at
			trimmed := bytes.TrimSpace(raw[at:stop])
			lo += len(raw[at:stop]) - len(trimmed)
			hi = lo + len(trimmed)
		}
		line := raw[at+lo : at+hi]
		if bytes.HasPrefix(line, []byte("data:")) {
			// lead keeps the legacy definition rewriteSSEEventData
			// uses: len(line)-len(trimmed), i.e. leading AND trailing
			// whitespace width. spliceStrippedEvent writes
			// raw[:at+lead]+"data: ", so a trailing-space line needs
			// the extra lead byte(s) or the 'd' doubles.
			lead = len(raw[at:stop]) - (hi - lo)
			rest := raw[at+lo+len("data:") : at+hi]
			l, h := trimASCIISpace(rest)
			if l < h && (rest[l] >= utf8.RuneSelf || rest[h-1] >= utf8.RuneSelf) {
				pt := bytes.TrimSpace(rest)
				l = len(rest) - len(pt)
				h = l + len(pt)
			}
			payloadStart = at + lo + len("data:") + l
			payloadEnd = at + lo + len("data:") + h
			return payloadStart, payloadEnd, at, lead, stop, true
		}
		if stop >= len(raw) {
			break
		}
		at = stop + 1
	}
	return
}

// trimASCIISpace returns the [lo,hi) bounds of b with ASCII whitespace
// (space, \t, \n, \v, \f, \r -- bytes.TrimSpace's fast-path set) removed
// from both ends. Bounds index a hypothetical all-space input as [0,0):
// callers must not read b[lo] or b[hi-1] unchecked. A high byte at an
// edge is left in place for the caller's TrimSpace fallback.
func trimASCIISpace(b []byte) (lo, hi int) {
	hi = len(b)
	for lo < hi && isASCIISpace(b[lo]) {
		lo++
	}
	for hi > lo && isASCIISpace(b[hi-1]) {
		hi--
	}
	return lo, hi
}

func isASCIISpace(c byte) bool {
	return c == ' ' || c == '\t' || c == '\n' || c == '\v' || c == '\f' || c == '\r'
}

// sseFraming returns the span-located payload bytes of raw -- the same
// trimmed data-line payload sseDataPayload returns -- with the framing
// span sseDataSpan reports. ok=false means no data line was found and
// the payload is sseDataPayload's TrimSpace fallback over the whole
// event, so the fused folds have no span to splice into. processEvent
// derives its payload from the one walk sseDataSpan already does instead
// of paying sseDataPayload's second framing walk (both walked the same
// lines per event). A payload whose edges carry a high byte keeps
// sseDataPayload's unicode-aware trim (sseFraming's ASCII trim could
// disagree with it there).
func sseFraming(raw []byte) (payload []byte, payloadStart, payloadEnd, at, lead, lineStop int, ok bool) {
	payloadStart, payloadEnd, at, lead, lineStop, ok = sseDataSpan(raw)
	if !ok {
		return sseDataPayload(raw), 0, 0, 0, 0, 0, false
	}
	payload = raw[payloadStart:payloadEnd]
	if len(payload) > 0 && (payload[0] >= utf8.RuneSelf || payload[len(payload)-1] >= utf8.RuneSelf) {
		payload = sseDataPayload(raw)
	}
	return payload, payloadStart, payloadEnd, at, lead, lineStop, true
}

// spliceStrippedEvent writes raw with the payload's edits applied
// (removals carry a nil Replacement, inserts an empty range),
// byte-identical to rewriteSSEEventData(raw, applyJSONEdits(payload,
// edits)): the bytes before the data line's leading whitespace, the
// literal "data: ", the edited payload, then the rest of the event. The
// edit offsets are relative to raw[payloadStart:payloadEnd].
func spliceStrippedEvent(out *bytes.Buffer, raw []byte, at, lead, lineStop, payloadStart, payloadEnd int, edits []jsonEdit) {
	out.Write(raw[:at+lead])
	out.WriteString("data: ")
	last := 0
	for _, e := range edits {
		out.Write(raw[payloadStart+last : payloadStart+e.Start])
		out.Write(e.Replacement)
		last = e.End
	}
	out.Write(raw[payloadStart+last : payloadEnd])
	out.Write(raw[lineStop:])
}

// scanChoicesForMerge walks the choices array: every element's
// delta.tool_calls folds into scratch; the FIRST choice's content
// emptiness and tool-call presence are reported (the tool-delta-only
// predicate).
func scanChoicesForMerge(payload []byte, i int, scratch *[]toolDeltaFold, esc *[]byte) (end int, firstHasTools, firstContentEmpty bool, ok bool) {
	if i >= len(payload) || payload[i] != '[' {
		return 0, false, false, false
	}
	i++
	first := true
	for {
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false, false, false
		}
		if payload[i] == ']' {
			return i + 1, firstHasTools, firstContentEmpty || first, true
		}
		ce, hasTools, contentEmpty, cok := scanChoiceForMerge(payload, i, scratch, first, esc)
		if !cok {
			return 0, false, false, false
		}
		if first {
			firstHasTools = hasTools
			firstContentEmpty = contentEmpty
			first = false
		}
		i = skipJSONSpace(payload, ce)
		if i >= len(payload) {
			return 0, false, false, false
		}
		switch payload[i] {
		case ',':
			i++
		case ']':
			return i + 1, firstHasTools, firstContentEmpty, true
		default:
			return 0, false, false, false
		}
	}
}

func scanChoiceForMerge(payload []byte, i int, scratch *[]toolDeltaFold, trackFirst bool, esc *[]byte) (int, bool, bool, bool) {
	if i >= len(payload) || payload[i] != '{' {
		return 0, false, false, false
	}
	i++
	hasTools := false
	contentEmpty := true
	for {
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false, false, false
		}
		if payload[i] == '}' {
			return i + 1, hasTools, contentEmpty, true
		}
		if payload[i] != '"' {
			return 0, false, false, false
		}
		keyStart := i
		keyEnd, kok := scanJSONString(payload, i)
		if !kok {
			return 0, false, false, false
		}
		key := payload[keyStart+1 : keyEnd-1]
		i = skipJSONSpace(payload, keyEnd)
		if i >= len(payload) || payload[i] != ':' {
			return 0, false, false, false
		}
		i = skipJSONSpace(payload, i+1)
		if len(key) == 5 && key[0] == 'd' && string(key) == "delta" {
			de, ht, ce, dok := scanDeltaForMerge(payload, i, scratch, trackFirst, esc)
			if !dok {
				return 0, false, false, false
			}
			hasTools = ht
			contentEmpty = ce
			i = de
		} else {
			end, vok := scanJSONValue(payload, i)
			if !vok {
				return 0, false, false, false
			}
			i = end
		}
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false, false, false
		}
		switch payload[i] {
		case ',':
			i++
		case '}':
			return i + 1, hasTools, contentEmpty, true
		default:
			return 0, false, false, false
		}
	}
}

// scanDeltaForMerge walks one delta: tool_calls fold into scratch;
// content presence is reported (empty = absent,"",null). Any other
// content shape (array, object, number) declines -- the decoder's
// Content string field had its own opinions there and re-folding must
// match it exactly.
func scanDeltaForMerge(payload []byte, i int, scratch *[]toolDeltaFold, trackFirst bool, esc *[]byte) (int, bool, bool, bool) {
	if i >= len(payload) || payload[i] != '{' {
		return 0, false, false, false
	}
	i++
	hasTools := false
	contentEmpty := true
	for {
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false, false, false
		}
		if payload[i] == '}' {
			return i + 1, hasTools, contentEmpty, true
		}
		if payload[i] != '"' {
			return 0, false, false, false
		}
		keyStart := i
		keyEnd, kok := scanJSONString(payload, i)
		if !kok {
			return 0, false, false, false
		}
		key := payload[keyStart+1 : keyEnd-1]
		i = skipJSONSpace(payload, keyEnd)
		if i >= len(payload) || payload[i] != ':' {
			return 0, false, false, false
		}
		i = skipJSONSpace(payload, i+1)
		switch {
		case len(key) == 10 && key[0] == 't' && string(key) == "tool_calls":
			te, dok := scanToolCallsForMerge(payload, i, scratch, esc)
			if !dok {
				return 0, false, false, false
			}
			if n := skipJSONSpace(payload, i+1); n < len(payload) && payload[n] != ']' {
				hasTools = true
			}
			i = te
		case len(key) == 7 && key[0] == 'c' && string(key) == "content":
			if i < len(payload) && payload[i] == '"' {
				text, escaped, end, sok := fastJSONString(payload, i)
				if !sok {
					return 0, false, false, false
				}
				if escaped {
					s, uok := unescapeJSONStringSpan(payload, i, end)
					if !uok {
						// Decline to the decoder oracle: its U+FFFD
						// replacement for invalid bytes has no span twin.
						return 0, false, false, false
					}
					if s != "" {
						contentEmpty = false
					}
				} else if len(text) > 0 {
					contentEmpty = false
				}
				i = end
				break
			}
			if i < len(payload) && payload[i] == 'n' {
				end, vok := scanJSONValue(payload, i)
				if !vok {
					return 0, false, false, false
				}
				i = end
				break
			}
			return 0, false, false, false
		default:
			end, vok := scanJSONValue(payload, i)
			if !vok {
				return 0, false, false, false
			}
			i = end
		}
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false, false, false
		}
		switch payload[i] {
		case ',':
			i++
		case '}':
			return i + 1, hasTools, contentEmpty, true
		default:
			return 0, false, false, false
		}
	}
}

func scanToolCallsForMerge(payload []byte, i int, scratch *[]toolDeltaFold, esc *[]byte) (int, bool) {
	if i >= len(payload) || payload[i] != '[' {
		return 0, false
	}
	i++
	base := len(*scratch)
	pos := 0
	for {
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false
		}
		if payload[i] == ']' {
			return i + 1, true
		}
		te, tok := scanToolCallForMerge(payload, i, scratch, base+pos, esc)
		if !tok {
			return 0, false
		}
		pos++
		i = skipJSONSpace(payload, te)
		if i >= len(payload) {
			return 0, false
		}
		switch payload[i] {
		case ',':
			i++
		case ']':
			return i + 1, true
		default:
			return 0, false
		}
	}
}

func scanToolCallForMerge(payload []byte, i int, scratch *[]toolDeltaFold, pos int, esc *[]byte) (int, bool) {
	if i >= len(payload) || payload[i] != '{' {
		return 0, false
	}
	start := i
	i++
	// The fold slot is taken from CAPACITY space, not length space:
	// eventFold.reset truncates tools to length 0 between events, so a
	// reused slot lived past the length and a `len > pos` guard could
	// never see it -- every delta allocated its name/args buffers fresh
	// (the 2026-12-12 StreamSSEToolBearing profile: scanFunctionForMerge
	// was 53% of allocs, scanToolCallForMerge 36%). pos is base+index
	// within this event's scan (see scanToolCallsForMerge), so reusing
	// slots by position within one event is also what keeps a second
	// tool_calls member in the same event from overwriting the first
	// member's collected folds. The slot is zeroed like the old
	// `var f`, but the buffers are kept (zero length): the function
	// scan has no other owner for the name/args backing arrays, and
	// the escaped forms decode into the shared esc scratch, so nothing
	// here aliases a previous event's payload.
	var f *toolDeltaFold
	if cap(*scratch) > pos {
		slots := (*scratch)[:pos+1]
		f = &slots[pos]
		idB, typB := f.idB, f.typB
		nameB, argsB := f.nameB, f.argsB
		*f = toolDeltaFold{}
		f.idB, f.typB = idB[:0], typB[:0]
		f.nameB, f.argsB = nameB[:0], argsB[:0]
		*scratch = slots
	} else {
		*scratch = append(*scratch, toolDeltaFold{})
		f = &(*scratch)[len(*scratch)-1]
	}
	f.start = start
	f.pos = pos
	for {
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false
		}
		if payload[i] == '}' {
			return i + 1, true
		}
		if payload[i] != '"' {
			return 0, false
		}
		keyStart := i
		keyEnd, keyEscaped, kok := scanJSONStringFact(payload, i)
		if !kok {
			return 0, false
		}
		key := payload[keyStart+1 : keyEnd-1]
		if !f.haveFirstKey {
			f.haveFirstKey = true
		}
		if keyEscaped {
			f.anyEscapedKey = true
		}
		i = skipJSONSpace(payload, keyEnd)
		if i >= len(payload) || payload[i] != ':' {
			return 0, false
		}
		i = skipJSONSpace(payload, i+1)
		switch {
		case len(key) == 5 && key[0] == 'i' && string(key) == "index":
			var n int
			// The index is a small integer in every real stream; read it
			// structurally and decline anything else (float, string) --
			// the decoder's int field judges those, and a declined shape
			// re-folds identically through the fallback.
			end := i
			for end < len(payload) && ((payload[end] >= '0' && payload[end] <= '9') || payload[end] == '-') {
				end++
			}
			if end == i {
				return 0, false
			}
			if nv, nok := parseSmallInt(payload[i:end]); !nok {
				return 0, false
			} else {
				n = nv
			}
			f.index = n
			f.present = true
			i = end
		case len(key) == 2 && key[0] == 'i' && string(key) == "id":
			// Copy out: the escaped form lives in the shared scratch,
			// which the next member overwrites.
			b, endv, sok := mergeBytesValueScratch(payload, i, esc)
			if !sok {
				return 0, false
			}
			f.idB = growSet(f.idB, b)
			i = endv
		case len(key) == 4 && key[0] == 't' && string(key) == "type":
			b, endv, sok := mergeBytesValueScratch(payload, i, esc)
			if !sok {
				return 0, false
			}
			f.typB = growSet(f.typB, b)
			i = endv
		case len(key) == 8 && key[0] == 'f' && string(key) == "function":
			// The function scan writes name/args straight into this
			// slot's buffers (reusing their capacity); a declined
			// scan declines the event, so partial writes never commit.
			fe, fargsOK, fok := scanFunctionForMerge(payload, i, &f.nameB, &f.argsB)
			if !fok {
				return 0, false
			}
			if fargsOK {
				f.argsPresent = true
			}
			i = fe
		default:
			end, vok := scanJSONValue(payload, i)
			if !vok {
				return 0, false
			}
			i = end
		}
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false
		}
		switch payload[i] {
		case ',':
			i++
		case '}':
			return i + 1, true
		default:
			return 0, false
		}
	}
}

// scanFunctionForMerge reads one tool-call function object: name and
// arguments strings, and whether arguments was present at all (the
// no-arg completion rule: a function member with an empty arguments
// string still completes the call). nameB/argsB are caller buffers the
// values decode into: an escaped span decodes straight into them, an
// unescaped span is copied too -- the slot buffers are reused across
// events and must not retain a slice of one event's payload.
func scanFunctionForMerge(payload []byte, i int, nameB, args *[]byte) (end int, argsPresent bool, ok bool) {
	if i >= len(payload) || payload[i] != '{' {
		return 0, false, false
	}
	i++
	for {
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false, false
		}
		if payload[i] == '}' {
			return i + 1, argsPresent, true
		}
		if payload[i] != '"' {
			return 0, false, false
		}
		keyStart := i
		keyEnd, kok := scanJSONString(payload, i)
		if !kok {
			return 0, false, false
		}
		key := payload[keyStart+1 : keyEnd-1]
		i = skipJSONSpace(payload, keyEnd)
		if i >= len(payload) || payload[i] != ':' {
			return 0, false, false
		}
		i = skipJSONSpace(payload, i+1)
		switch {
		case len(key) == 4 && key[0] == 'n' && string(key) == "name":
			endv, sok := setStringMemberGrow(nameB, payload, i)
			if !sok {
				return 0, false, false
			}
			i = endv
		case len(key) == 9 && key[0] == 'a' && string(key) == "arguments":
			endv, sok := setStringMemberGrow(args, payload, i)
			if !sok {
				return 0, false, false
			}
			argsPresent = true
			i = endv
		default:
			endv, vok := scanJSONValue(payload, i)
			if !vok {
				return 0, false, false
			}
			i = endv
		}
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false, false
		}
		switch payload[i] {
		case ',':
			i++
		case '}':
			return i + 1, argsPresent, true
		default:
			return 0, false, false
		}
	}
}

// mergeStringValue reads one JSON string member's value, declining
// anything that is not a well-formed string.
func mergeStringValue(payload []byte, i int) (string, int, bool) {
	text, escaped, end, ok := fastJSONString(payload, i)
	if !ok {
		return "", 0, false
	}
	if !escaped {
		return string(text), end, true
	}
	s, uok := unescapeJSONStringSpan(payload, i, end)
	if !uok {
		return "", 0, false
	}
	return s, end, true
}

// mergeBytesValue is mergeStringValue for a caller that only ever appends
// the value to a []byte: an unescaped span is returned zero-copy, an
// escaped one still materializes. Callers that would copy the unescaped
// bytes into a string anyway (pending/accumulate arg concat) avoid the
// string(text) allocation this way.
func mergeBytesValue(payload []byte, i int) ([]byte, int, bool) {
	return mergeBytesValueScratch(payload, i, nil)
}

// setStringMemberGrow reads one JSON string member's value straight into
// dst. An unescaped span is copied through growSet (the slot buffer must
// not alias the scanned payload); an escaped one decodes directly into
// dst instead of decoding into shared scratch and then copying -- one
// pass over the bytes. It declines exactly where mergeBytesValueScratch
// would, so a call site falls back identically.
func setStringMemberGrow(dst *[]byte, payload []byte, i int) (int, bool) {
	text, escaped, end, ok := fastJSONString(payload, i)
	if !ok {
		return 0, false
	}
	if !escaped {
		*dst = growSet(*dst, text)
		return end, true
	}
	b, uok := unescapeJSONStringInto((*dst)[:0], payload, i, end)
	if !uok {
		return 0, false
	}
	*dst = b
	return end, true
}

// mergeBytesValueScratch is mergeBytesValue with caller-owned unescape
// scratch: an escaped value decodes into scratch (its backing array is
// reused across members) instead of a fresh allocation. The returned
// bytes are valid only until the next scratch use -- callers copies them
// out (the fold commits do) before scanning the next member.
func mergeBytesValueScratch(payload []byte, i int, scratch *[]byte) ([]byte, int, bool) {
	text, escaped, end, ok := fastJSONString(payload, i)
	if !ok {
		return nil, 0, false
	}
	if !escaped {
		return text, end, true
	}
	if scratch == nil {
		b, uok := unescapeJSONStringBytes(payload, i, end)
		if !uok {
			return nil, 0, false
		}
		return b, end, true
	}
	b, uok := unescapeJSONStringInto((*scratch)[:0], payload, i, end)
	if !uok {
		return nil, 0, false
	}
	*scratch = b
	return b, end, true
}

// unescapeJSONStringSpan decodes the escaped JSON string at
// payload[start:end] (quotes included) without encoding/json: the
// decoder allocated a decodeState and copied the string twice per
// escaped member, and on a tool-bearing stream that is every
// arguments value (\"path\"...). Handles the standard escapes and
// \uXXXX incl. surrogate pairs; anything else (bad hex, lone
// surrogate, invalid UTF-8 in the raw bytes) declines so the caller
// falls back to the decoder oracle. Span boundaries were already
// validated by scanJSONString.
func unescapeJSONStringSpan(payload []byte, start, end int) (string, bool) {
	b, ok := unescapeJSONStringBytes(payload, start, end)
	if !ok {
		return "", false
	}
	return string(b), true
}

// unescapeJSONStringInto appends the decoded form of the escaped JSON
// string at payload[start:end] to dst and returns it. dst is caller-owned
// scratch, so the chat fold path can reuse one buffer across every escaped
// member instead of allocating a fresh decoded []byte (and, for the string
// form, a second copy) per arguments/name/content value. Semantics match
// unescapeJSONStringBytes exactly; on decline dst is untouched.
func unescapeJSONStringInto(dst, payload []byte, start, end int) ([]byte, bool) {
	if start+2 > end || payload[start] != '"' || payload[end-1] != '"' {
		return nil, false
	}
	raw := payload[start+1 : end-1]
	// Size bound: decoded length <= raw length (escapes only shrink,
	// except \uXXXX -> up to 3 bytes from 6, still a shrink).
	base := len(dst)
	if cap(dst)-len(dst) < len(raw) {
		grown := make([]byte, len(dst), len(dst)+len(raw))
		copy(grown, dst)
		dst = grown
	}
	dst = dst[:base]
	for j := 0; j < len(raw); {
		c := raw[j]
		if c == '\\' {
			if j+1 >= len(raw) {
				return nil, false
			}
			switch e := raw[j+1]; e {
			case '"', '\\', '/':
				dst = append(dst, e)
				j += 2
			case 'b':
				dst = append(dst, '\b')
				j += 2
			case 'f':
				dst = append(dst, '\f')
				j += 2
			case 'n':
				dst = append(dst, '\n')
				j += 2
			case 'r':
				dst = append(dst, '\r')
				j += 2
			case 't':
				dst = append(dst, '\t')
				j += 2
			case 'u':
				if j+6 > len(raw) {
					return nil, false
				}
				v, vok := hex4(raw[j+2 : j+6])
				if !vok {
					return nil, false
				}
				j += 6
				if v >= 0xD800 && v <= 0xDBFF {
					// High surrogate: must pair with \uDC00-\uDFFF.
					if j+6 > len(raw) || raw[j] != '\\' || raw[j+1] != 'u' {
						return nil, false
					}
					lo, lok := hex4(raw[j+2 : j+6])
					if !lok || lo < 0xDC00 || lo > 0xDFFF {
						return nil, false
					}
					j += 6
					v = 0x10000 + ((v - 0xD800) << 10) + (lo - 0xDC00)
				} else if v >= 0xDC00 && v <= 0xDFFF {
					return nil, false
				}
				dst = appendUTF8(dst, v)
			default:
				return nil, false
			}
			continue
		}
		if c < 0x20 {
			return nil, false
		}
		// Copy one UTF-8 rune (or one byte of an invalid sequence,
		// declined: encoding/json replaces invalid bytes with U+FFFD
		// rather than erroring, and the span walk must not guess).
		if c < 0x80 {
			dst = append(dst, c)
			j++
			continue
		}
		n := utf8SeqLen(c)
		if n == 0 || j+n > len(raw) {
			return nil, false
		}
		r := raw[j : j+n]
		if !validUTF8Seq(r) {
			return nil, false
		}
		dst = append(dst, r...)
		j += n
	}
	return dst, true
}

// unescapeJSONStringBytes is unescapeJSONStringSpan returning bytes: one
// allocation (the decoded buffer) instead of two (buffer + string copy).
// It delegates to unescapeJSONStringInto with a nil scratch.
func unescapeJSONStringBytes(payload []byte, start, end int) ([]byte, bool) {
	return unescapeJSONStringInto(nil, payload, start, end)
}

// parseSmallInt reads a tool-call index without the decoder: a decimal
// integer the span already bounded to [-0-9]+. Overflow declines (the
// decoder's int field judges it); a bare "-" declines; a leading zero
// ("01") declines too -- JSON forbids it and the decoder rejects the
// whole event, which the span walk must not accept as index 1.
func parseSmallInt(b []byte) (int, bool) {
	if len(b) == 0 {
		return 0, false
	}
	neg := false
	i := 0
	if b[0] == '-' {
		neg = true
		i = 1
		if len(b) == 1 {
			return 0, false
		}
	}
	if len(b)-i > 1 && b[i] == '0' {
		return 0, false
	}
	n := 0
	for ; i < len(b); i++ {
		c := b[i]
		if c < '0' || c > '9' {
			return 0, false
		}
		d := int(c - '0')
		if n > (1<<62-d)/10 {
			return 0, false
		}
		n = n*10 + d
	}
	if neg {
		n = -n
	}
	return n, true
}

func hex4(b []byte) (int, bool) {
	v := 0
	for _, c := range b {
		v <<= 4
		switch {
		case c >= '0' && c <= '9':
			v |= int(c - '0')
		case c >= 'a' && c <= 'f':
			v |= int(c-'a') + 10
		case c >= 'A' && c <= 'F':
			v |= int(c-'A') + 10
		default:
			return 0, false
		}
	}
	return v, true
}

func appendUTF8(buf []byte, r int) []byte {
	switch {
	case r < 0x80:
		return append(buf, byte(r))
	case r < 0x800:
		return append(buf, 0xC0|byte(r>>6), 0x80|byte(r&0x3F))
	case r < 0x10000:
		return append(buf, 0xE0|byte(r>>12), 0x80|byte((r>>6)&0x3F), 0x80|byte(r&0x3F))
	default:
		return append(buf, 0xF0|byte(r>>18), 0x80|byte((r>>12)&0x3F), 0x80|byte((r>>6)&0x3F), 0x80|byte(r&0x3F))
	}
}

func utf8SeqLen(c byte) int {
	switch {
	case c >= 0xC2 && c <= 0xDF:
		return 2
	case c >= 0xE0 && c <= 0xEF:
		return 3
	case c >= 0xF0 && c <= 0xF4:
		return 4
	default:
		return 0
	}
}

func validUTF8Seq(b []byte) bool {
	for _, c := range b[1:] {
		if c < 0x80 || c > 0xBF {
			return false
		}
	}
	switch len(b) {
	case 2:
		return true
	case 3:
		// Reject overlongs and surrogates.
		lo := b[1]
		switch b[0] {
		case 0xE0:
			return lo >= 0xA0
		case 0xED:
			return lo <= 0x9F
		}
		return true
	default:
		lo := b[1]
		switch b[0] {
		case 0xF0:
			return lo >= 0x90
		case 0xF4:
			return lo <= 0x8F
		}
		return true
	}
}

// toolCallsFieldSet names the one member stripToolCallDeltas removes. It is a
// package-level value because stripToolCallDeltas runs on every released
// content-bearing event of every tool-using stream.
var toolCallsFieldSet = map[string]bool{"tool_calls": true}

// stripToolCallDeltas removes tool_call deltas from an SSE event's JSON
// payload. This is used when a content-bearing event also carries tool call
// deltas: we forward the content to the client but suppress the partial tool
// call deltas, which will be synthesized as a complete event at [DONE] time.
// Returns the original raw bytes unchanged if there are no tool call deltas
// or if parsing fails (fail-open so we never drop a valid event).
//
// A one-pass span walk does the removal, not a decode-and-re-encode: in a
// chat.completion.chunk the ONLY member named tool_calls lives inside
// choices[].delta, so dropping it wherever the walk finds it is the same
// edit the nested decoder used to make, in a single pass over the bytes.
// The splice also leaves every other byte exactly as the upstream sent it,
// where the map round-trip sorted each object's keys and re-escaped its
// strings.
func stripToolCallDeltas(raw []byte) []byte {
	payload := sseDataPayload(raw)
	if bytes.Equal(payload, []byte("[DONE]")) {
		return raw
	}
	out, changed := stripJSONFieldFast(payload, "tool_calls")
	if !changed {
		return raw
	}
	// raw may contain multiple lines (e.g. "data: ..." plus event/id lines);
	// only the data line is replaced.
	return rewriteSSEEventData(raw, out)
}

// ErrUpstreamSaturated is returned when the upstream concurrency cap is
// exhausted and an attempt cannot acquire a slot in time. Handlers map it
// to 503 + Retry-After.
// isLBHealthCheckResponse detects common load balancer health check
// or maintenance responses that should be treated as transient gateway
// issues rather than endpoint failures. These include:
// - AWS ALB/NLB 503 with "Server: awselb" header
// - GCP Cloud Load Balancing 502/503 with "via: 1.1 google"
// - Azure Load Balancer 503 with "Server: Microsoft-HTTPAPI"
// - Cloudflare 521/522/523/524 (origin down/timeout)
// - Generic "maintenance", "health check", "lb" in response body
// - Retry-After header with small value (< 60s) on 503
func isLBHealthCheckResponse(statusCode int, header http.Header, body []byte) bool {
	// Only check 5xx responses that might be LB-generated
	if statusCode < 500 || statusCode > 599 {
		return false
	}
	// Check for known LB server headers
	server := header.Get("Server")
	if server != "" {
		sl := strings.ToLower(server)
		if strings.Contains(sl, "awselb") ||
			strings.Contains(sl, "google") ||
			strings.Contains(sl, "cloudflare") ||
			strings.Contains(sl, "microsoft-httpapi") ||
			strings.Contains(sl, "nginx") && strings.Contains(sl, "plus") {
			return true
		}
	}
	via := header.Get("Via")
	if via != "" {
		vl := strings.ToLower(via)
		if strings.Contains(vl, "google") || strings.Contains(vl, "cloudflare") {
			return true
		}
	}
	// Check for Retry-After on 503 with small value (maintenance window)
	if statusCode == 503 {
		if ra := header.Get("Retry-After"); ra != "" {
			if secs, err := strconv.Atoi(ra); err == nil && secs < 60 {
				return true
			}
		}
		// Check body for maintenance keywords
		bodyLower := strings.ToLower(string(body))
		if strings.Contains(bodyLower, "maintenance") ||
			strings.Contains(bodyLower, "health check") ||
			strings.Contains(bodyLower, "load balancer") ||
			strings.Contains(bodyLower, "lb ") ||
			strings.Contains(bodyLower, "temporarily unavailable") {
			return true
		}
	}
	return false
}

// isAuthShapeFailure reports whether a 401/403 body is the gateway saying
// "your credential HEADER SHAPE is wrong", as opposed to "your credential
// is dead". The distinction decides the account: a shape failure is our
// bug (fixable by re-presenting the SAME key differently) and must never
// demote the endpoint; a dead key must. Kilo's gateway makes the two
// shapes indistinguishable by status alone, so the body is the only
// signal: `{"error":"invalid_token","success":false}` (lowercase, no
// Bearer variant) and the historical INVALID_TOKEN form. Narrow on
// purpose: a generic 401 ("invalid api key", "unauthorized") stays a key
// failure.
func isAuthShapeFailure(statusCode int, body []byte) bool {
	if statusCode != 401 && statusCode != 403 {
		return false
	}
	lower := strings.ToLower(string(body))
	return strings.Contains(lower, "invalid_token") ||
		strings.Contains(lower, "invalid token")
}

// isAuthShapeError reports whether err is a *ProviderError carrying an
// auth-shape refusal -- the shape the streaming and Responses surfaces
// receive, where the walk accounts through RecordErrorFromError. Those
// surfaces must skip the demotion exactly as the non-streaming ones skip
// RecordError.
func isAuthShapeError(err error) bool {
	var provErr *ProviderError
	if !errors.As(err, &provErr) {
		return false
	}
	return isAuthShapeFailure(provErr.StatusCode, provErr.Body)
}

// kiloAuthFixedRequest rebuilds req with the Kilo-correct credential shape
// (x-api-key, no Authorization) for the one retry after an auth-shape
// failure. It replays the body through GetBody; a request without one
// cannot be resent and returns nil.
func kiloAuthFixedRequest(req *http.Request) *http.Request {
	if req.GetBody == nil {
		return nil
	}
	body, err := req.GetBody()
	if err != nil {
		return nil
	}
	retry := req.Clone(req.Context())
	retry.Body = body
	retry.Header.Del("Authorization")
	retry.Header.Set("X-Api-Key", headerKeyValue(req))
	return retry
}

// headerKeyValue recovers the credential from a request built with the
// gateway's own shapes: the bare Authorization value, or the Bearer
// payload. It never invents one.
func headerKeyValue(req *http.Request) string {
	if v := req.Header.Get("X-Api-Key"); v != "" {
		return v
	}
	auth := req.Header.Get("Authorization")
	if strings.HasPrefix(auth, "Bearer ") {
		return strings.TrimPrefix(auth, "Bearer ")
	}
	return auth
}

// doWithAuthShapeRetry sends req once. On a 401/403 auth-shape refusal it
// resends the SAME request with the Kilo-correct shape (x-api-key, no
// Authorization) and returns that response in place -- the caller then
// sees either the retry's verdict or, when the retry also fails, a
// response the walk accounts as an ordinary failure. The first response
// is drained and closed. A failed rebuild falls through to the first
// response unchanged.
func (p *Proxy) doWithAuthShapeRetry(client *http.Client, req *http.Request) (*http.Response, error) {
	resp, err := p.doWithStaleRetry(client, req)
	if err != nil || resp == nil {
		return resp, err
	}
	if resp.StatusCode != 401 && resp.StatusCode != 403 {
		return resp, nil
	}
	// Peek at the refusal body without consuming the response the caller
	// may still report on the fallback path.
	bodyBytes, _ := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamErrorBytes))
	resp.Body.Close()
	if !isAuthShapeFailure(resp.StatusCode, bodyBytes) {
		resp.Body = io.NopCloser(bytes.NewReader(bodyBytes))
		return resp, nil
	}
	retry := kiloAuthFixedRequest(req)
	if retry == nil {
		resp.Body = io.NopCloser(bytes.NewReader(bodyBytes))
		return resp, nil
	}
	log.Printf("[debug] auth-shape retry: %s %s answered %d %s; resending with x-api-key",
		req.Method, req.URL.Redacted(), resp.StatusCode, truncateErrBytes(bodyBytes, 200))
	retryResp, retryErr := p.doWithStaleRetry(client, retry)
	if retryErr != nil {
		resp.Body = io.NopCloser(bytes.NewReader(bodyBytes))
		return resp, nil
	}
	return retryResp, nil
}

var ErrUpstreamSaturated = errors.New("upstream saturated")

// coalescedCall represents an in-flight request that other callers can wait on.
type coalescedCall struct {
	done   chan struct{}
	resp   *http.Response
	body   []byte
	err    error
	cancel context.CancelFunc
}

// coalesceKey computes a deduplication key for a request.
// It includes the body hash, endpoint, and whether it's a streaming request.
// SessionID is intentionally excluded to allow coalescing across sessions
// for identical read-only requests (e.g., same prompt to same model).
func (p *Proxy) coalesceKey(body []byte, endpoint ModelEndpoint, streaming bool) string {
	h := fnv.New64a()
	h.Write(body)
	h.Write([]byte(endpoint.Key()))
	if streaming {
		h.Write([]byte("stream"))
	}
	return strconv.FormatUint(h.Sum64(), 16)
}

// doCoalesced executes fn, sharing the result with any concurrent callers
// that have the same key. If another caller is already executing fn for the
// same key, this call waits for that result instead of re-executing.
func (p *Proxy) doCoalesced(ctx context.Context, key string, fn func(context.Context) (*http.Response, []byte, context.CancelFunc, error)) (*http.Response, []byte, context.CancelFunc, error) {
	p.coalesceMu.Lock()
	if existing, ok := p.coalescers[key]; ok {
		p.coalesceMu.Unlock()
		// Another call is in flight for this key - wait for its result.
		select {
		case <-existing.done:
			// Return a fresh response with copied body for each caller.
			if existing.err != nil {
				return nil, nil, func() {}, existing.err
			}
			// Create a new response with the cached body
			resp := &http.Response{
				Status:        existing.resp.Status,
				StatusCode:    existing.resp.StatusCode,
				Proto:         existing.resp.Proto,
				ProtoMajor:    existing.resp.ProtoMajor,
				ProtoMinor:    existing.resp.ProtoMinor,
				Header:        existing.resp.Header.Clone(),
				Body:          io.NopCloser(bytes.NewReader(existing.body)),
				ContentLength: existing.resp.ContentLength,
				Close:         false,
			}
			return resp, existing.body, func() {}, nil
		case <-ctx.Done():
			return nil, nil, func() {}, ctx.Err()
		}
	}
	// Create a new coalesced call
	childCtx, cancel := context.WithCancel(ctx)
	call := &coalescedCall{
		done:   make(chan struct{}),
		cancel: cancel,
	}
	p.coalescers[key] = call
	p.coalesceMu.Unlock()

	// Execute the request
	resp, body, fwdCancel, err := fn(childCtx)

	// Store result and notify waiters
	p.coalesceMu.Lock()
	call.resp = resp
	call.body = body
	call.err = err
	close(call.done)
	delete(p.coalescers, key)
	p.coalesceMu.Unlock()

	// Return a wrapper cancel that also cancels the child context
	combinedCancel := func() {
		cancel()
		if fwdCancel != nil {
			fwdCancel()
		}
	}
	return resp, body, combinedCancel, err
}

// acquireUpstream acquires one upstream attempt slot. release must be
// called (typically via defer) when the attempt completes. Returns an
// upstreamSlotWaitWithJitter returns the base 250ms wait duration with up to
// 25% random jitter to avoid thundering herds when many concurrent requests
// hit the upstream slot cap simultaneously.
func upstreamSlotWaitWithJitter() time.Duration {
	const base = 250 * time.Millisecond
	jitter := time.Duration(float64(base) * (0.75 + 0.5*rand.Float64()))
	if jitter < base {
		jitter = base
	}
	return jitter
}
func (p *Proxy) acquireUpstream(ctx context.Context) (func(), error) {
	if p == nil || p.upstreamSlots == nil {
		return func() {}, nil
	}
	select {
	case p.upstreamSlots <- struct{}{}:
		return func() { <-p.upstreamSlots }, nil
	default:
	}
	timer := time.NewTimer(upstreamSlotWaitWithJitter())
	defer timer.Stop()
	select {
	case p.upstreamSlots <- struct{}{}:
		return func() { <-p.upstreamSlots }, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		if p.metrics != nil {
			p.metrics.upstreamSaturatedTotal.Add(1)
		}
		return nil, ErrUpstreamSaturated
	}
}

// fastChunkContent appends the content and the reasoning text carried by one
// chat.completion.chunk to acc/reasoning, without the generic JSON decoder.
//
// The replay accumulator runs on every streamed event, and the generic decoder
// was the single most expensive thing in a streaming request: it walked the
// event through reflection and allocated a string for every field it read.
// This parser reads the shape every provider streams -- a "choices" array of
// objects with a "delta" object -- and reports false for anything else, so
// the caller falls back to the generic decoder and the result is the same.
//
// The reasoning fields are collected in the canonical order (reasoning_content,
// reasoning, reasoning_text) rather than the order they appear in, because
// that is the order the decoder used to read them in.
// fastChunkFold carries the not-yet-committed fold of one event: every
// write the fast walkers would make (content, reasoning, tool calls) is
// held here and committed by accumulateChunkPayload only after the
// whole event scanned clean. A mid-event bail then leaves acc/tcs/
// reasoning untouched, so the generic decoder's single fold cannot
// double-count -- the same deferral fastChunkDelta already applied to
// its own content (see the HELLOHELLO note there), lifted to event scope.
type fastChunkFold struct {
	// Content pieces in member order: unescaped spans point into the
	// payload (zero-copy); escaped pieces alias contentEsc, copied out
	// by the consumer (accumulateChunkPayload Write) before reset.
	// A strings.Builder per event would copy every plain chunk once
	// per event (the allocation ceiling test counts it).
	content   [][]byte
	reasoning strings.Builder
	toolCalls []toolDeltaFold
	// esc is the shared unescape scratch for this event's escaped
	// members, retained across events like content's capacity.
	esc []byte
	// contentEsc is the deferred escaped-content decode buffer,
	// separate from esc for the same reason eventFold keeps one:
	// the flush runs past intervening tool_calls decodes into esc.
	contentEsc []byte
}

func (f *fastChunkFold) reset() {
	f.content = f.content[:0]
	f.reasoning.Reset()
	f.toolCalls = f.toolCalls[:0]
	f.esc = f.esc[:0]
	f.contentEsc = f.contentEsc[:0]
}

func fastChunkContent(payload []byte, fold *fastChunkFold, reasoning *strings.Builder) bool {
	i := skipJSONSpace(payload, 0)
	if i >= len(payload) || payload[i] != '{' {
		return false
	}
	i++
	for {
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return false
		}
		if payload[i] == '}' {
			return true
		}
		if payload[i] != '"' {
			return false
		}
		keyStart := i
		keyEnd, ok := scanJSONString(payload, i)
		if !ok {
			return false
		}
		key := payload[keyStart+1 : keyEnd-1]
		i = skipJSONSpace(payload, keyEnd)
		if i >= len(payload) || payload[i] != ':' {
			return false
		}
		i = skipJSONSpace(payload, i+1)
		if len(key) == 7 && key[0] == 'c' && string(key) == "choices" {
			end, ok := fastChunkChoices(payload, i, fold, reasoning)
			if !ok {
				return false
			}
			i = end
		} else {
			end, ok := scanJSONValue(payload, i)
			if !ok {
				return false
			}
			i = end
		}
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return false
		}
		switch payload[i] {
		case ',':
			i++
		case '}':
			return true
		default:
			return false
		}
	}
}

// fastChunkChoices walks the choices array of a chunk.
func fastChunkChoices(payload []byte, i int, fold *fastChunkFold, reasoning *strings.Builder) (int, bool) {
	if i >= len(payload) || payload[i] != '[' {
		return 0, false
	}
	i++
	for {
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false
		}
		if payload[i] == ']' {
			return i + 1, true
		}
		end, ok := fastChunkChoice(payload, i, fold, reasoning)
		if !ok {
			return 0, false
		}
		i = skipJSONSpace(payload, end)
		if i >= len(payload) {
			return 0, false
		}
		switch payload[i] {
		case ',':
			i++
		case ']':
			return i + 1, true
		default:
			return 0, false
		}
	}
}

// fastChunkChoice walks one choice object and reads its delta.
func fastChunkChoice(payload []byte, i int, fold *fastChunkFold, reasoning *strings.Builder) (int, bool) {
	if i >= len(payload) || payload[i] != '{' {
		return 0, false
	}
	i++
	for {
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false
		}
		if payload[i] == '}' {
			return i + 1, true
		}
		if payload[i] != '"' {
			return 0, false
		}
		keyStart := i
		keyEnd, ok := scanJSONString(payload, i)
		if !ok {
			return 0, false
		}
		key := payload[keyStart+1 : keyEnd-1]
		i = skipJSONSpace(payload, keyEnd)
		if i >= len(payload) || payload[i] != ':' {
			return 0, false
		}
		i = skipJSONSpace(payload, i+1)
		if len(key) == 5 && key[0] == 'd' && string(key) == "delta" {
			end, ok := fastChunkDelta(payload, i, fold, reasoning)
			if !ok {
				return 0, false
			}
			i = end
		} else {
			end, ok := scanJSONValue(payload, i)
			if !ok {
				return 0, false
			}
			i = end
		}
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false
		}
		switch payload[i] {
		case ',':
			i++
		case '}':
			return i + 1, true
		default:
			return 0, false
		}
	}
}

// fastChunkDelta reads one delta object into the event fold: content,
// reasoning text, and tool calls. Writes stay inside fold (contentSpan
// points into payload, valid for the caller's commit) until the whole
// event scans clean -- see fastChunkFold. A shape the walker cannot
// read bails write-free to the generic decoder.
func fastChunkDelta(payload []byte, i int, fold *fastChunkFold, reasoning *strings.Builder) (int, bool) {
	if i >= len(payload) || payload[i] != '{' {
		return 0, false
	}
	i++
	var contentSpan []byte
	escStart := len(fold.contentEsc)
	var reasoningContent, reasoningField, reasoningText []byte
	flush := func() {
		if esc := fold.contentEsc[escStart:]; len(esc) > 0 {
			fold.content = append(fold.content, esc)
		} else if len(contentSpan) > 0 {
			fold.content = append(fold.content, contentSpan)
		}
		if reasoning != nil {
			fold.reasoning.WriteString(rawReasoningText(reasoningContent))
			fold.reasoning.WriteString(rawReasoningText(reasoningField))
			fold.reasoning.WriteString(rawReasoningText(reasoningText))
		}
	}
	for {
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false
		}
		if payload[i] == '}' {
			flush()
			return i + 1, true
		}
		if payload[i] != '"' {
			return 0, false
		}
		keyStart := i
		keyEnd, ok := scanJSONString(payload, i)
		if !ok {
			return 0, false
		}
		key := payload[keyStart+1 : keyEnd-1]
		i = skipJSONSpace(payload, keyEnd)
		if i >= len(payload) || payload[i] != ':' {
			return 0, false
		}
		i = skipJSONSpace(payload, i+1)
		switch {
		case len(key) == 7 && key[0] == 'c' && string(key) == "content":
			if i < len(payload) && payload[i] == '"' {
				text, escaped, end, ok := fastJSONString(payload, i)
				if !ok {
					return 0, false
				}
				if escaped {
					b, uok := unescapeJSONStringInto(fold.contentEsc[:escStart], payload, i, end)
					if !uok {
						return 0, false
					}
					fold.contentEsc = b
				} else {
					contentSpan = text
				}
				i = end
				break
			}
			if i < len(payload) && payload[i] == 'n' {
				end, ok := scanJSONValue(payload, i)
				if !ok {
					return 0, false
				}
				i = end
				break
			}
			return 0, false
		case len(key) == 17 && key[0] == 'r' && string(key) == "reasoning_content":
			end, ok := scanJSONValue(payload, i)
			if !ok {
				return 0, false
			}
			reasoningContent = payload[i:end]
			i = end
		case len(key) == 9 && key[0] == 'r' && string(key) == "reasoning":
			end, ok := scanJSONValue(payload, i)
			if !ok {
				return 0, false
			}
			reasoningField = payload[i:end]
			i = end
		case len(key) == 14 && key[0] == 'r' && string(key) == "reasoning_text":
			end, ok := scanJSONValue(payload, i)
			if !ok {
				return 0, false
			}
			reasoningText = payload[i:end]
			i = end
		case len(key) == 10 && key[0] == 't' && string(key) == "tool_calls":
			// Fold the deltas structurally instead of bailing: the
			// Round 20 merge readers already prove this shape, and
			// folding here means the accumulator never full-decodes a
			// tool-bearing chunk. Anything they decline bails to the
			// decoder with fold untouched (writes are deferred).
			te, tok := scanToolCallsForMerge(payload, i, &fold.toolCalls, &fold.esc)
			if !tok {
				return 0, false
			}
			i = te
		default:
			end, ok := scanJSONValue(payload, i)
			if !ok {
				return 0, false
			}
			i = end
		}
		i = skipJSONSpace(payload, i)
		if i >= len(payload) {
			return 0, false
		}
		switch payload[i] {
		case ',':
			i++
		case '}':
			flush()
			return i + 1, true
		default:
			return 0, false
		}
	}
}

// fastJSONString returns the bytes of the JSON string at payload[i] without
// its quotes, and whether it carries an escape sequence.
func fastJSONString(payload []byte, i int) ([]byte, bool, int, bool) {
	if i >= len(payload) || payload[i] != '"' {
		return nil, false, 0, false
	}
	end, escaped, ok := scanJSONStringFact(payload, i)
	if !ok {
		return nil, false, 0, false
	}
	raw := payload[i+1 : end-1]
	return raw, escaped, end, true
}
