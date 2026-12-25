package main

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"
)

// Responses streaming event names, per the Open Responses spec. The gateway
// emits these in place of the Chat Completions `chat.completion.chunk` shape
// the upstream produces.
const (
	evResponseCreated       = "response.created"
	evResponseInProgress    = "response.in_progress"
	evOutputItemAdded       = "response.output_item.added"
	evOutputTextDelta       = "response.output_text.delta"
	evOutputTextDone        = "response.output_text.done"
	evOutputItemDone        = "response.output_item.done"
	evContentPartAdded      = "response.content_part.added"
	evContentPartDone       = "response.content_part.done"
	evResponseCompleted     = "response.completed"
	evResponseIncomplete    = "response.incomplete"
	evResponseFailed        = "response.failed"
	evError                 = "error"
	evFunctionCallArgsDelta = "response.function_call_arguments.delta"
	evFunctionCallArgsDone  = "response.function_call_arguments.done"
)

// responsesStreamWriter translates an upstream Chat Completions SSE stream
// into Responses events on the client connection.
//
// The upstream is a Chat Completions endpoint, so its deltas arrive as
// `choices[].delta.content` and `choices[].delta.tool_calls`. We emit a
// lifecycle envelope (response.created -> output_item.added ->
// content_part.added -> deltas -> done -> output_item.done ->
// response.completed) around the text we forward.
//
// Error handling mirrors the chat stream path: the first real token is
// buffered, so an error that arrives before any content produces no client
// output and the caller can fall back to the next model with nothing
// half-written.
type responsesStreamWriter struct {
	w        io.Writer
	flusher  flushWriter
	respID   string
	model    string
	created  int64
	seq      int
	msgID    string
	itemOpen bool
	sawText  bool
	acc      strings.Builder
	// usage holds the completion tokens reported by an upstream usage event.
	// It is accumulated here (rather than returned by value) because
	// translateChatSSE returns three values already and a fourth would make
	// every call site misorder them; the field also survives the fallback
	// path, where a second attempt's usage must overwrite rather than add to
	// the first — see setUsage.
	usage int
	// frame is the reused emit scratch: one buffer holds the framing and
	// the payload of the next event, so a text delta costs no allocation.
	frame []byte
	// textPrefix holds the constant half of a text-delta frame: the
	// whole frame up to (but excluding) the varying sequence number,
	// plus everything from the sequence number's terminator through the
	// "delta": label. emitTextDelta copies textPrefix[:cut], appends the
	// sequence number digits, then appends textPrefix[cut:], so the
	// per-delta frame rebuild appends one constant run instead of
	// re-encoding the "event:"/"data:"/"type" literals and the
	// (stream-stable) item_id on every delta. The sequence number digits
	// and the JSON-encoded delta text are the only per-delta bytes.
	// Built lazily on the first text delta, after itemID has minted
	// msgID, so it is in lockstep with the writer's lifetime (the
	// writer is per-attempt and single-goroutine).
	textPrefix []byte
	textCut    int
	// frameSlot is the pooled holder backing frame, so recycling commits
	// the grown slice back without a fresh pointer. nil for a writer
	// whose frame was never drawn from the pool (or was already returned).
	frameSlot *responsesFrame
	// fcIDs holds finish's minted fc ids (one per tool call) so they
	// are reused across appended/args-done/done and the terminal
	// frame without a per-call string copy.
	fcIDs [][]byte
	// onProgress is called once when the first text delta is emitted, so the
	// caller can reset its interruption budget (markProgress).
	onProgress func()
	// reasoning accumulates the model's reasoning content for Command Code
	// fallback replay. It is populated by translateChatSSE when a model
	// emits reasoning_content deltas.
	reasoning strings.Builder
}

// setUsage records the upstream-reported completion token count. It replaces
// rather than accumulates: when a stream falls back to the next model, the
// token count belongs to whichever attempt finally succeeded, and adding
// aborted attempts' tokens would inflate the speed leaderboard with output
// the client never received.
func (s *responsesStreamWriter) setUsage(n int) {
	if n > 0 {
		s.usage = n
	}
}

// flushWriter is the subset of http.Flusher the writer needs, so tests can
// pass a stub.
type flushWriter interface{ Flush() }

// responsesAttemptBufPool recycles the in-memory attempt buffer the two
// Responses streaming surfaces translate into before replaying it to the
// client (responses_api.go, responses_ws.go). A strings.Builder could not
// be recycled: Reset() drops its buffer outright, so every attempt re-paid
// the doubling ladder from 512 with a full-prefix copy at every step. On
// the tool-call translation profile that ladder was 78% of the allocation
// bytes; pooled, a warm attempt reuses a buffer already at the reply's
// size. The buffer never outlives its replay: the bytes are written to the
// client (or framed onto the socket) before the Put.
var responsesAttemptBufPool = sync.Pool{
	New: func() any { return new(bytes.Buffer) },
}

// responsesAttemptBufMaxCap bounds what a pooled buffer may retain between
// requests: a megabyte-scale reply goes back to the allocator rather than
// pinning that capacity for the lifetime of the pool.
const responsesAttemptBufMaxCap = 1 << 20

func responsesAttemptBufGet() *bytes.Buffer {
	return responsesAttemptBufPool.Get().(*bytes.Buffer)
}

func responsesAttemptBufPut(b *bytes.Buffer) {
	if b.Cap() <= responsesAttemptBufMaxCap {
		b.Reset()
		responsesAttemptBufPool.Put(b)
	}
}

// respTCIndexPool recycles the per-stream tool-call index map, the twin of
// the chat path's streamTCIndexPool (proxy.go). It is PROMOTION-gated the
// same way: scanRespToolCalls draws it from the pool on the first tool call
// a chunk carries and the translator returns it cleared once per stream, so
// the bucket array is the capacity being kept and a content-only stream
// never builds a map at all. A map that grew past maxRecycledMapLen came
// from a pathological turn and is dropped to the GC instead of pinned.
var respTCIndexPool = sync.Pool{
	New: func() any { return map[int]int{} },
}

func respTCIndexGet() map[int]int {
	m := respTCIndexPool.Get().(map[int]int)
	clear(m)
	return m
}

func respTCIndexPut(m map[int]int) {
	if m == nil || len(m) > maxRecycledMapLen {
		return
	}
	clear(m)
	respTCIndexPool.Put(m)
}

// responsesFramePool recycles the writer's frame buffer across attempts. The
// frame is dead the moment an emit writes it out -- every emit commits the
// grown slice back and flushes before returning -- so a stream only needs one
// for its whole life, and the next stream needs one of the same shape. On the
// Responses profile that was the constructor's 512-byte warm frame plus every
// grow it paid afterwards (measured 2026-12-16: 10.1MB, 28% of allocation
// space), the largest single cut left on this path. The chat side has shipped
// the same pool for its [DONE]-time frame since Round 105 (terminalFramePool).
// newResponsesFramePool builds a frame pool. A function, and the pool a
// pointer, so a test can swap in a fresh empty pool and still get the same New
// behaviour: sync.Pool carries a noCopy lock, so a value pool cannot be saved
// and restored by assignment (go vet's copylocks rejects it).
func newResponsesFramePool() *sync.Pool {
	return &sync.Pool{New: func() any { return &responsesFrame{buf: make([]byte, 0, 512)} }}
}

var responsesFramePool = newResponsesFramePool()

// maxResponsesFrameCap bounds what the pool may retain between requests: a
// pathological terminal frame goes back to the allocator rather than pinning
// that capacity for the lifetime of the pool (mirrors
// responsesAttemptBufMaxCap's reasoning).
const maxResponsesFrameCap = 64 * 1024

// responsesFrame is the pool's holder. A slot, not a bare slice, because the
// frame grows through reserveFrame into a NEW array: the slot is where the
// grown slice is committed back on the way out, so recycling needs no fresh
// pointer allocation of its own.
type responsesFrame struct{ buf []byte }

// responsesFrameGet draws a frame and its slot. The frame comes back empty
// (a recycled value must be indistinguishable from a fresh one) while its
// capacity rides along, which is the whole point of the pool.
func responsesFrameGet() ([]byte, *responsesFrame) {
	h := responsesFramePool.Get().(*responsesFrame)
	h.buf = h.buf[:0]
	return h.buf, h
}

// responsesFramePut returns a slot. An oversized frame is dropped: cap is the
// only thing the pool retains, so a megabyte-scale reply must not be pinned.
func responsesFramePut(h *responsesFrame) {
	if h == nil || cap(h.buf) == 0 || cap(h.buf) > maxResponsesFrameCap {
		return
	}
	responsesFramePool.Put(h)
}

// pooledBufString views a pooled attempt buffer without copying it,
// mirroring the zero-copy views responses_stream.go already takes of its
// string fields. The view is valid until the buffer is written again or
// reset, so callers consume it (re-frame / write) before the Put.
func pooledBufString(b *bytes.Buffer) string {
	if b.Len() == 0 {
		return ""
	}
	return unsafe.String(&b.Bytes()[0], b.Len())
}

// newResponsesStreamWriter starts a Responses stream: it writes the
// response.created event and the response.in_progress event, so the client can
// attach deltas to a known response from the first token.
//
// Lifecycle events are emitted here, once. Callers that buffer an attempt
// construct the writer up front and must NOT open a second one per attempt,
// or the client sees two response.created events for one response.
func newResponsesStreamWriter(w io.Writer, flusher flushWriter, logicalModel string) *responsesStreamWriter {
	// Warm the reused frame buffer to a delta frame's size so the
	// per-delta append ladder does not re-double from the skeleton
	// frames' capacity on every stream (845MB/74.7% of alloc space
	// on the tool-bearing profile was growSlice under the emits). The
	// buffer now rides in responsesFramePool, so a steady state keeps
	// the capacity the last stream needed.
	frame, slot := responsesFrameGet()
	s := &responsesStreamWriter{
		w:         w,
		flusher:   flusher,
		respID:    responseIDPrefix + newCorrelationID(""),
		model:     logicalModel,
		created:   time.Now().Unix(),
		frame:     frame,
		frameSlot: slot,
	}
	s.emitSkeleton(evResponseCreated, "in_progress", nil)
	s.emitSkeleton(evResponseInProgress, "in_progress", nil)
	return s
}

// recycleFrame returns the writer's frame to its pool slot and drops the
// writer's reference. It is called once the attempt's translation is done
// (streamResponsesAttempt defers it): every emit writes the frame out before
// returning and finish is the last one, so nothing reads it afterwards -- the
// caller keeps only attempt.sawText and attempt.usage. Idempotent, and a
// writer whose frame was never pooled (a directly constructed test writer, or
// an already recycled one) does nothing. Nil-ing the reference is load
// bearing: a stray later emit appends into a fresh array rather than into a
// frame another stream now owns.
func (s *responsesStreamWriter) recycleFrame() {
	if s.frameSlot == nil {
		return
	}
	s.commitFrame()
	responsesFramePut(s.frameSlot)
	s.frameSlot = nil
	s.frame = nil
}

// commitFrame writes the writer's current frame back into its slot, so the
// capacity the stream grew it to is what the pool retains. Split out of
// recycleFrame because it is the one step of the recycle that is a CONTRACT and
// the one that sync.Pool cannot be asked to demonstrate: Put drops a frame at
// random under the race detector (1 in 4) and Get is entitled to ignore the
// pool entirely, so "the growth rode along" is unobservable through the pool --
// see TestResponsesAttemptBufPoolKeepsCapacity for the same ruling on the
// attempt buffer.
func (s *responsesStreamWriter) commitFrame() {
	s.frameSlot.buf = s.frame
}

// reserveFrame grows the reused frame to need when it is short, the single
// allocation emitTerminalBytes pays for the terminal frame.
// The old buffer is dropped rather than copied because it is empty here --
// the previous event was already written out -- so the capacity being kept
// is the one the next event needs.
func (s *responsesStreamWriter) reserveFrame(need int) {
	if need > cap(s.frame) {
		s.frame = make([]byte, 0, need)
	}
}

// respSkeleton is the response object embedded in lifecycle events.
type respSkeleton struct {
	ID        string     `json:"id"`
	Object    string     `json:"object"`
	CreatedAt int64      `json:"created_at"`
	Status    string     `json:"status"`
	Model     string     `json:"model"`
	Output    []item     `json:"output"`
	Usage     *respUsage `json:"usage,omitempty"`
	Error     *respError `json:"error,omitempty"`
}

// skeleton builds the response object embedded in lifecycle events. It
// carries just enough for a client to correlate events; the terminal event
// carries the full output.
func (s *responsesStreamWriter) skeleton(status string) respSkeleton {
	return respSkeleton{
		ID:        s.respID,
		Object:    "response",
		CreatedAt: s.created,
		Status:    status,
		Model:     s.model,
		Output:    []item{},
	}
}

// respEventBase is the envelope every Responses event carries: its
// `type` and `sequence_number`. Payloads embed it as the first fields,
// exactly where the old map emit put them in sorted-key order; JSON
// object key order is not semantic for any consumer here.
type respEventBase struct {
	Type           string `json:"type"`
	SequenceNumber int    `json:"sequence_number"`
}

// emit writes one Responses SSE event. The event name goes in the `event:`
// field and the payload in `data:`, matching the spec's framing; a `sequence_number`
// is included so a client can detect gaps.
//
// The old emit took a map[string]any and marshaled it: a fresh map, two
// interface boxes per key, and a reflection walk per event -- about half
// the translate path's allocations. Callers now pass a typed payload
// whose first field is respEventBase; emit stamps the type and sequence
// number onto it through the small stamp interface instead of mutating
// a map. Marshal output is byte-identical to the map's for the same
// field set: encoding/json sorts map keys, and the struct field order
// below reproduces that order for every payload shape emitted here.
//
// The typed payloads below encode themselves with appendEventJSON: the
// reflection marshal allocated a fresh buffer and walked the struct per
// event, which was the translate path's largest remaining allocation
// (one marshal + one framing buffer per text delta). Encoding straight
// into the reused frame buffer removes both.
func (s *responsesStreamWriter) emit(name string, payload any) {
	stamp, ok := payload.(interface{ stampEvent(string, int) })
	if !ok {
		return
	}
	stamp.stampEvent(name, s.seq)
	s.seq++
	enc, isEnc := payload.(interface{ appendEventJSON([]byte) []byte })
	frame := s.frame[:0]
	frame = append(frame, "event: "...)
	frame = append(frame, name...)
	frame = append(frame, "\ndata: "...)
	if isEnc {
		frame = enc.appendEventJSON(frame)
	} else {
		blob, err := json.Marshal(payload)
		if err != nil {
			return
		}
		frame = append(frame, blob...)
	}
	frame = append(frame, "\n\n"...)
	s.frame = frame
	if _, err := s.w.Write(frame); err != nil {
		return
	}
	s.flusher.Flush()
}

// Typed emit payloads. Each embeds respEventBase first, so the envelope
// marshals exactly as the map emit wrote it (sorted keys put
// "sequence_number" and "type" last in the old maps; struct order puts
// them first here -- JSON object order is not semantic, and every
// consumer of these events parses them).
type respItemEvent struct {
	respEventBase
	OutputIndex int  `json:"output_index"`
	Item        item `json:"item"`
}

type respItemIDEvent struct {
	respEventBase
	ItemID    string      `json:"item_id"`
	Part      contentPart `json:"part"`
	PartIndex int         `json:"part_index"`
}

type respTextDeltaEvent struct {
	respEventBase
	ItemID string `json:"item_id"`
	Delta  string `json:"delta"`
}

type respTextDoneEvent struct {
	respEventBase
	ItemID string `json:"item_id"`
	Text   string `json:"text"`
}

type respArgsDoneEvent struct {
	respEventBase
	ItemID    string `json:"item_id"`
	CallID    string `json:"call_id"`
	Name      string `json:"name"`
	Arguments string `json:"arguments"`
}

type respLifecycleEvent struct {
	respEventBase
	Response respSkeleton `json:"response"`
}

func (e *respEventBase) stampEvent(name string, seq int) {
	e.Type = name
	e.SequenceNumber = seq
}

// appendEventJSON writes the envelope head shared by every payload:
// {"type":...,"sequence_number":N
func (e respEventBase) appendEventJSON(dst []byte) []byte {
	dst = append(dst, `{"type":`...)
	dst = appendJSONString(dst, e.Type)
	dst = append(dst, `,"sequence_number":`...)
	dst = strconv.AppendInt(dst, int64(e.SequenceNumber), 10)
	return dst
}

// appendContentPartJSON encodes one content part exactly as the struct
// marshals: type always, text and image_url only when non-empty.
func appendContentPartJSON(dst []byte, p contentPart) []byte {
	dst = append(dst, `{"type":`...)
	dst = appendJSONString(dst, p.Type)
	if p.Text != "" {
		dst = append(dst, `,"text":`...)
		dst = appendJSONString(dst, p.Text)
	}
	if p.ImageURL != "" {
		dst = append(dst, `,"image_url":`...)
		dst = appendJSONString(dst, string(p.ImageURL))
	}
	return append(dst, '}')
}

func appendItemJSON(dst []byte, it item) []byte {
	dst = append(dst, `{"type":`...)
	dst = appendJSONString(dst, it.Type)
	if it.ID != "" {
		dst = append(dst, `,"id":`...)
		dst = appendJSONString(dst, it.ID)
	}
	if it.Role != "" {
		dst = append(dst, `,"role":`...)
		dst = appendJSONString(dst, it.Role)
	}
	if len(it.Content) > 0 {
		dst = append(dst, `,"content":[`...)
		for i, p := range it.Content {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendContentPartJSON(dst, p)
		}
		dst = append(dst, ']')
	}
	if it.CallID != "" {
		dst = append(dst, `,"call_id":`...)
		dst = appendJSONString(dst, it.CallID)
	}
	if it.Name != "" {
		dst = append(dst, `,"name":`...)
		dst = appendJSONString(dst, it.Name)
	}
	if it.Arguments != "" {
		dst = append(dst, `,"arguments":`...)
		dst = appendJSONString(dst, it.Arguments)
	}
	if it.Output != "" {
		dst = append(dst, `,"output":`...)
		dst = appendJSONString(dst, it.Output)
	}
	return append(dst, '}')
}

// appendCallIDJSON encodes one function_call item's call_id field:
// firstNonEmpty(tc.idB, fmt.Sprintf("call_%d", i)) without materializing
// tc.idB as a string (or paying Sprintf when an id is present, which the
// eager firstNonEmpty argument evaluation used to do for every call).
func appendCallIDJSON(dst []byte, idB []byte, i int) []byte {
	if len(idB) > 0 {
		return appendJSONBytesString(dst, idB)
	}
	dst = append(dst, `"call_`...)
	dst = strconv.AppendInt(dst, int64(i), 10)
	return append(dst, '"')
}

func intDigits(n int64) int {
	digits := 1
	if n < 0 {
		digits++ // the minus sign
		n = -n
	}
	for n >= 10 {
		digits++
		n /= 10
	}
	return digits
}

func jsonEncodedLen(b []byte) int {
	n := 2 + len(b)
	for _, c := range b {
		switch {
		case c == '"' || c == '\\' || c == '\n' || c == '\r' || c == '\t' || c == '\b' || c == '\f':
			n++
		case c < 0x20:
			n += 5
		}
	}
	return n
}

func jsonEncodedStrLen(s string) int {
	n := 2 + len(s)
	for i := 0; i < len(s); i++ {
		switch c := s[i]; {
		case c == '"' || c == '\\' || c == '\n' || c == '\r' || c == '\t' || c == '\b' || c == '\f':
			n++
		case c < 0x20:
			n += 5
		}
	}
	return n
}

func callIDJSONLen(idB []byte, i int) int {
	if len(idB) > 0 {
		return jsonEncodedLen(idB)
	}
	return len(`"call_`) + intDigits(int64(i)) + 1
}

func contentPartJSONLen(p contentPart) int {
	n := len(`{"type":`) + jsonEncodedStrLen(p.Type)
	if p.Text != "" {
		n += len(`,"text":`) + jsonEncodedStrLen(p.Text)
	}
	if p.ImageURL != "" {
		n += len(`,"image_url":`) + jsonEncodedStrLen(string(p.ImageURL))
	}
	return n + 1
}

func itemJSONLen(it item) int {
	n := len(`{"type":`) + jsonEncodedStrLen(it.Type)
	if it.ID != "" {
		n += len(`,"id":`) + jsonEncodedStrLen(it.ID)
	}
	if it.Role != "" {
		n += len(`,"role":`) + jsonEncodedStrLen(it.Role)
	}
	if len(it.Content) > 0 {
		n += len(`,"content":[`)
		for i, p := range it.Content {
			if i > 0 {
				n++
			}
			n += contentPartJSONLen(p)
		}
		n += len("]")
	}
	if it.CallID != "" {
		n += len(`,"call_id":`) + jsonEncodedStrLen(it.CallID)
	}
	if it.Name != "" {
		n += len(`,"name":`) + jsonEncodedStrLen(it.Name)
	}
	if it.Arguments != "" {
		n += len(`,"arguments":`) + jsonEncodedStrLen(it.Arguments)
	}
	if it.Output != "" {
		n += len(`,"output":`) + jsonEncodedStrLen(it.Output)
	}
	return n + 1
}

func functionCallItemJSONLen(tc streamToolCall, itemID []byte, n int) int {
	total := len(`{"type":"function_call","id":`) + jsonEncodedLen(itemID)
	total += len(`,"call_id":`) + callIDJSONLen(tc.idB, n)
	if len(tc.nameB) > 0 {
		total += len(`,"name":`) + jsonEncodedLen(tc.nameB)
	}
	if len(tc.argsB) > 0 {
		total += len(`,"arguments":`) + jsonEncodedLen(tc.argsB)
	}
	return total + 1
}

// appendFunctionCallItemJSON encodes a function_call item exactly as
// appendItemJSON does for a Type=="function_call" item, reading the
// accumulator's byte fields directly. The field order and omission
// rules are appendItemJSON's: type, id, call_id (firstNonEmpty
// fallback included), name and arguments, the last two omitted when
// empty; role/content/output never appear on a tool-call item.
func appendFunctionCallItemJSON(dst []byte, tc streamToolCall, itemID []byte, n int) []byte {
	dst = append(dst, `{"type":"function_call","id":`...)
	dst = appendJSONBytesString(dst, itemID)
	dst = append(dst, `,"call_id":`...)
	dst = appendCallIDJSON(dst, tc.idB, n)
	if len(tc.nameB) > 0 {
		dst = append(dst, `,"name":`...)
		dst = appendJSONBytesString(dst, tc.nameB)
	}
	if len(tc.argsB) > 0 {
		dst = append(dst, `,"arguments":`...)
		dst = appendJSONBytesString(dst, tc.argsB)
	}
	return append(dst, '}')
}

func appendRespSkeletonJSON(dst []byte, sk respSkeleton) []byte {
	dst = append(dst, `{"id":`...)
	dst = appendJSONString(dst, sk.ID)
	dst = append(dst, `,"object":`...)
	dst = appendJSONString(dst, sk.Object)
	dst = append(dst, `,"created_at":`...)
	dst = strconv.AppendInt(dst, sk.CreatedAt, 10)
	dst = append(dst, `,"status":`...)
	dst = appendJSONString(dst, sk.Status)
	dst = append(dst, `,"model":`...)
	dst = appendJSONString(dst, sk.Model)
	dst = append(dst, `,"output":[`...)
	for i, it := range sk.Output {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = appendItemJSON(dst, it)
	}
	dst = append(dst, ']')
	if sk.Usage != nil {
		dst = append(dst, `,"usage":{"input_tokens":`...)
		dst = strconv.AppendInt(dst, int64(sk.Usage.InputTokens), 10)
		dst = append(dst, `,"output_tokens":`...)
		dst = strconv.AppendInt(dst, int64(sk.Usage.OutputTokens), 10)
		dst = append(dst, `,"total_tokens":`...)
		dst = strconv.AppendInt(dst, int64(sk.Usage.TotalTokens), 10)
		dst = append(dst, '}')
	}
	if sk.Error != nil {
		dst = append(dst, `,"error":{"code":`...)
		dst = appendJSONString(dst, sk.Error.Code)
		dst = append(dst, `,"message":`...)
		dst = appendJSONString(dst, sk.Error.Message)
		dst = append(dst, `,"type":`...)
		dst = appendJSONString(dst, sk.Error.Type)
		dst = append(dst, '}')
	}
	return append(dst, '}')
}

func (e *respItemEvent) appendEventJSON(dst []byte) []byte {
	dst = e.respEventBase.appendEventJSON(dst)
	dst = append(dst, `,"output_index":`...)
	dst = strconv.AppendInt(dst, int64(e.OutputIndex), 10)
	dst = append(dst, `,"item":`...)
	dst = appendItemJSON(dst, e.Item)
	return append(dst, '}')
}

func (e *respItemIDEvent) appendEventJSON(dst []byte) []byte {
	dst = e.respEventBase.appendEventJSON(dst)
	dst = append(dst, `,"item_id":`...)
	dst = appendJSONString(dst, e.ItemID)
	dst = append(dst, `,"part":`...)
	dst = appendContentPartJSON(dst, e.Part)
	dst = append(dst, `,"part_index":`...)
	dst = strconv.AppendInt(dst, int64(e.PartIndex), 10)
	return append(dst, '}')
}

func (e *respTextDeltaEvent) appendEventJSON(dst []byte) []byte {
	dst = e.respEventBase.appendEventJSON(dst)
	dst = append(dst, `,"item_id":`...)
	dst = appendJSONString(dst, e.ItemID)
	dst = append(dst, `,"delta":`...)
	if e.Delta != "" {
		dst = appendJSONEncoded(dst, unsafe.Slice(unsafe.StringData(e.Delta), len(e.Delta)))
	} else {
		dst = append(dst, '"', '"')
	}
	return append(dst, '}')
}

func (e *respTextDoneEvent) appendEventJSON(dst []byte) []byte {
	dst = e.respEventBase.appendEventJSON(dst)
	dst = append(dst, `,"item_id":`...)
	dst = appendJSONString(dst, e.ItemID)
	dst = append(dst, `,"text":`...)
	dst = appendJSONString(dst, e.Text)
	return append(dst, '}')
}

func (e *respArgsDoneEvent) appendEventJSON(dst []byte) []byte {
	dst = e.respEventBase.appendEventJSON(dst)
	dst = append(dst, `,"item_id":`...)
	dst = appendJSONString(dst, e.ItemID)
	dst = append(dst, `,"call_id":`...)
	dst = appendJSONString(dst, e.CallID)
	dst = append(dst, `,"name":`...)
	dst = appendJSONString(dst, e.Name)
	dst = append(dst, `,"arguments":`...)
	dst = appendJSONString(dst, e.Arguments)
	return append(dst, '}')
}

func (e *respLifecycleEvent) appendEventJSON(dst []byte) []byte {
	dst = e.respEventBase.appendEventJSON(dst)
	dst = append(dst, `,"response":`...)
	dst = appendRespSkeletonJSON(dst, e.Response)
	return append(dst, '}')
}

// appendJSONBytesString appends b as a JSON string (HTML escaping off),
// exactly as appendJSONString does for string(b) -- but without
// materializing b as a string first. finish's tool-call events encode the
// accumulator's []byte fields directly through this, so no per-call
// string copies are made just to re-encode them.
func appendJSONBytesString(dst, b []byte) []byte {
	if len(b) == 0 {
		return append(dst, '"', '"')
	}
	return appendJSONEncoded(dst, b)
}

// newCorrelationIDBytes is newCorrelationID's byte-native twin: the
// same "stem_" + 16-hex-bytes shape, minted straight into a []byte so
// finish's tool-call events never materialize the id as a string just
// to re-encode it (output's item keeps string(itemID) once, as before).
// The RNG-failure fallback matches randomHex's: sixteen '0's.
// newCorrelationIDBytesInto mints into a caller-owned scratch slot
// (capacity reused across finish calls), so a warm writer pays no
// allocation per fc id. Shape and RNG-failure fallback match
// newCorrelationIDBytes exactly.
func newCorrelationIDBytesInto(dst []byte, stem string) []byte {
	if stem == "" {
		stem = "resp"
	}
	dst = dst[:0]
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		dst = append(dst, stem...)
		dst = append(dst, '_')
		for i := 0; i < 16; i++ {
			dst = append(dst, '0')
		}
		return dst
	}
	dst = append(dst, stem...)
	dst = append(dst, '_')
	var hexbuf [16]byte
	hex.Encode(hexbuf[:], raw[:])
	return append(dst, hexbuf[:]...)
}

func newCorrelationIDBytes(stem string) []byte {
	if stem == "" {
		stem = "resp"
	}
	var raw [8]byte
	if _, err := rand.Read(raw[:]); err != nil {
		b := make([]byte, 0, len(stem)+1+16)
		b = append(b, stem...)
		b = append(b, '_')
		for i := 0; i < 16; i++ {
			b = append(b, '0')
		}
		return b
	}
	dst := make([]byte, 0, len(stem)+1+16)
	dst = append(dst, stem...)
	dst = append(dst, '_')
	var hexbuf [16]byte
	hex.Encode(hexbuf[:], raw[:])
	return append(dst, hexbuf[:]...)
}

// emitFunctionCallItem streams a response.output_item.added/.done
// event for one tool call straight into the reused frame buffer.
// It is finish's tool-call envelope: routing a fresh respItemEvent
// through emit's any payload boxed it per event, for an item the
// hand encoder already writes. The prefix and suffix frames are
// byte-identical to emit's; the item body is
// appendFunctionCallItemJSON's.
func (s *responsesStreamWriter) emitFunctionCallItem(name string, outputIndex int, tc streamToolCall, itemID []byte, n int) {
	frame := s.frame[:0]
	frame = append(frame, "event: "...)
	frame = append(frame, name...)
	frame = append(frame, "\ndata: "...)
	frame = append(frame, `{"type":`...)
	frame = appendJSONString(frame, name)
	frame = append(frame, `,"sequence_number":`...)
	frame = strconv.AppendInt(frame, int64(s.seq), 10)
	s.seq++
	frame = append(frame, `,"output_index":`...)
	frame = strconv.AppendInt(frame, int64(outputIndex), 10)
	frame = append(frame, `,"item":`...)
	frame = appendFunctionCallItemJSON(frame, tc, itemID, n)
	frame = append(frame, '}', '\n', '\n')
	s.frame = frame
	if _, err := s.w.Write(frame); err == nil {
		s.flusher.Flush()
	}
}

// emitArgsDone streams a response.function_call_arguments.done event
// straight into the reused frame buffer, the twin of
// emitFunctionCallItem for the respArgsDoneEvent shape. call_id is
// firstNonEmpty(tc.idB, "call_<n>") -- the same fallback the item
// carries, encoded without materializing either. name/arguments are
// emitted even when empty, exactly as appendEventJSON does for
// respArgsDoneEvent (its json tags carry no omitempty).
func (s *responsesStreamWriter) emitArgsDone(tc streamToolCall, itemID []byte, n int) {
	frame := s.frame[:0]
	frame = append(frame, "event: "...)
	frame = append(frame, evFunctionCallArgsDone...)
	frame = append(frame, "\ndata: "...)
	frame = append(frame, `{"type":`...)
	frame = appendJSONString(frame, evFunctionCallArgsDone)
	frame = append(frame, `,"sequence_number":`...)
	frame = strconv.AppendInt(frame, int64(s.seq), 10)
	s.seq++
	frame = append(frame, `,"item_id":`...)
	frame = appendJSONBytesString(frame, itemID)
	frame = append(frame, `,"call_id":`...)
	frame = appendCallIDJSON(frame, tc.idB, n)
	frame = append(frame, `,"name":`...)
	frame = appendJSONBytesString(frame, tc.nameB)
	frame = append(frame, `,"arguments":`...)
	frame = appendJSONBytesString(frame, tc.argsB)
	frame = append(frame, '}', '\n', '\n')
	s.frame = frame
	if _, err := s.w.Write(frame); err == nil {
		s.flusher.Flush()
	}
}

// appendTerminalSkeletonJSON encodes the response object of the
// terminal lifecycle event exactly as appendRespSkeletonJSON does
// for a skeleton built by skeleton(status) with Output set, but
// reading the items through appendItemJSON off the caller's slice.
// finish keeps that slice address-stable until the frame is written.
func (s *responsesStreamWriter) appendTerminalSkeletonJSON(dst []byte, status string, output []item) []byte {
	dst = append(dst, `{"id":`...)
	dst = appendJSONString(dst, s.respID)
	dst = append(dst, `,"object":"response","created_at":`...)
	dst = strconv.AppendInt(dst, s.created, 10)
	dst = append(dst, `,"status":`...)
	dst = appendJSONString(dst, status)
	dst = append(dst, `,"model":`...)
	dst = appendJSONString(dst, s.model)
	dst = append(dst, `,"output":[`...)
	for i, it := range output {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = appendItemJSON(dst, it)
	}
	return append(dst, ']')
}

// appendTerminalSkeletonJSONBytes is appendTerminalSkeletonJSON for
// finish's mixed output: message item (if any) streams through
// appendItemJSON as before; each function_call streams through
// appendFunctionCallItemJSON off the accumulator's bytes, so the
// terminal frame never needs a materialized []item of strings and
// the minted fc id is encoded twice (item event + terminal) from
// the same []byte without the interim string(itemID) copy.
// terminalBytesFrameLen is emitTerminalBytes's exact byte count, so the
// frame is grown once instead of through append's doubling ladder.
func (s *responsesStreamWriter) terminalBytesFrameLen(name, status string, textItem *item, toolCalls []streamToolCall, fcIDs [][]byte) int {
	n := len("event: ") + len(name) + len("\ndata: ")
	n += len(`{"type":`) + jsonEncodedStrLen(name)
	n += len(`,"sequence_number":`) + intDigits(int64(s.seq))
	n += len(`,"response":`)
	n += len(`{"id":`) + jsonEncodedStrLen(s.respID)
	n += len(`,"object":"response","created_at":`) + intDigits(s.created)
	n += len(`,"status":`) + jsonEncodedStrLen(status)
	n += len(`,"model":`) + jsonEncodedStrLen(s.model)
	n += len(`,"output":[`)
	first := true
	if textItem != nil {
		n += itemJSONLen(*textItem)
		first = false
	}
	for i := range toolCalls {
		if !first {
			n++
		}
		first = false
		n += functionCallItemJSONLen(toolCalls[i], fcIDs[i], i)
	}
	return n + len("]") + 4 // skeleton close, event close, and "\n\n"
}

func (s *responsesStreamWriter) appendTerminalSkeletonJSONBytes(dst []byte, status string, textItem *item, toolCalls []streamToolCall, fcIDs [][]byte) []byte {
	dst = append(dst, `{"id":`...)
	dst = appendJSONString(dst, s.respID)
	dst = append(dst, `,"object":"response","created_at":`...)
	dst = strconv.AppendInt(dst, s.created, 10)
	dst = append(dst, `,"status":`...)
	dst = appendJSONString(dst, status)
	dst = append(dst, `,"model":`...)
	dst = appendJSONString(dst, s.model)
	dst = append(dst, `,"output":[`...)
	first := true
	if textItem != nil {
		dst = appendItemJSON(dst, *textItem)
		first = false
	}
	for i := range toolCalls {
		if !first {
			dst = append(dst, ',')
		}
		first = false
		dst = appendFunctionCallItemJSON(dst, toolCalls[i], fcIDs[i], i)
	}
	return append(dst, ']')
}

// emitTerminal streams the response.completed/.incomplete lifecycle
// event straight into the reused frame buffer: emit's envelope
// around appendTerminalSkeletonJSON, with the skeleton's usage and
// error absent (skeleton() leaves both nil for finish's status). The
// tail is the skeleton's closing brace plus the frame terminator,
// matching emit's '}' + "\n\n".
func (s *responsesStreamWriter) emitTerminal(name, status string, output []item) {
	frame := s.frame[:0]
	frame = append(frame, "event: "...)
	frame = append(frame, name...)
	frame = append(frame, "\ndata: "...)
	frame = append(frame, `{"type":`...)
	frame = appendJSONString(frame, name)
	frame = append(frame, `,"sequence_number":`...)
	frame = strconv.AppendInt(frame, int64(s.seq), 10)
	s.seq++
	frame = append(frame, `,"response":`...)
	frame = s.appendTerminalSkeletonJSON(frame, status, output)
	frame = append(frame, '}', '}', '\n', '\n')
	s.frame = frame
	if _, err := s.w.Write(frame); err == nil {
		s.flusher.Flush()
	}
}

// emitSkeleton streams a lifecycle event (created / in_progress /
// failed) straight into the reused frame buffer, the skeleton-only
// twin of emitTerminalBytes: no respLifecycleEvent boxes through
// emit's any payload, and no []item{} is built just to encode an
// empty output. err carries the failure detail for response.failed;
// nil encodes no error field, exactly as a nil respSkeleton.Error.
func (s *responsesStreamWriter) emitSkeleton(name, status string, err *respError) {
	frame := s.frame[:0]
	frame = append(frame, "event: "...)
	frame = append(frame, name...)
	frame = append(frame, "\ndata: "...)
	frame = append(frame, `{"type":`...)
	frame = appendJSONString(frame, name)
	frame = append(frame, `,"sequence_number":`...)
	frame = strconv.AppendInt(frame, int64(s.seq), 10)
	s.seq++
	frame = append(frame, `,"response":`...)
	frame = append(frame, `{"id":`...)
	frame = appendJSONString(frame, s.respID)
	frame = append(frame, `,"object":"response","created_at":`...)
	frame = strconv.AppendInt(frame, s.created, 10)
	frame = append(frame, `,"status":`...)
	frame = appendJSONString(frame, status)
	frame = append(frame, `,"model":`...)
	frame = appendJSONString(frame, s.model)
	frame = append(frame, `,"output":[]`...)
	if err != nil {
		frame = append(frame, `,"error":{"code":`...)
		frame = appendJSONString(frame, err.Code)
		frame = append(frame, `,"message":`...)
		frame = appendJSONString(frame, err.Message)
		frame = append(frame, `,"type":`...)
		frame = appendJSONString(frame, err.Type)
		frame = append(frame, '}')
	}
	frame = append(frame, '}', '}', '\n', '\n')
	s.frame = frame
	if _, err := s.w.Write(frame); err == nil {
		s.flusher.Flush()
	}
}

// emitTerminalBytes is emitTerminal for finish's mixed output: the
// envelope streams from the reused frame buffer and the skeleton
// through appendTerminalSkeletonJSONBytes, so no []item of
// materialized strings is built just to encode the terminal frame.
func (s *responsesStreamWriter) emitTerminalBytes(name, status string, textItem *item, toolCalls []streamToolCall, fcIDs [][]byte) {
	// Exact byte count, so the terminal frame is one allocation sized to
	// the whole completion instead of the doubling ladder.
	s.reserveFrame(s.terminalBytesFrameLen(name, status, textItem, toolCalls, fcIDs))
	frame := s.frame[:0]
	frame = append(frame, "event: "...)
	frame = append(frame, name...)
	frame = append(frame, "\ndata: "...)
	frame = append(frame, `{"type":`...)
	frame = appendJSONString(frame, name)
	frame = append(frame, `,"sequence_number":`...)
	frame = strconv.AppendInt(frame, int64(s.seq), 10)
	s.seq++
	frame = append(frame, `,"response":`...)
	frame = s.appendTerminalSkeletonJSONBytes(frame, status, textItem, toolCalls, fcIDs)
	frame = append(frame, '}', '}', '\n', '\n')
	s.frame = frame
	if _, err := s.w.Write(frame); err == nil {
		s.flusher.Flush()
	}
}

// openTextItem lazily opens the assistant message + its text part. It is
// called on the first text delta so a tool-call-only turn never opens an
// empty message item.
func (s *responsesStreamWriter) openTextItem() {
	if s.itemOpen {
		return
	}
	s.itemOpen = true
	msgID := s.itemID()
	s.emitMessageItemAdded(msgID)
	s.emitContentPartAdded(msgID)
}

// emitMessageItemAdded streams the output_item.added frame for the
// (empty) assistant message item: byte-identical to emit's
// respItemEvent{OutputIndex:0, Item:{message, empty content}} --
// the encoder omits content when empty, so none is written here.
func (s *responsesStreamWriter) emitMessageItemAdded(msgID string) {
	frame := s.frame[:0]
	frame = append(frame, "event: "...)
	frame = append(frame, evOutputItemAdded...)
	frame = append(frame, "\ndata: "...)
	frame = append(frame, `{"type":`...)
	frame = appendJSONString(frame, evOutputItemAdded)
	frame = append(frame, `,"sequence_number":`...)
	frame = strconv.AppendInt(frame, int64(s.seq), 10)
	s.seq++
	frame = append(frame, `,"output_index":0,"item":`...)
	frame = appendItemJSON(frame, item{Type: "message", ID: msgID, Role: "assistant"})
	frame = append(frame, '}', '\n', '\n')
	s.frame = frame
	if _, err := s.w.Write(frame); err == nil {
		s.flusher.Flush()
	}
}

// emitContentPartAdded streams the content_part.added frame for the
// initial output_text part (empty text): byte-identical to emit's
// respItemIDEvent framing, with the part encoded by
// appendContentPartJSON exactly as emit's payload does.
func (s *responsesStreamWriter) emitContentPartAdded(msgID string) {
	frame := s.frame[:0]
	frame = append(frame, "event: "...)
	frame = append(frame, evContentPartAdded...)
	frame = append(frame, "\ndata: "...)
	frame = append(frame, `{"type":`...)
	frame = appendJSONString(frame, evContentPartAdded)
	frame = append(frame, `,"sequence_number":`...)
	frame = strconv.AppendInt(frame, int64(s.seq), 10)
	s.seq++
	frame = append(frame, `,"item_id":`...)
	frame = appendJSONString(frame, msgID)
	frame = append(frame, `,"part":`...)
	frame = appendContentPartJSON(frame, contentPart{Type: "output_text"})
	frame = append(frame, `,"part_index":0}`...)
	frame = append(frame, '\n', '\n')
	s.frame = frame
	if _, err := s.w.Write(frame); err == nil {
		s.flusher.Flush()
	}
}

// emitMessageItemDone streams the output_item.done frame for the
// completed message item at index 0: byte-identical to emit's
// respItemEvent framing, with the item encoded by appendItemJSON.
func (s *responsesStreamWriter) emitMessageItemDone(done item) {
	frame := s.frame[:0]
	frame = append(frame, "event: "...)
	frame = append(frame, evOutputItemDone...)
	frame = append(frame, "\ndata: "...)
	frame = append(frame, `{"type":`...)
	frame = appendJSONString(frame, evOutputItemDone)
	frame = append(frame, `,"sequence_number":`...)
	frame = strconv.AppendInt(frame, int64(s.seq), 10)
	s.seq++
	frame = append(frame, `,"output_index":0,"item":`...)
	frame = appendItemJSON(frame, done)
	frame = append(frame, '}', '\n', '\n')
	s.frame = frame
	if _, err := s.w.Write(frame); err == nil {
		s.flusher.Flush()
	}
}

// SetProgressCallback sets a function to be called once when the first
// text delta is emitted. This allows the caller to mark progress and
// reset its interruption budget.
func (s *responsesStreamWriter) SetProgressCallback(fn func()) {
	s.onProgress = fn
}

// minTextInitCap is the floor for the reply accumulator's first growth
// (mirrors minArgsInitCap in proxy.go): a stream whose reply lands in the
// 256-byte class skips the 2->4->8->...->256 ladder, and larger replies
// still ladder from there. Applied lazily on the first text delta so a
// tool-only (text-free) stream pays nothing.
const minTextInitCap = 256

// textDelta forwards one text increment as a Responses delta event.
// It streams the event straight into the reused frame buffer: a
// per-event respTextDeltaEvent allocated here would box through emit's
// any payload and escape per delta, the hottest allocation on both
// translate paths. The bytes are identical to emit's.
func (s *responsesStreamWriter) textDelta(text string) {
	if text == "" {
		return
	}
	s.openTextItem()
	if !s.sawText && s.onProgress != nil {
		s.onProgress()
		s.onProgress = nil // only fire once
	}
	s.sawText = true
	// Floor on the first growth so a short reply does not walk the
	// 2->4->8->...->256 ladder delta by delta (the tool-bearing bench
	// measured ~2.2 KB of ladder waste on a 600-byte reply).
	if s.acc.Cap() < minTextInitCap {
		s.acc.Grow(minTextInitCap - s.acc.Len())
	}
	// Demand-driven promotion of the reply accumulator, mirroring the chat
	// path's growAccumulator (proxy.go): a long reply (crossing 4 KiB) pays
	// one allocation at the 16 KiB seed instead of the doubling ladder's
	// repeated copies. Below the crossing the ladder stays small, so a
	// tool-only or short reply never allocates the 16 KiB buffer.
	if s.acc.Len()+len(text) > 4096 && s.acc.Cap() < 16384 {
		s.acc.Grow(16384 - s.acc.Len())
	} else if l := s.acc.Len(); l >= 16384 && l+len(text) > s.acc.Cap() {
		// Past the seed, double instead of strings.Builder's smooth
		// ~1.25x steps (round 66 measured the smooth ladder near 5x the
		// final size at 1 MiB; the chat path's growAccumulator already
		// doubles). Builder.Grow allocates 2*cap+n, so n only has to pass
		// the free-space threshold; a delta larger than the doubled room
		// sizes the rung to fit it exactly.
		n := s.acc.Cap() - l + 1
		if need := l + len(text) - 2*s.acc.Cap(); need > n {
			n = need
		}
		s.acc.Grow(n)
	}
	s.acc.WriteString(text)
	s.emitTextDelta(text)
}

// text is the reply the translator streams back to the caller for fallback
// replay, as a zero-copy view of the accumulator textDelta already writes
// into: the surface used to keep a SECOND builder holding the same bytes, so
// every reply was accumulated twice on the Responses path. The view follows
// strings.Builder.String's contract -- it is valid until the accumulator is
// written again, and nothing writes it after finish, since a caller that
// falls back builds a fresh writer per attempt.
func (s *responsesStreamWriter) text() string { return s.acc.String() }

func (s *responsesStreamWriter) emitTextDelta(text string) {
	if s.textPrefix == nil {
		s.ensureTextDeltaPrefixes()
	}
	frame := s.frame[:0]
	frame = append(frame, s.textPrefix[:s.textCut]...)
	frame = strconv.AppendInt(frame, int64(s.seq), 10)
	s.seq++
	frame = append(frame, s.textPrefix[s.textCut:]...)
	frame = appendJSONEncoded(frame, unsafe.Slice(unsafe.StringData(text), len(text)))
	frame = append(frame, '}', '\n', '\n')
	s.frame = frame
	if _, err := s.w.Write(frame); err != nil {
		return
	}
	s.flusher.Flush()
}

// ensureTextDeltaPrefixes materializes the constant part of a text-delta
// frame as one buffer: everything from the start through the
// "sequence_number": label, plus everything from the sequence number's
// terminator through the "delta": label. emitTextDelta splices the
// (varying) sequence number digits between them (cut marks the end of
// the first part) and appends the JSON-encoded delta text.
func (s *responsesStreamWriter) ensureTextDeltaPrefixes() {
	id := s.itemID()
	// One allocation for the constant prefix: the frame's constant part
	// (~150B) fits the pre-sized capacity, so it never grows.
	buf := make([]byte, 0, 256)
	buf = append(buf, "event: "...)
	buf = append(buf, evOutputTextDelta...)
	buf = append(buf, "\ndata: "...)
	buf = append(buf, `{"type":`...)
	buf = appendJSONString(buf, evOutputTextDelta)
	buf = append(buf, `,"sequence_number":`...)
	s.textCut = len(buf)
	buf = append(buf, `,"item_id":`...)
	buf = appendJSONString(buf, id)
	buf = append(buf, `,"delta":`...)
	s.textPrefix = buf
}

// itemID returns the id of the open message item. It is stable for the life
// of the stream; the first call mints it.
func (s *responsesStreamWriter) itemID() string {
	if s.msgID == "" {
		s.msgID = newCorrelationID("msg")
	}
	return s.msgID
}

// finish emits the terminal events. finishReason is the upstream
// Chat Completions finish reason; "length" maps to response.incomplete,
// anything else to response.completed. The client always gets a terminal
// event so its parser does not hang.
func (s *responsesStreamWriter) finish(finishReason string, toolCalls []streamToolCall) {
	var textItem *item
	if s.sawText {
		text := s.acc.String()
		msgID := s.itemID()
		// The two text-done events stream straight into the frame
		// buffer: routing them through emit's any payloads boxed a
		// fresh payload behind each, for bytes the encoders already
		// produce. The bytes are identical.
		frame := s.frame[:0]
		frame = append(frame, "event: "...)
		frame = append(frame, evOutputTextDone...)
		frame = append(frame, "\ndata: "...)
		frame = append(frame, `{"type":`...)
		frame = appendJSONString(frame, evOutputTextDone)
		frame = append(frame, `,"sequence_number":`...)
		frame = strconv.AppendInt(frame, int64(s.seq), 10)
		s.seq++
		frame = append(frame, `,"item_id":`...)
		frame = appendJSONString(frame, msgID)
		frame = append(frame, `,"text":`...)
		frame = appendJSONString(frame, text)
		frame = append(frame, '}', '\n', '\n')
		s.frame = frame
		if _, err := s.w.Write(frame); err == nil {
			s.flusher.Flush()
		}
		frame = s.frame[:0]
		frame = append(frame, "event: "...)
		frame = append(frame, evContentPartDone...)
		frame = append(frame, "\ndata: "...)
		frame = append(frame, `{"type":`...)
		frame = appendJSONString(frame, evContentPartDone)
		frame = append(frame, `,"sequence_number":`...)
		frame = strconv.AppendInt(frame, int64(s.seq), 10)
		s.seq++
		frame = append(frame, `,"item_id":`...)
		frame = appendJSONString(frame, msgID)
		frame = append(frame, `,"part":`...)
		frame = appendContentPartJSON(frame, contentPart{Type: "output_text", Text: text})
		frame = append(frame, `,"part_index":0}`...)
		frame = append(frame, '\n', '\n')
		s.frame = frame
		if _, err := s.w.Write(frame); err == nil {
			s.flusher.Flush()
		}
		done := item{
			Type:    "message",
			ID:      msgID,
			Role:    "assistant",
			Content: []contentPart{{Type: "output_text", Text: text}},
		}
		s.emitMessageItemDone(done)
		textItem = &done
	}
	// Tool calls are announced then completed, mirroring the message item
	// lifecycle. The id and call_id are minted once and reused across the
	// added/args-done/done events so a client can correlate them. Output
	// indices start at 1 when a message item occupies index 0, else at 0.
	//
	// The three events per call stream their frames from the reused
	// buffer (emitFunctionCallItem/emitArgsDone) and encode the
	// accumulator's byte fields directly: the old path materialized
	// ID/Name/Arguments as strings (twice for Arguments) and boxed a
	// payload per event -- the MultiTool profile's finish owned
	// fraction. appendFunctionCallItemJSON reproduces appendItemJSON's
	// field order and omission rules for tool calls; the terminal
	// lifecycle event likewise streams from the accumulator bytes
	// (emitTerminalBytes), so no []item copy and no boxed
	// respLifecycleEvent are made here. finish's minted fc ids are
	// kept in s.fcIDs (reset per finish) so the terminal frame
	// re-encodes them from bytes, with no string(itemID) copy.
	base := 0
	if s.sawText {
		base = 1
	}
	old := s.fcIDs
	fcIDs := old[:0]
	if cap(fcIDs) < len(toolCalls) {
		idLen := len("fc_") + 16
		grown := make([][]byte, len(toolCalls))
		copy(grown, old)
		fresh := len(grown) - len(old)
		slab := make([]byte, fresh*idLen)
		for j := len(old); j < len(grown); j++ {
			grown[j] = slab[(j-len(old))*idLen : (j+1-len(old))*idLen : (j+1-len(old))*idLen]
		}
		fcIDs = grown
	}
	// Ensure every slot has capacity for "fc_" + 16 hex (warm slots
	// from a prior finish already do; a grown slice may mix).
	fcIDs = fcIDs[:len(toolCalls)]
	for i := range fcIDs {
		if cap(fcIDs[i]) < len("fc_")+16 {
			fcIDs[i] = make([]byte, 0, len("fc_")+16)
		}
	}
	for i, tc := range toolCalls {
		itemID := newCorrelationIDBytesInto(fcIDs[i], "fc")
		fcIDs[i] = itemID
		idx := base + i
		s.emitFunctionCallItem(evOutputItemAdded, idx, tc, itemID, i)
		s.emitArgsDone(tc, itemID, i)
		s.emitFunctionCallItem(evOutputItemDone, idx, tc, itemID, i)
	}
	s.fcIDs = fcIDs

	status := "completed"
	event := evResponseCompleted
	if finishReason == "length" {
		status = "incomplete"
		event = evResponseIncomplete
	}
	s.emitTerminalBytes(event, status, textItem, toolCalls, fcIDs)
}

// fail emits a response.failed event. Used when the upstream errors after the
// stream opened, where a bare SSE error would leave the client unable to
// correlate the failure with a response.
func (s *responsesStreamWriter) fail(code, message, errType string) {
	s.emitSkeleton(evResponseFailed, "failed", &respError{Code: code, Message: message, Type: errType})
}

// translateChatSSE reads a Chat Completions SSE stream and re-emits it as
// Responses events on sw. It returns the accumulated text, the accumulated
// tool calls, and any error.
//
// The writer is supplied by the caller rather than created here, because the
// caller buffers each attempt in order to decide whether to replay it. The
// lifecycle events (response.created / response.in_progress) have already been
// written by newResponsesStreamWriter before this is called.
func translateChatSSE(r io.Reader, sw *responsesStreamWriter, upstreamModel string, toolCalls bool, reasoning *strings.Builder) (string, []streamToolCall, error) {
	return translateChatSSETools(r, sw, upstreamModel, toolCalls, reasoning, nil)
}

// translateChatSSETools is translateChatSSE with the client's tool schemas,
// so a model patch can coerce rescued arguments to their declared types.
func translateChatSSETools(r io.Reader, sw *responsesStreamWriter, upstreamModel string, toolCalls bool, reasoning *strings.Builder, schemas *toolSchemaSet) (string, []streamToolCall, error) {
	var buffered bytes.Buffer
	released := false
	tcs := []streamToolCall{}

	// This surface buffers the whole attempt and replays it only on success,
	// so nothing reaches the client while the upstream is working. The idle
	// watchdog would otherwise count that buffering as silence and kill a
	// live model mid-stream; upstream token activity is the only evidence
	// this path has that the attempt is still progressing.
	var markUpstreamActivity func()
	if m, ok := r.(interface{ MarkUpstreamActivity() }); ok {
		markUpstreamActivity = m.MarkUpstreamActivity
	}

	// A model patch rescues tool calls a model traps inside its
	// thinking block. The thinking itself is not surfaced on the
	// Responses surface, so only the extracted calls matter here.
	// Tool-call handling is one flag: with -tool-calls off no patch
	// and no scrubber rewrite the stream.
	var patch ModelPatch
	if toolCalls {
		patch = modelPatchFor(upstreamModel)
	}
	var patchState PatchStreamState
	if patch != nil {
		if sb, ok := patch.(interface{ SetToolSchemas(*toolSchemaSet) }); ok {
			sb.SetToolSchemas(schemas)
		}
		patchState = patch.BeginStream()
	}
	// markupState scrubs leaked tool-call markup out of the content
	// field of every chunk, whatever the upstream model. Same flag.
	// Pooled with its sibling working state (see chatStreamScratch).
	ss := chatStreamScratchGet()
	defer chatStreamScratchPut(ss)
	markupState := &ss.markup

	release := func() {
		if released {
			return
		}
		released = true
		if buffered.Len() > 0 {
			// Re-interpret the buffered prefix as a text delta.
			// textDelta appends it to the writer's accumulator, which is
			// where the translator now reads the text back from (sw.text),
			// so no second copy of the reply is kept.
			sw.textDelta(buffered.String())
			buffered.Reset()
		}
	}

	scanner := bufio.NewScanner(r)
	// Recycle the scanner's initial buffer like streamSSE does: this surface
	// allocated a fresh 64 KiB buffer per attempt for its whole lifetime.
	bufp := sseScanBufPool.Get().(*[]byte)
	buf := *bufp
	scanner.Buffer(buf, 16*1024*1024)
	defer func() {
		if cap(buf) <= 64*1024 {
			*bufp = buf[:0]
			sseScanBufPool.Put(bufp)
		}
	}()
	// One spans scratch for the whole stream: scanRespChunkFacts scans five
	// objects per event and nothing it returns retains a span past the
	// event, so the growth is paid once instead of per event. The
	// unescape scratch follows the same rule (see spanStringValueScratch).
	var spanScratch []jsonSpan
	var escScratch []byte
	// The boundary memo follows the same one-per-stream rule as the span
	// scratch: scanRespChunkFacts resets n/cur per event, and its record/
	// lookup only ever touch [:n], so the reused storage holds no boundary
	// of an earlier event. The 2 KiB frame zeroing it replaces was paid
	// per event (the dominant share of a small chunk's scan).
	var memo chunkMemo
	// tcIndex maps a tool-call index to its slot in tcs, so the span
	// path's byte-native fold is O(1) per delta (accumulateResponsesToolCall
	// linear-scans for the decoder path, which has no index map). It is
	// promoted from respTCIndexPool on the stream's first tool call and
	// returned cleared here, once per stream.
	var tcIndex map[int]int
	// The deferred call reads tcIndex through the closure rather than
	// capturing it: the map is nil on entry and promoted later, inside
	// scanRespToolCalls.
	defer func() { respTCIndexPut(tcIndex) }()
	// argsPeak is the largest arguments length any tool call on this
	// stream has presented: a fresh accumulator's argsB pre-grows to
	// it so the append ladder stops re-doubling from zero per call
	// (mirrors chatStreamScratch.argsGrow on the proxy paths). Only
	// fresh targets pre-grow -- an existing target's length already
	// IS the peak, so a length-guarded grow there would copy the
	// prefix on every delta (quadratic).
	argsPeak := 0

	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 || line[0] != 'd' {
			continue
		}
		raw := bytes.TrimSpace(bytes.TrimPrefix(line, []byte("data:")))
		if len(raw) == 0 {
			continue
		}
		if bytes.Equal(raw, []byte("[DONE]")) {
			if patch != nil {
				_, extracted := patch.FlushStream(patchState)
				registerPatchCalls(&tcs, extracted)
			}
			// The scrubber only ran while tool calls were enabled, so a
			// disabled stream flushes an empty tail.
			tail := markupState.scrubMarkupTail()
			for _, c := range tail.calls {
				tcs = append(tcs, streamToolCall{idB: []byte(c.ID), typB: []byte("function"), nameB: []byte(c.Name)})
				tcs[len(tcs)-1].appendArgs([]byte(c.Arguments))
			}
			release()
			// Text the scrubber held back is text the upstream sent: it
			// must reach the client (and the fallback replay) or the
			// answer arrives truncated.
			if tail.content != "" {
				sw.textDelta(tail.content)
			}
			if tail.reasoning != "" {
				sw.reasoning.WriteString(tail.reasoning)
			}
			finish := lastFinishReason(tcs)
			sw.finish(finish, tcs)
			return sw.text(), tcs, nil
		}

		// An upstream SSE error event is a real failure, not a parse hiccup.
		// It must abort the attempt so the caller can fall back to the next
		// model: silently ignoring it would surface an empty response.completed
		// to the client, i.e. a successful-looking but contentless answer,
		// which hides the upstream error entirely.
		//
		// Round 67: the gate is judged AFTER the patch/scrub rewrites below,
		// from the root facts folded out of the chunk scan -- one root scan
		// per event instead of the needle walk plus a root scan plus the
		// chunk scan's own. The rewrites touch only thinking fields and
		// leaked tool markup inside content strings; neither can create or
		// remove a top-level error/message member, and decodeSSEError reads
		// the rewritten payload exactly as it read the original there, so
		// the verdict is byte-identical (pinned by
		// TestParseSSEErrorGateMatchesScratch).

		// Run the model patch over the chunk: any tool call whose
		// closing tag arrived here is accumulated like an upstream
		// tool call delta. The cleaned payload differs from raw only
		// in the thinking fields, which this surface does not
		// forward, so the cleaned form is safe to decode. patch is nil
		// unless tool-call handling is enabled.
		if patch != nil {
			cleaned, extracted := patch.TransformStreamChunk(patchState, raw)
			registerPatchCalls(&tcs, extracted)
			raw = cleaned
		}
		if toolCalls {
			if cleaned, calls := scrubMarkupChunk(markupState, raw); !bytes.Equal(cleaned, raw) {
				raw = cleaned
				for _, c := range calls {
					tcs = append(tcs, streamToolCall{idB: []byte(c.ID), typB: []byte("function"), nameB: []byte(c.Name)})
					tcs[len(tcs)-1].appendArgs([]byte(c.Arguments))
				}
			}
		}

		// One structural read replaces the whole-payload decode the
		// decoder used to pay per event. The shape is the decoder's own:
		// first choice only, one string content, one string
		// reasoning_content, that choice's tool_calls (folded byte-native
		// into tcs by scanRespToolCalls), and usage.completion_tokens --
		// all read from spans, with the decoder below judging every shape
		// the span walk cannot prove identical. scanRespChunkFacts is that
		// reader; it declines (and the decode runs) on: a missing/duplicate/escaped key at any level
		// it reads, a non-string content or reasoning_content (null
		// counts as absent for content, as the decoder's zero value
		// does, but a non-string reasoning_content keeps the decode),
		// more than one choice carrying a delta, a tool_calls array
		// with a non-object element or a non-integer index, a
		// completion_tokens that is not a plain non-negative integer,
		// or trailing bytes after the top-level object.
		var errFacts respRootErrFacts
		choice, usage, spanOK := scanRespChunkFacts(raw, &spanScratch, &escScratch, &tcs, &tcIndex, &argsPeak, &errFacts, &memo)
		// The error gate (Round 67): an upstream SSE error event aborts the
		// attempt so the caller falls back -- judging it here, after the
		// rewrites, from the root facts the chunk scan folded, instead of a
		// needle walk plus a second root scan before it. A declined chunk
		// scan (no facts) resolves through parseSSEErrorScratch inside the
		// gate, exactly as before. The gate runs before any output below is
		// committed, so an error event still surfaces nothing.
		if code, msg, isErr := parseSSEErrorGate(raw, &spanScratch, errFacts); isErr {
			return sw.text(), tcs, &ProviderError{
				StatusCode: statusForStreamError(code),
				Body:       []byte(msg),
			}
		}
		if !spanOK {
			decoded, derr := decodeRespChunk(raw)
			if derr != nil {
				continue
			}
			choice = decoded.first
			usage = decoded.usage
		}
		if usage > 0 {
			sw.setUsage(usage)
		}
		if choice.Delta.Content != "" || choice.Delta.ReasoningContent != "" || len(choice.Delta.ToolCalls) > 0 || len(tcs) > 0 {
			if markUpstreamActivity != nil {
				markUpstreamActivity()
			}
		}
		if rc := choice.Delta.ReasoningContent; rc != "" {
			sw.reasoning.WriteString(rc)
		}
		if d := choice.Delta.Content; d != "" {
			if !released {
				buffered.WriteString(d)
				// Fire onProgress on first text delta so the interruption
				// budget resets during prefill.
				if !sw.sawText && sw.onProgress != nil {
					sw.onProgress()
					sw.onProgress = nil
				}
				sw.sawText = true
				// Release the buffered prefix so it is not omitted from the output.
				release()
				continue
			}
			sw.textDelta(d)
		}
		// The span path folded tool_calls into tcs already (byte-native,
		// see scanRespToolCalls); only the decoder fallback populates
		// choice.Delta.ToolCalls, folded here through the string form.
		for _, tc := range choice.Delta.ToolCalls {
			accumulateResponsesToolCall(&tcs, tc.Index, tc.ID, tc.Type, tc.FunctionName, tc.FunctionArgs)
		}
	}
	if err := scanner.Err(); err != nil {
		return sw.text(), tcs, err
	}
	if patch != nil {
		_, extracted := patch.FlushStream(patchState)
		registerPatchCalls(&tcs, extracted)
	}
	tail := markupState.scrubMarkupTail()
	for _, c := range tail.calls {
		tcs = append(tcs, streamToolCall{idB: []byte(c.ID), typB: []byte("function"), nameB: []byte(c.Name)})
		tcs[len(tcs)-1].appendArgs([]byte(c.Arguments))
	}
	release()
	// Text the scrubber held back is text the upstream sent: it must reach
	// the client (and the fallback replay) or the answer arrives truncated.
	if tail.content != "" {
		sw.textDelta(tail.content)
	}
	if tail.reasoning != "" {
		sw.reasoning.WriteString(tail.reasoning)
	}
	sw.finish(lastFinishReason(tcs), tcs)
	if reasoning != nil && sw.reasoning.Len() > 0 {
		reasoning.WriteString(sw.reasoning.String())
	}
	return sw.text(), tcs, nil
}

// respChunkChoice is the first choice's delta as translateChatSSETools
// reads it: content and reasoning_content (tool calls fold into the
// accumulator, see scanRespToolCalls). The span reader fills it from
// byte spans; the decoder fallback fills it from the same anonymous
// shape the old per-event Unmarshal used. ToolCalls is populated only
// by the decoder fallback, which the translate loop folds through
// accumulateResponsesToolCall exactly as before.
type respChunkChoice struct {
	Delta struct {
		Content          string
		ReasoningContent string
		ToolCalls        []respToolCallDelta
	}
}

type respToolCallDelta struct {
	Index        int
	ID           string
	Type         string
	FunctionName string
	FunctionArgs string
}

// respChunk is a decoded event: its first choice plus the usage count,
// which the old code recorded before the choices check.
type respChunk struct {
	first respChunkChoice
	usage int
}

// scanRespChunkScratch reads one chat.completion.chunk payload the way the old
// decoder did -- choices[0]'s delta content / reasoning_content /
// tool_calls and usage.completion_tokens -- but from spans, with no
// reflection and no per-field string copies on the unescaped path.
//
// It returns ok=false for every shape it cannot prove the decoder
// reads identically, and the caller runs decodeRespChunk instead:
// trailing bytes after the top-level object, a choices member that is
// not an array, a first choice that is not an object or whose delta is
// not an object, a duplicated or escaped key at any level read, a
// non-string content/reasoning_content/id/type/name/arguments (content
// null is the one exception: the decoder's zero value), a tool_calls
// element that is not an object or whose index is not a plain integer,
// a completion_tokens that is not a plain non-negative integer, or a
// second choice carrying a delta/tool_calls (the decoder ignored it;
// the span walk does not prove it saw the same first choice).
//
// A choices array with no first choice (empty, or a first element that
// is not an object) reads as present=false with ok=true only when the
// element is an object; anything else declines.

// scanRespChunkScratch is scanRespChunk with caller-owned spans,
// unescape and tool-call-accumulator scratches. Tool calls are folded
// straight into acc (see scanRespToolCalls), so the returned choice
// carries no tool_calls: out.Delta.ToolCalls is always empty on this
// path and the caller must read tool calls from acc.
func scanRespChunkScratch(raw []byte, scratch *[]jsonSpan, esc *[]byte, acc *[]streamToolCall, accIndex *map[int]int, argsPeak *int) (respChunkChoice, int, bool) {
	var memo chunkMemo
	return scanRespChunkFacts(raw, scratch, esc, acc, accIndex, argsPeak, nil, &memo)
}

// scanRespChunkFacts is scanRespChunkScratch plus the folded error-gate facts
// of the root scan it already pays: errFacts, when non-nil, receives whether
// the root carries an exact "error" member, a folded "error" member, or a
// "message" member with no "choices" member -- the three admissions
// parseSSEErrorScratch's root scan makes. Fusing them here deletes the
// per-event needle quote walk and second root scan the stream loop used to
// pay before this scan ran (Round 67); the caller still judges admission
// with parseSSEErrorGate, whose pre-filter superset keeps every admission
// byte-identical.
func scanRespChunkFacts(raw []byte, scratch *[]jsonSpan, esc *[]byte, acc *[]streamToolCall, accIndex *map[int]int, argsPeak *int, errFacts *respRootErrFacts, memo *chunkMemo) (respChunkChoice, int, bool) {
	var out respChunkChoice
	// One boundary memo per event: the root scan records every string and
	// container boundary the descent then reads, so the nested levels take
	// cached ends instead of re-walking the payload once per ancestor. The
	// storage is caller-owned (a per-call local in the stream loop, like the
	// span scratch) and only n/cur are reset: record writes starts[n] before
	// advancing n and lookup reads k < n, so stale bytes past n can never be
	// read and the 2 KiB frame zeroing per event is gone.
	memo.n = 0
	memo.cur = 0
	root, ok := scanJSONObjectScratchMemo(raw, *scratch, memo)
	if !ok {
		return out, 0, false
	}
	*scratch = root.Spans
	usage := 0
	// Root members in ONE pass (was two findJSONMember walks): usage and
	// choices both resolve last-wins exactly as findJSONMember did. The
	// folded error-gate facts ride the same pass (Round 67).
	var usageSpan, choicesSpan jsonSpan
	haveUsage, haveChoices := false, false
	haveExactErr, haveFoldedErr, haveMessage := false, false, false
	for _, sp := range root.Spans {
		if spanKeyEq(sp.Key, "usage") {
			usageSpan, haveUsage = sp, true
		} else if spanKeyEq(sp.Key, "choices") {
			choicesSpan, haveChoices = sp, true
		} else if errFacts != nil {
			if spanKeyEq(sp.Key, "error") {
				haveExactErr = true
			} else if spanKeyEq(sp.Key, "message") {
				haveMessage = true
			} else if spanKeyFoldEq(sp.Key, "error") {
				haveFoldedErr = true
			}
		}
	}
	if errFacts != nil {
		errFacts.exactError = haveExactErr
		errFacts.foldedError = haveFoldedErr
		errFacts.messageNoChoices = haveMessage && !haveChoices
		errFacts.hasFacts = true
	}
	if haveUsage {
		if ct, cok := completionTokensSpan(raw, usageSpan); cok {
			usage = ct
		} else {
			// A usage shape the span reader cannot judge (negative,
			// float, non-object): the decoder's verdict decides, and
			// it fails the whole event on a type mismatch, so decline
			// the event rather than guess a count.
			if decoded, derr := decodeRespChunk(raw); derr == nil {
				usage = decoded.usage
			} else {
				return out, 0, false
			}
		}
	}
	if !haveChoices {
		return out, usage, true
	}
	// Cursor-walk the choices (Round 58, mirroring scanRespToolCalls'
	// Round 56 walk): the first element is read with one object scan
	// whose End is the exact element bound, and every later element is
	// scanned only to prove it carries no delta. The old walk ran
	// scanJSONValue over every element (jsonArrayElementSpans) and then
	// re-scanned the first element with scanJSONObjectAt -- a full
	// extra pass over the choice subtree per event. Decline/accept
	// boundaries are identical: a non-object first element declines, a
	// later "delta" declines, a failed later object scan declines, and
	// a structural break (trailing comma, missing comma, malformed
	// tail) stops the walk with the first verdict kept, exactly as the
	// old walk's ignored false did.
	if choicesSpan.Start >= len(raw) || raw[choicesSpan.Start] != '[' {
		// The old walk's element scan refused non-arrays and its false
		// was ignored: no first element, empty delta accepted.
		return out, usage, true
	}
	arrayEnd := choicesSpan.End - 1
	if arrayEnd < choicesSpan.Start || raw[arrayEnd] != ']' {
		return out, usage, true
	}
	j := skipJSONSpace(raw, choicesSpan.Start+1)
	if j == arrayEnd {
		return out, usage, true
	}
	if j >= len(raw) || raw[j] != '{' {
		return out, 0, false
	}
	choiceObj, ok := scanJSONObjectAtMemo(raw, j, *scratch, memo)
	if !ok {
		return out, 0, false
	}
	*scratch = choiceObj.Spans
	// Resolve the delta span now, while choiceObj's spans are live:
	// the later-element walk below reuses the same scratch and would
	// clobber them (the old walk re-scanned the first element after
	// the element scan for exactly this reason; the span offsets are
	// absolute, so extracting first is safe and scan-free).
	deltaSpan, haveDelta := findJSONMember(choiceObj, "delta")
	// Later elements: prove no delta, cursor driven by each scan's End.
	elemEnd := choiceObj.End
	for {
		j = skipJSONSpace(raw, elemEnd+1)
		if j >= arrayEnd {
			break
		}
		if j >= len(raw) || raw[j] != ',' {
			break
		}
		j = skipJSONSpace(raw, j+1)
		if j >= arrayEnd {
			break
		}
		if j >= len(raw) || raw[j] != '{' {
			// Non-object later element: consume its value to advance,
			// or stop the walk on the same break the old scan made.
			end, vok := scanJSONValue(raw, j)
			if !vok || end > arrayEnd {
				break
			}
			elemEnd = end - 1
			continue
		}
		nextObj, nok := scanJSONObjectAtMemo(raw, j, *scratch, memo)
		if !nok {
			return out, 0, false
		}
		*scratch = nextObj.Spans
		if _, has := findJSONMember(nextObj, "delta"); has {
			return out, 0, false
		}
		elemEnd = nextObj.End
	}
	if !haveDelta {
		return out, usage, true
	}
	if deltaSpan.Start >= len(raw) || raw[deltaSpan.Start] != '{' {
		return out, 0, false
	}
	deltaObj, ok := scanJSONObjectAtMemo(raw, deltaSpan.Start, *scratch, memo)
	if !ok {
		return out, 0, false
	}
	*scratch = deltaObj.Spans
	// Duplicated delta member: the decoder applies the last one, and
	// findJSONMember already resolves to the last, but a duplicated
	// content/reasoning_content/tool_calls below would resolve the same
	// way in both readers. A duplicated "delta" key means the fold
	// above walked an earlier delta the decoder also applied then
	// overwrote -- same end state. Keep the walk: it is the decoder's.
	// Delta members in ONE pass (was three findJSONMember walks),
	// last-wins per name exactly as before.
	var contentSpan, reasoningSpan, toolCallsSpan jsonSpan
	haveContent, haveReasoning, haveToolCalls := false, false, false
	for _, sp := range deltaObj.Spans {
		switch {
		case spanKeyEq(sp.Key, "content"):
			contentSpan, haveContent = sp, true
		case spanKeyEq(sp.Key, "reasoning_content"):
			reasoningSpan, haveReasoning = sp, true
		case spanKeyEq(sp.Key, "tool_calls"):
			toolCallsSpan, haveToolCalls = sp, true
		}
	}
	if haveContent {
		s, sok := spanStringValueEvent(raw, contentSpan, esc)
		if !sok {
			return out, 0, false
		}
		out.Delta.Content = s
	}
	if haveReasoning {
		s, sok := spanStringValueEvent(raw, reasoningSpan, esc)
		if !sok {
			return out, 0, false
		}
		out.Delta.ReasoningContent = s
	}
	if haveToolCalls {
		if !scanRespToolCalls(raw, toolCallsSpan, scratch, esc, acc, accIndex, argsPeak, memo) {
			return out, 0, false
		}
	}
	return out, usage, true
}

// scanRespToolCalls reads a tool_calls array's deltas structurally,
// mirroring the decoder's int/string fields and declining everything
// else (float or string index, non-string id/type/name/arguments,
// non-object element or function). Field values are folded straight
// into acc (byte-native) so the escaped-scratch views from
// spanBytesValueScratch are copied out before the next field read
// clobbers them -- no string materializes on the span path at all.
// accIndex (may be nil on entry, promoted on the first tool call -- see
// respTCIndexPool) tracks each entry's position in acc so the fold can find
// its target in O(1) by tool-call index. argsPeak (may be nil) is the
// stream's largest arguments length so far: a fresh entry's argsB
// pre-grows to it (see translateChatSSETools), an existing entry
// keeps geometric append.
func scanRespToolCalls(raw []byte, span jsonSpan, scratch *[]jsonSpan, esc *[]byte, acc *[]streamToolCall, accIndex *map[int]int, argsPeak *int, memo *chunkMemo) bool {
	if span.Start < 0 || span.End > len(raw) || span.Start >= span.End || raw[span.Start] != '[' {
		return false
	}
	// Promote the index map on the stream's FIRST tool call: a chunk with
	// none never pays for one, and every later call reuses the same map.
	if *accIndex == nil {
		*accIndex = respTCIndexGet()
	}
	idxAt := *accIndex
	arrEnd := span.End - 1 // the ']' the span's End sits just past
	if raw[arrEnd] != ']' {
		return false
	}
	// Cursor walk driven by scanJSONObjectAt's own object end: the
	// element scan IS the bound scan. jsonArrayElementSpans first ran
	// scanJSONValue over each element (a depth walk plus a string scan
	// of every byte) and scanJSONObjectAt then re-walked the same bytes
	// building spans -- two passes over every tool-call object per
	// event. Parity notes versus that walk: a structural failure stops
	// the walk keeping the folds so far (jsonArrayElementSpans's false
	// was ignored here), while a callback decline (non-object element,
	// malformed member) declines the whole call.
	j := skipJSONSpace(raw, span.Start+1)
	for j < arrEnd {
		if raw[j] != '{' {
			return false
		}
		obj, ok := scanJSONObjectAtMemo(raw, j, *scratch, memo)
		if !ok {
			return false
		}
		*scratch = obj.Spans
		// Tool-call members in ONE pass (was four findJSONMember walks):
		// collect the last-wins spans first, because index must resolve
		// before the target slot exists -- and a declined index must not
		// have created a slot the old fold order created either. The
		// apply order below is the old order (index, then id/type/
		// function), so side effects match member-for-member.
		var idxSpan, idSpan, typeSpan, fnSpan jsonSpan
		haveIdx, haveID, haveType, haveFn := false, false, false, false
		for _, sp := range obj.Spans {
			switch {
			case spanKeyEq(sp.Key, "index"):
				idxSpan, haveIdx = sp, true
			case spanKeyEq(sp.Key, "id"):
				idSpan, haveID = sp, true
			case spanKeyEq(sp.Key, "type"):
				typeSpan, haveType = sp, true
			case spanKeyEq(sp.Key, "function"):
				fnSpan, haveFn = sp, true
			}
		}
		idx := 0
		if haveIdx {
			n, nok := spanIndexValue(raw, idxSpan)
			if !nok {
				return false
			}
			idx = n
		}
		pos, exists := idxAt[idx]
		fresh := !exists
		if fresh {
			*acc = append(*acc, streamToolCall{Index: idx})
			pos = len(*acc) - 1
			idxAt[idx] = pos
		}
		target := &(*acc)[pos]
		if haveID {
			b, bok := spanBytesValueScratch(raw, idSpan, esc)
			if !bok {
				return false
			}
			if len(b) > 0 {
				target.setID(b)
			}
		}
		if haveType {
			b, bok := spanBytesValueScratch(raw, typeSpan, esc)
			if !bok {
				return false
			}
			if len(b) > 0 {
				target.setType(b)
			}
		}
		if haveFn {
			if fnSpan.Start >= len(raw) || raw[fnSpan.Start] != '{' {
				return false
			}
			// fobj reads from the same scratch: obj was already consumed
			// above, and nothing past here needs its spans.
			fobj, ok := scanJSONObjectAtMemo(raw, fnSpan.Start, *scratch, memo)
			if !ok {
				return false
			}
			*scratch = fobj.Spans
			// Function members in ONE pass, last-wins (was two walks).
			var nameSpan, argsSpan jsonSpan
			haveName, haveArgs := false, false
			for _, sp := range fobj.Spans {
				switch {
				case spanKeyEq(sp.Key, "name"):
					nameSpan, haveName = sp, true
				case spanKeyEq(sp.Key, "arguments"):
					argsSpan, haveArgs = sp, true
				}
			}
			if haveName {
				b, bok := spanBytesValueScratch(raw, nameSpan, esc)
				if !bok {
					return false
				}
				if len(b) > 0 {
					target.setName(b)
				}
			}
			if haveArgs {
				b, bok := spanBytesValueScratch(raw, argsSpan, esc)
				if !bok {
					return false
				}
				if len(b) > 0 {
					// Fresh-target peak pre-grow only, mirroring
					// commitAccumulate (Round 39): an existing
					// target's length IS the peak, so a guarded
					// grow there would copy the prefix every delta.
					if argsPeak != nil && len(target.argsB) == 0 && len(b) > 0 {
						target.argsB = make([]byte, 0, argsAppendInit(argsPeak, len(b)))
					}
					target.appendArgs(b)
					if argsPeak != nil && len(target.argsB) > *argsPeak {
						*argsPeak = len(target.argsB)
					}
				}
			}
		}
		// Advance past this element: obj.End is its closing brace, so
		// the next cursor is End+1, then the ',' or ']' separator --
		// exactly jsonArrayElementSpans's post-element checks. A
		// structural failure here keeps the folds so far (true), a
		// decline above already returned false.
		j = skipJSONSpace(raw, obj.End+1)
		if j >= arrEnd {
			break
		}
		if raw[j] != ',' {
			break
		}
		j = skipJSONSpace(raw, j+1)
	}
	return true
}

// spanStringValue reads the JSON string at span. null reads as "" --
// the decoder's zero value for a string field -- and reports ok; any
// other non-string declines.
func spanStringValue(raw []byte, span jsonSpan) (string, bool) {
	return spanStringValueScratch(raw, span, nil)
}

// spanBytesValueScratch is spanStringValueScratch's byte-native twin:
// the same span validation and verdicts, returning the decoded value
// as bytes instead of a string. On the scratch path BOTH shapes are
// zero-copy: an unescaped value views raw, an escaped value decodes
// into *esc (capacity reused) and views it. The view is valid only
// until the next spanBytesValueScratch call on the same scratch, so
// the caller must copy it out (into a builder or accumulator field)
// before reading the next field -- scanRespToolCalls folds each field
// into the accumulator immediately for exactly this reason. With a
// nil scratch the result is an owned copy, safe to retain.
// spanStringValueScratch's string form is built on this, so the two
// readers can never disagree on a verdict.
func spanBytesValueScratch(raw []byte, span jsonSpan, esc *[]byte) ([]byte, bool) {
	if span.Start < 0 || span.End > len(raw) || span.Start >= span.End {
		return nil, false
	}
	if raw[span.Start] == 'n' {
		if span.End-span.Start == 4 && string(raw[span.Start:span.End]) == "null" {
			return nil, true
		}
		return nil, false
	}
	if raw[span.Start] != '"' {
		return nil, false
	}
	text, escaped, end, ok := fastJSONString(raw, span.Start)
	if !ok || end != span.End {
		return nil, false
	}
	if !escaped {
		return text, true
	}
	if esc == nil {
		b, uok := unescapeJSONStringBytes(raw, span.Start, end)
		if !uok {
			return nil, false
		}
		return b, true
	}
	*esc = (*esc)[:0]
	b, uok := unescapeJSONStringInto(*esc, raw, span.Start, end)
	if !uok {
		return nil, false
	}
	*esc = b
	return b, true
}

// spanStringValueScratch is spanStringValue with a caller-owned unescape
// scratch: an escaped value decodes into it (capacity reused across
// members) and is copied to the returned string before the next call, so
// the scratch never aliases a result. nil scratch allocates per call.
//
// Zero-copy contract: with a non-nil scratch BOTH paths return a view
// (into raw, or into the unescape scratch) that is valid only until the
// next call on the same scratch. Every caller with a scratch copies the
// value out within the same event -- translateChatSSETools folds fields
// into builders and accumulator []byte fields before the next read -- so
// the view never outlives the scanner buffer it aliases. The no-scratch
// path (spanStringValue: model patches, the markup scrubber) copies,
// because those readers retain substrings across events (the scrubber's
// held fragment) and must not alias the line buffer.
func spanStringValueScratch(raw []byte, span jsonSpan, esc *[]byte) (string, bool) {
	b, ok := spanBytesValueScratch(raw, span, esc)
	if !ok {
		return "", false
	}
	if len(b) == 0 {
		return "", true
	}
	if esc != nil {
		// spanBytesValueScratch's scratch view: valid until the next
		// call on this scratch, exactly like the unescaped view.
		return unsafe.String(unsafe.SliceData(b), len(b)), true
	}
	return string(b), true
}

// spanStringValueEvent reads a string field whose value is retained
// past the next scratch use (content/reasoning_content: the translate
// loop consumes them after the tool-call fold). An unescaped value
// views raw -- safe, raw outlives the event -- but an escaped value
// must materialize: *esc is clobbered by scanRespToolCalls' field
// reads within the same event, and an aliased view would silently
// become the last tool field read. The copy is the ownership price
// for a value that crosses the fold; tool-call fields themselves
// fold immediately and never pay it (spanBytesValueScratch).
func spanStringValueEvent(raw []byte, span jsonSpan, esc *[]byte) (string, bool) {
	b, ok := spanBytesValueScratch(raw, span, esc)
	if !ok {
		return "", false
	}
	if esc != nil && len(b) > 0 && len(*esc) > 0 && &b[0] == &(*esc)[0] {
		return string(b), true
	}
	if len(b) == 0 {
		return "", true
	}
	return unsafe.String(unsafe.SliceData(b), len(b)), true
}

// spanIndexValue reads a tool-call index: a plain decimal integer, the
// only shape the decoder's int field and this reader agree on.
func spanIndexValue(raw []byte, span jsonSpan) (int, bool) {
	if span.Start < 0 || span.End > len(raw) || span.Start >= span.End {
		return 0, false
	}
	return parseSmallInt(raw[span.Start:span.End])
}

// decodeRespChunk is the old per-event decoder, kept verbatim as the
// fallback for every shape scanRespChunkScratch declines. It fails exactly
// where the old Unmarshal failed, so the caller keeps the old
// "skip the event" behaviour there.
func decodeRespChunk(raw []byte) (respChunk, error) {
	var chunk struct {
		Choices []struct {
			Delta struct {
				Content          string `json:"content"`
				ReasoningContent string `json:"reasoning_content"`
				ToolCalls        []struct {
					Index    int    `json:"index"`
					ID       string `json:"id"`
					Type     string `json:"type"`
					Function struct {
						Name      string `json:"name"`
						Arguments string `json:"arguments"`
					} `json:"function"`
				} `json:"tool_calls"`
			} `json:"delta"`
		} `json:"choices"`
		Usage *struct {
			CompletionTokens int `json:"completion_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &chunk); err != nil {
		return respChunk{}, err
	}
	var out respChunk
	if chunk.Usage != nil {
		out.usage = chunk.Usage.CompletionTokens
	}
	if len(chunk.Choices) > 0 {
		ch := chunk.Choices[0]
		out.first.Delta.Content = ch.Delta.Content
		out.first.Delta.ReasoningContent = ch.Delta.ReasoningContent
		for _, tc := range ch.Delta.ToolCalls {
			out.first.Delta.ToolCalls = append(out.first.Delta.ToolCalls, respToolCallDelta{
				Index:        tc.Index,
				ID:           tc.ID,
				Type:         tc.Type,
				FunctionName: tc.Function.Name,
				FunctionArgs: tc.Function.Arguments,
			})
		}
	}
	return out, nil
}

// parseSSEError reports whether an SSE data payload is an upstream error
// event, and returns its code and message. It tolerates the several shapes
// providers use: a top-level {"error":{...}}, or a bare {"message":...,
// "type":...} with no choices.
//
// The full decode runs only when the payload could be an error event:
// a top-level "error" member, or no "choices" member with a "message"
// member. A normal chunk carries neither shape, and the needle scan
// (the same one the chat hot path uses) proves it is not an error event
// without decoding the whole payload -- that decode was ~25% of the
// Responses translation cost. The span walk judges the two shapes'
// membership exactly; the decoder still reads the fields, so every
// error payload decodes identically to the old code. A payload the
// walk cannot scan (not a whole-document object, a member it cannot
// bound) takes the decode, whose verdict is unchanged.
func parseSSEError(raw []byte) (code, message string, ok bool) {
	return parseSSEErrorScratch(raw, nil)
}

// parseSSEErrorScratch is parseSSEError with a caller-owned spans
// scratch, so the gate scan reuses the stream's span capacity instead
// of allocating a fresh spans slice per event.
//
// Round 51: a two-needle pre-filter skips the root scan entirely on the
// ordinary chunk. Admission is a SUPERSET of the old scan+decode
// triggers -- a `\u` anywhere (every escaped spelling of the "error" /
// "message" keys carries one), an "error" key hit, or a "message" key
// hit -- and decodeSSEError remains the final judge on admitted
// payloads, so a superset admission can only cost a decode the old gate
// also paid (the `{"erro\u0072":...}` shape already decodes; a `\u` in
// content now decodes too and returns not-error). A miss proves no
// trigger exists: a plain "error"/"message" key needs its needle hit,
// an escaped key needs its `\u`.
//
// sseErrorNeedleHit is NOT scanKeyNeedles trimmed: that scan's early
// exit needs all five families, and an ordinary chunk never sets
// usage/tool_calls, so borrowing it walked every quote to end-of-input
// (~19% cum measured) -- worse than the root scan it replaced. This
// probe returns on the FIRST hit of either family and descends only on
// the 'e'/'m' quote successors.
var sseUnicodeEscape = []byte(`\u`)

func sseErrorNeedleHit(raw []byte) bool {
	for i := 0; i < len(raw); {
		var j int
		if len(raw)-i <= 256 {
			j = indexQuoteSWAR(raw[i:])
		} else {
			j = bytes.IndexByte(raw[i:], '"')
		}
		if j < 0 {
			return false
		}
		i += j
		if i+1 < len(raw) {
			switch raw[i+1] {
			case 'e', 'E':
				if bytes.HasPrefix(raw[i:], needleError) {
					if needleIsJSONKey(raw[i+len(needleError):]) {
						return true
					}
				} else if k := foldedNeedleKey(raw[i+1:], "error"); k > 0 {
					if needleIsJSONKey(raw[i+1+k:]) {
						return true
					}
				} else if escapedNeedle(raw, i) && bytes.HasPrefix(raw[i+1:], needleErrorEsc) {
					return true
				}
			case 'm', 'M':
				if k := foldedNeedleKey(raw[i+1:], "message"); k > 0 {
					if needleIsJSONKey(raw[i+1+k:]) {
						return true
					}
				}
			}
		}
		i++
	}
	return false
}

// foldedNeedleKey reports whether b starts with a quoted ASCII key whose
// letters case-fold to name: the closing quote sits at len(name), both
// quotes bound the span, and every letter matches ignoring case. It
// returns the key's quoted length (len(name)+2) on a hit, 0 otherwise.
// encoding/json matches struct field tags case-insensitively, so a
// {"Error":...} payload IS an error event to decodeSSEError; the gate
// must admit every folded spelling to the decode. Escaped spellings
// carry no plain letters to fold -- the `\u` superset admits those.
func foldedNeedleKey(b []byte, name string) int {
	if len(b) < len(name)+1 || b[len(name)] != '"' {
		return 0
	}
	for i := 0; i < len(name); i++ {
		c := b[i]
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != name[i] {
			return 0
		}
	}
	return len(name) + 1
}

// spanKeyFoldEq is spanKeyEq under ASCII case folding: the decoder's
// field matching folds, so the gate's membership must too. Span keys
// are escape-decoded at scan time, so folded escaped spellings
// (`\u0045rror`) fold here as well.
func spanKeyFoldEq(key []byte, name string) bool {
	if len(key) != len(name) {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := key[i]
		if 'A' <= c && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != name[i] {
			return false
		}
	}
	return true
}

func hasFoldedMember(obj jsonObject, name string) bool {
	for _, sp := range obj.Spans {
		if spanKeyFoldEq(sp.Key, name) {
			return true
		}
	}
	return false
}

// respRootErrFacts carries the error gate's root-scan admissions folded out
// of scanRespChunkFacts' root pass (Round 67): exactError is a top-level
// "error" member, foldedError a case-folded "error" member, and
// messageNoChoices a top-level "message" member with no "choices" member.
// hasFacts reports that the fold ran (the root scan succeeded); a declined
// scan leaves it false and the caller falls back to parseSSEErrorScratch.
type respRootErrFacts struct {
	exactError       bool
	foldedError      bool
	messageNoChoices bool
	hasFacts         bool
}

// parseSSEErrorGate is parseSSEErrorScratch's verdict with the root facts
// already known: the root-scan admissions read from facts instead of a second
// scan, and with facts in hand they decide outright (no pre-filter: the
// needle/`\u` sweeps can only admit, and every admission they could make is
// already a fact -- see parseSSEErrorGate's body). A payload the root scan
// declined has no facts and resolves through parseSSEErrorScratch, pre-filter
// included, exactly as before.
func parseSSEErrorGate(raw []byte, scratch *[]jsonSpan, facts respRootErrFacts) (code, message string, ok bool) {
	if !facts.hasFacts {
		return parseSSEErrorScratch(raw, scratch)
	}
	// Facts in hand, the needle/`\u` pre-filter is dead weight: it only ever
	// ADMITS a payload to the decode, and every admission it could make is
	// already covered by the facts -- a root member the scan resolves to
	// "error" (case-folded, escape-decoded, exactly what decodeSSEError's
	// Unmarshal binds to) or a root "message" with no "choices". The two
	// whole-payload sweeps existed to spare a decode on a payload the scan
	// could NOT judge, which is the hasFacts=false branch above.
	if facts.exactError || facts.foldedError || facts.messageNoChoices {
		return decodeSSEError(raw)
	}
	return "", "", false
}

func parseSSEErrorScratch(raw []byte, scratch *[]jsonSpan) (code, message string, ok bool) {
	if !bytes.Contains(raw, sseUnicodeEscape) && !sseErrorNeedleHit(raw) {
		return "", "", false
	}
	var root jsonObject
	var scanOK bool
	if scratch != nil {
		root, scanOK = scanJSONObjectScratch(raw, *scratch)
		if scanOK {
			*scratch = root.Spans
		}
	} else {
		root, scanOK = scanJSONObject(raw)
	}
	if scanOK {
		if _, hasError := findJSONMember(root, "error"); hasError {
			return decodeSSEError(raw)
		}
		// encoding/json folds field-name case: a folded "error" member
		// (plain or escape-decoded) is an error event to the decoder, so
		// the gate admits it too -- gated must equal decode.
		if hasFoldedMember(root, "error") {
			return decodeSSEError(raw)
		}
		if _, hasChoices := findJSONMember(root, "choices"); !hasChoices {
			if _, hasMessage := findJSONMember(root, "message"); hasMessage {
				return decodeSSEError(raw)
			}
		}
		return "", "", false
	}
	return decodeSSEError(raw)
}

func decodeSSEError(raw []byte) (code, message string, ok bool) {
	var probe struct {
		Error *struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    string `json:"code"`
		} `json:"error"`
		Choices []json.RawMessage `json:"choices"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return "", "", false
	}
	if probe.Error != nil {
		return firstNonEmpty(probe.Error.Code, probe.Error.Type), probe.Error.Message, true
	}
	// Some providers emit the error fields at the top level with no choices
	// and no error wrapper.
	if len(probe.Choices) == 0 && bytes.Contains(raw, []byte(`"message"`)) {
		var flat struct {
			Message string `json:"message"`
			Type    string `json:"type"`
			Code    string `json:"code"`
		}
		if err := json.Unmarshal(raw, &flat); err == nil && flat.Message != "" {
			return firstNonEmpty(flat.Code, flat.Type), flat.Message, true
		}
	}
	return "", "", false
}

// statusForStreamError maps an upstream error code to an HTTP-ish status so
// the normal cooldown escalation applies to a mid-stream failure.
func statusForStreamError(code string) int {
	switch strings.ToLower(code) {
	case "rate_limit_exceeded", "rate_limit_error":
		return 429
	case "insufficient_quota":
		return 429
	case "server_error", "internal_server_error":
		return 500
	case "overloaded_error":
		return 503
	default:
		// 502: the upstream spoke SSE but not with anything we can use.
		return 502
	}
}

// lastFinishReason derives a finish reason from the accumulated tool calls:
// a turn that produced tool calls ends with "tool_calls", otherwise "stop".
func lastFinishReason(tcs []streamToolCall) string {
	if len(tcs) > 0 {
		return "tool_calls"
	}
	return "stop"
}

// registerPatchCalls folds tool calls extracted by a model patch into
// the running accumulator, assigning each the smallest index not yet
// used so a patch call never collides with an upstream tool call.
func registerPatchCalls(tcs *[]streamToolCall, calls []PatchToolCall) {
	for _, c := range calls {
		idx := 0
		for {
			used := false
			for _, existing := range *tcs {
				if existing.Index == idx {
					used = true
					break
				}
			}
			if !used {
				break
			}
			idx++
		}
		accumulateResponsesToolCall(tcs, idx, c.ID, "function", c.Name, c.Arguments)
	}
}

// accumulateResponsesToolCall folds one Chat Completions tool_call delta into
// the running accumulator, mirroring the chat path's accumulation so a tool
// call split across many deltas arrives whole. Deltas are matched by their
// index field, not by slice position, because providers may skip or reorder
// them.
func accumulateResponsesToolCall(tcs *[]streamToolCall, idx int, id, typ, name, args string) {
	var target *streamToolCall
	for i := range *tcs {
		if (*tcs)[i].Index == idx {
			target = &(*tcs)[i]
			break
		}
	}
	if target == nil {
		*tcs = append(*tcs, streamToolCall{Index: idx})
		target = &(*tcs)[len(*tcs)-1]
	}
	if id != "" {
		target.setID([]byte(id))
	}
	if typ != "" {
		target.setType([]byte(typ))
	}
	if name != "" {
		target.setName([]byte(name))
	}
	if args != "" {
		target.appendArgs([]byte(args))
	}
}

// writeDegradedResponsesSSE emits a degraded Responses completion when the
// streaming fallback chain is exhausted. It sends a minimal Responses event
// sequence: output_text.delta (empty) -> output_text.done -> content_part.done ->
// output_item.done -> response.completed, so the client receives a valid
// terminal event instead of hanging or seeing a chat-shaped chunk.
// writeCycleExhaustedResponsesSSE terminates a Responses stream whose walk spent
// every cycling window it is allowed. response.failed is the terminal event: a
// response.completed would tell the client it was served an empty response,
// which is the invisible failure the cycling policy exists to prevent.
func writeCycleExhaustedResponsesSSE(w http.ResponseWriter, flusher http.Flusher, logicalModel string, elapsed time.Duration) {
	respID := responseIDPrefix + newCorrelationID("")
	blob, _ := json.Marshal(map[string]any{
		"type": evResponseFailed,
		"response": map[string]any{
			"id":         respID,
			"object":     "response",
			"created_at": time.Now().Unix(),
			"status":     "failed",
			"model":      logicalModel,
			"output":     []item{},
			"error":      &respError{Code: "503", Message: cycleExhaustedMessage(elapsed), Type: "service_unavailable_error"},
		},
	})
	fmt.Fprintf(w, "event: %s\ndata: %s\n\n", evResponseFailed, blob)
	flusher.Flush()
}

// writeDegradedResponsesSSE emits a degraded Responses completion. The
// degraded counter is bumped here, not only in the JSON path: the streaming
// surfaces answered clients with an empty completion while
// airouter_degraded_fallbacks_total stayed at 0, because nothing on this
// path touched the metric. A metric that is exposed must be incremented at
// the real path.
func writeDegradedResponsesSSE(g *GatewayContext, w http.ResponseWriter, flusher http.Flusher, logicalModel string) {
	if g != nil && g.metrics != nil {
		g.metrics.DegradedFallback("unavailable")
	}
	respID := responseIDPrefix + newCorrelationID("")
	msgID := newCorrelationID("msg")
	now := time.Now().Unix()

	// Send a minimal delta so clients waiting on output_text.delta unblock.
	delta := map[string]any{
		"type":            evOutputTextDelta,
		"sequence_number": 0,
		"item_id":         msgID,
		"delta":           "",
	}
	blob, _ := json.Marshal(delta)
	fmt.Fprintf(w, "event: %s\ndata: %s\n\n", evOutputTextDelta, blob)
	flusher.Flush()

	// output_text.done
	done := map[string]any{
		"type":            evOutputTextDone,
		"sequence_number": 1,
		"item_id":         msgID,
		"text":            "",
	}
	blob, _ = json.Marshal(done)
	fmt.Fprintf(w, "event: %s\ndata: %s\n\n", evOutputTextDone, blob)
	flusher.Flush()

	// content_part.done
	partDone := map[string]any{
		"type":            evContentPartDone,
		"sequence_number": 2,
		"item_id":         msgID,
		"part_index":      0,
		"part":            map[string]any{"type": "output_text", "text": ""},
	}
	blob, _ = json.Marshal(partDone)
	fmt.Fprintf(w, "event: %s\ndata: %s\n\n", evContentPartDone, blob)
	flusher.Flush()

	// output_item.done
	itemDone := map[string]any{
		"type":            evOutputItemDone,
		"sequence_number": 3,
		"output_index":    0,
		"item": map[string]any{
			"type":    "message",
			"id":      msgID,
			"role":    "assistant",
			"content": []map[string]any{{"type": "output_text", "text": ""}},
		},
	}
	blob, _ = json.Marshal(itemDone)
	fmt.Fprintf(w, "event: %s\ndata: %s\n\n", evOutputItemDone, blob)
	flusher.Flush()

	// response.completed (terminal sentinel)
	completed := map[string]any{
		"type":            evResponseCompleted,
		"sequence_number": 4,
		"response": map[string]any{
			"id":         respID,
			"object":     "response",
			"created_at": now,
			"status":     "completed",
			"model":      logicalModel,
			"output": []map[string]any{
				{"type": "message", "id": msgID, "role": "assistant", "content": []map[string]any{{"type": "output_text", "text": ""}}},
			},
		},
	}
	blob, _ = json.Marshal(completed)
	fmt.Fprintf(w, "event: %s\ndata: %s\n\n", evResponseCompleted, blob)
	flusher.Flush()
}
