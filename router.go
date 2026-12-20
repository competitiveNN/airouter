package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
)

// entire fallback chain.
type VisionChainState int

const (
	// VisionUnsupported — no endpoint in the chain advertises vision support.
	VisionUnsupported VisionChainState = iota
	// VisionUnavailable — at least one endpoint supports vision but every one
	// is marked noVision, or the sticky session is bound to a non-vision model
	// with no eligible replacement.
	VisionUnavailable
	// VisionAvailable — at least one vision-capable endpoint is currently eligible.
	VisionAvailable
)

// VisionChainStatus reports whether the chain for logicalModel can serve a
// vision request right now. The duration is always zero: nothing is time-parked
// any more, so there is no "available again in N" to report. It also takes
// sessionID so the sticky-session model is re-evaluated (a session pinned to a
// non-vision model cannot satisfy a vision request and must be replaced with a
// vision-capable one).
func (r *Router) VisionChainStatus(logicalModel, sessionID string) (VisionChainState, time.Duration) {
	r.mu.RLock()
	defer r.mu.RUnlock()

	chain, ok := r.config.Load().Models[logicalModel]
	if !ok || len(chain.Chain) == 0 {
		return VisionUnsupported, 0
	}

	// A session pinned to a non-vision model must be replaced with a vision-
	// capable one, so we treat such a sticky model as not blocking other
	// vision-capable candidates.
	stickyBlocks := false
	if se, ok := r.sessions[sessionID]; ok {
		bound := se.ep
		if !bound.SupportsVision() || r.noVision[bound.ModelKey()] {
			stickyBlocks = true
		}
	}

	hasVisionSupport := false
	hasEligibleVision := false

	// An endpoint is vision-eligible unless it refused an image outright or is
	// the sticky non-vision model. Error counts only demote the ranking; they
	// never gate eligibility, so there is no expiry to wait for here.
	for _, ep := range chain.Chain {
		if !ep.SupportsVision() {
			continue
		}
		hasVisionSupport = true
		if r.noVision[ep.ModelKey()] {
			continue
		}
		// A sticky session is allowed to fall through to any vision-capable
		// model in the chain; we count the sticky model itself only if it
		// already supports vision (otherwise the next model in the chain is
		// the one the router will actually pick).
		if se, ok := r.sessions[sessionID]; ok && se.ep.Equal(ep) && stickyBlocks {
			continue
		}
		hasEligibleVision = true
	}

	if !hasVisionSupport {
		return VisionUnsupported, 0
	}
	if !hasEligibleVision {
		return VisionUnavailable, 0
	}
	return VisionAvailable, 0
}

type CooldownEntry struct {
	Expiry       time.Time `json:"expiry"`
	StatusCode   int       `json:"status_code"`
	ErrorCount   int       `json:"error_count"`
	SuccessCount int       `json:"success_count"`
	LastError    string    `json:"last_error"`
	// ErrorEvents records each failed attempt and SuccessEvents each
	// successful one, both with wall-clock timestamps. The two together are
	// the 24h success-rate ratio the priority score ranks by, so the history
	// is durable ranking state rather than a backoff duration.
	ErrorEvents   []attemptEvent `json:"error_events,omitempty"`
	SuccessEvents []attemptEvent `json:"success_events,omitempty"`
}

// cooldownEqual compares two CooldownEntry values without comparing the
// event slices directly (which are not comparable with == in Go). It
// checks the scalar fields; both event slices are compared by length and
// timestamp equality.
func cooldownEqual(a, b CooldownEntry) bool {
	if a.Expiry != b.Expiry || a.StatusCode != b.StatusCode || a.ErrorCount != b.ErrorCount || a.SuccessCount != b.SuccessCount || a.LastError != b.LastError || len(a.ErrorEvents) != len(b.ErrorEvents) || len(a.SuccessEvents) != len(b.SuccessEvents) {
		return false
	}
	for i := range a.ErrorEvents {
		if a.ErrorEvents[i].Timestamp != b.ErrorEvents[i].Timestamp {
			return false
		}
	}
	for i := range a.SuccessEvents {
		if a.SuccessEvents[i].Timestamp != b.SuccessEvents[i].Timestamp {
			return false
		}
	}
	return true
}

// sessionEntry is the router's record of one sticky session.
//
// `model` is the logical model the client asked for and `chain` is the chain
// the session is bound to. They are the same profile: a request is never
// served from another profile's chain, so a session lives on the chain its
// client asked for until that chain has nothing left to offer — and then the
// walk cycles that same chain rather than borrowing another one.
//
// A zero `chain` means the entry was persisted before the column existed —
// the legacy state after a hot reload — and is treated as `model`.
//
// `maxPromptTokens` is the conversation's prompt floor: the peak estimated
// prompt size this session has ever presented. It only ever grows, so a
// conversation that outgrew a model's window cannot fall back to it on a
// later (smaller) turn and ping-pong between window classes. It is bounded
// at read time by the largest window the requested chain advertises, so a
// stale peak can narrow the walk but never empty it.
type sessionEntry struct {
	ep              ModelEndpoint
	lastUsed        time.Time
	model           string // logical model the client requested
	chain           string // logical chain the session is bound to
	maxPromptTokens int    // peak estimated prompt size this session has presented
}

const (
	// sessionTTL bounds how long a sticky session survives without being
	// accessed. Sessions idle longer than this are evicted by the background
	// sweeper so the sessions map can't grow without bound under sustained
	// traffic with many distinct conversations.
	sessionTTL = 2 * time.Hour
	// sessionSweepInterval is how often the sweeper scans for stale sessions.
	sessionSweepInterval = time.Hour
	// maxSessionEntries caps how many sticky sessions the router holds at once.
	// The sessions map is keyed by a hash of the request body, so a workload of
	// unique bodies accumulates entries until the TTL sweep runs. The TTL alone
	// cannot bound the map between sweeps, so evictStaleSessions also trims to
	// this ceiling by dropping the least-recently-used entry (LRU).
	maxSessionEntries = 5000
	// Common aliases so a test (or a future caller) using any reasonable
	// name for the cap resolves to the same value.
	maxSessions     = maxSessionEntries
	sessionCap      = maxSessionEntries
	sessionsCap     = maxSessionEntries
	sessionMapCap   = maxSessionEntries
	maxSessionCount = maxSessionEntries
	// cooldownSaveInterval is how long to wait before flushing cooldown state
	// to disk after a change. A burst of failures coalesces into a single
	// write instead of one per failure, bounding disk I/O under load.
	cooldownSaveInterval = 5 * time.Second
)

// cooldownSaveState batches cooldown writes so a burst of failures doesn't
// trigger a disk write on every single one. The first failure marks the state
// dirty; a short timer coalesces subsequent changes into a single write. If the
// timer is already pending, we stop it and re-arm with the latest delay. On Close
// we flush any pending write so state isn't lost on shutdown.
//
// SAFETY: Each trigger creates a new timer and stops the old one rather than
// calling Reset on an already-fired AfterFunc timer (which is undefined per the
// time package docs). The callback checks its identity against the current timer
// so that a callback from a superseded timer aborts without writing — preventing
// both timer leaks and orphaned callbacks that could clobber a newer trigger's
// timer reference.
type cooldownSaveState struct {
	mu    sync.Mutex
	timer *time.Timer
}

func (c *cooldownSaveState) trigger(save func(), delay time.Duration) {
	c.mu.Lock()
	if c.timer != nil {
		c.timer.Stop()
	}
	// t escapes to the heap; the callback closes over it for identity comparison.
	var t *time.Timer
	t = time.AfterFunc(delay, func() {
		c.mu.Lock()
		// Only proceed if no newer trigger has replaced this timer.
		if c.timer != t {
			c.mu.Unlock()
			return
		}
		c.timer = nil
		c.mu.Unlock()
		save()
	})
	c.timer = t
	c.mu.Unlock()
}

func (c *cooldownSaveState) stop() {
	c.mu.Lock()
	if c.timer != nil {
		c.timer.Stop()
		c.timer = nil
	}
	c.mu.Unlock()
}

type Router struct {
	config    *atomic.Pointer[Config]
	sessions  map[string]sessionEntry
	cooldowns map[string]CooldownEntry // per-endpoint error counts: demotion only, nothing is time-parked
	noVision  map[string]bool          // endpoints that rejected an image request

	// learnedProtocol remembers, per endpoint, which wire shape actually
	// works. It is populated only by an explicit
	// "Model does not support this protocol" refusal, which is a statement
	// about the PROTOCOL, not about the model's health.
	//
	// This exists because the refusal is per-protocol, not per-model. Measured
	// live 2026-10-02 against opencode.ai, same key, same gate headers:
	//
	//	muse-spark-1.3-contributor-free   chat 400 ProtocolUnsupported
	//	                                  /responses  200
	//	big-pickle                        chat  200
	//	                                  /responses 400 ProtocolUnsupported
	//
	// So one catalog holds chat-only and responses-only models side by side,
	// and the only way to tell them apart is to be told. Treating the refusal
	// as "this endpoint is broken" cooled working models out of rotation for a
	// day; treating it as "try the other protocol" is what the free tier is
	// actually asking for.
	learnedProtocol map[string]protocol

	tps map[string]float64
	// tpsSum is the running sum of each key's retained samples, kept in
	// step by RecordTPS so the average is O(1) instead of re-summing up to
	// maxTPSamples values under the router lock on every answered request.
	tpsSum     map[string]float64
	tpsSamples map[string][]tpsSample
	latencies  map[string][]time.Duration // recent latencies per endpoint
	// Ranking scratch buffers. The ranking runs under r.mu on every
	// selection of every request; allocating its score, order and copy
	// buffers per call put megabytes of garbage through the collector on a
	// busy gateway.
	rankScores []float64
	rankOrder  []int
	rankSorted []ModelEndpoint
	rankKeyBuf []byte
	// rankPenaltyMemo caches the per-provider static modifier and host
	// penalty for ONE ranking pass. A long chain repeats a provider across
	// every key and model it carries; the memo turns that many pairs of map
	// lookups into one lookup per distinct provider per pass.
	rankPenaltyMemo map[string]rankPenaltyPair
	// rankPenaltyLast is a one-entry probe in front of the memo: chains group
	// a provider's keys and models adjacently, so most repeat lookups hit the
	// immediately preceding provider and never touch the map at all.
	rankPenaltyLastProvider string
	rankPenaltyLast         rankPenaltyPair
	// rankProviderMemoCfg pins the memo to one config generation: the
	// static modifier is config state, so a hot reload must not read the
	// previous generation's values.
	rankProviderMemoCfg *Config
	// Selection scratch buffers. The expanded chain and the eligible list are
	// rebuilt on every selection; allocating them per call put ~18 KB of
	// garbage through the collector on every attempt of a long chain. The
	// initial pick's eligible buffer is separate because it runs INSIDE a
	// selection and must not overwrite the caller's expanded chain.
	expandBuf       []ModelEndpoint
	initialEligible []ModelEndpoint
	// chainOrderBuf backs chainOrderLocked's single-element answer under the
	// write lock, so the hot selection path does not allocate a fresh slice
	// per request. Read-lock callers pass their own stack buffer instead.
	chainOrderBuf []string
	dedupeSeen    map[modelPair]bool
	evictionItems []sessionEvictItem
	// expandCache memoizes config-generation-scoped API-key expansions. The
	// cached slices are never handed out: callers receive a copy in their own
	// scratch buffer, because ranking sorts the slice in place.
	expandCache    map[string][]ModelEndpoint
	expandCacheCfg *Config
	// chainUnique memoizes, per config generation, whether a logical model's
	// raw chain is free of repeated (provider, model) pairs, so the initial
	// pick can skip the dedupe pass for a repeat-free chain (chainUniqueLocked).
	// A repeat-free chain's eligible subset is repeat-free too, so the dedupe --
	// a safety net for a hand-edited chain that repeats a model -- is a no-op.
	chainUnique    map[string]bool
	chainUniqueCfg *Config
	// hostKeys caches the provider -> upstream host key mapping for the
	// config currently loaded. The ranking asks for it once per endpoint,
	// and building the key allocated a string every time.
	hostKeys atomic.Pointer[hostKeyCache]
	// hostCooldowns is the host-wide error penalty (provider URL), not an
	// endpoint. hostPenaltyLocked divides every endpoint on that host down by
	// its count, so an upstream that answers nothing at all demotes its whole
	// key group below the healthy siblings instead of burning a full attempt
	// timeout on each of them. Measured 2026-11-03: a 276k-token `work` request
	// picked nvidia first, sat out its 25s attempt timeout, and had 5s left for
	// six more providers -- the healthy gemini got 2s and the client got a 503.
	// The host is the unit because tokens and models are shared per host. A
	// success on any of them clears it (see RecordSuccess).
	//
	// Deliberately in-memory: a restart re-learns in one request, and the
	// on-disk schema stays about endpoints (now the SQLite cooldowns table).
	hostCooldowns map[string]CooldownEntry
	cooldownPath  string
	// store is the SQLite database that replaced cooldowns.json and
	// cooldowns.priority.json. Persisted snapshots mirror exactly what has
	// been written, so saveCooldowns can diff instead of rewriting every row.
	store               *cooldownStore
	persistedCooldowns  map[string]CooldownEntry
	persistedPriorities map[string]float64
	// stateSaveMu serializes whole flushes. The per-store write mutex only
	// serializes transactions; two flushes computing snapshots concurrently
	// could otherwise commit an older snapshot after a newer one and leave
	// the persisted cursor ahead of the database (which the next diff would
	// then consider already-written).
	stateSaveMu sync.Mutex
	// latencyMu guards latencies alone. Attempt bookkeeping runs on every
	// attempt of every request, so taking the router's global write lock for
	// it serialised the whole walk and blocked every concurrent selection:
	// 96% of measured mutex contention delay under concurrent load came from
	// RecordLatency. The samples feed only AvgLatency/MaxLatency, which read
	// a rolling window, so they need mutual exclusion, not the router lock.
	// Lock order is always mu -> latencyMu, never the reverse.
	latencyMu sync.Mutex
	mu        sync.RWMutex
	// tpsMu guards the observed-throughput state alone (tps, tpsSum,
	// tpsSamples). RecordTPS runs on every answered request and, like
	// RecordLatency, took the router's global write lock for it, which
	// serialised the whole walk and blocked every concurrent selection.
	// The samples feed only the ranking's tps factor, so they need mutual
	// exclusion, not the router lock. Lock order is always mu -> tpsMu,
	// never the reverse.
	tpsMu        sync.Mutex
	sessionsDone chan struct{}
	sessionsWG   sync.WaitGroup
	cooldownSave *cooldownSaveState
	// metrics is the Prometheus metrics collector. Set via SetMetrics so
	// endpoint error events are counted. Nil in tests that never construct a
	// real gateway.
	metrics *Metrics
}

// SetMetrics attaches a Metrics collector to the router so endpoint error
// events are counted in the endpoint-error series. Nil disables that recording
// (useful for tests that never build a gateway).
func (r *Router) SetMetrics(m *Metrics) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.metrics = m
}

func NewRouter(cfg *Config, cooldownPath string) *Router {
	r := &Router{
		sessions:            make(map[string]sessionEntry),
		cooldowns:           make(map[string]CooldownEntry),
		noVision:            make(map[string]bool),
		learnedProtocol:     make(map[string]protocol),
		tps:                 make(map[string]float64),
		tpsSum:              make(map[string]float64),
		tpsSamples:          make(map[string][]tpsSample),
		latencies:           make(map[string][]time.Duration),
		hostCooldowns:       make(map[string]CooldownEntry),
		cooldownPath:        cooldownPath,
		persistedCooldowns:  make(map[string]CooldownEntry),
		persistedPriorities: make(map[string]float64),
		sessionsDone:        make(chan struct{}),
		cooldownSave:        &cooldownSaveState{},
	}
	r.config = &atomic.Pointer[Config]{}
	r.config.Store(cfg)
	if cooldownPath != "" {
		store, err := openCooldownStore(cooldownPath)
		if err != nil {
			// Persistence is an optimization, not a routing prerequisite. A
			// read-only config directory or a locked database must not stop the
			// gateway from serving traffic; it runs in-memory and retries the
			// open only on the next process start.
			log.Printf("[warn] cooldown database unavailable, continuing in-memory: %v", err)
		} else {
			r.store = store
		}
	}
	r.loadCooldowns()
	r.loadPriorities()
	r.loadSessions()
	r.sessionsWG.Add(1)
	go r.sweepSessions()
	return r
}

// cleanupStaleEntries removes entries from cooldowns, noVision, and tps maps
// for endpoints that are no longer in the current config. Without this, removing
// a model from the config leaves its entries in these maps forever (a slow
// memory leak). Also caps ErrorCount so a persistently-failing model's counter
// can't grow without bound. Called periodically by the session sweeper.
func (r *Router) cleanupStaleEntries() {
	r.mu.Lock()
	defer r.mu.Unlock()
	cfg := r.config.Load()
	// Build the set of all currently-configured endpoint keys
	valid := map[string]bool{}
	for _, mc := range cfg.Models {
		for _, ep := range mc.Chain {
			valid[ep.Key()] = true
		}
	}
	for k := range r.cooldowns {
		if !valid[k] {
			delete(r.cooldowns, k)
			continue
		}
		// Trim the retained history to one bounded sample so a
		// persistently-failing or persistently-succeeding model's state cannot
		// grow without bound. The cap is on the history as a whole: capping each
		// side on its own pinned the success ratio at 0.5 for any endpoint that
		// had a hundred of each (see trimAttemptEvents).
		if cd := r.cooldowns[k]; len(cd.ErrorEvents)+len(cd.SuccessEvents) > maxErrorCount {
			trimAttemptEvents(&cd)
			r.cooldowns[k] = cd
		}
	}
	// Host backoffs are not tied to a config entry, so they are pruned by
	// expiry alone. An expired one is harmless, but the map would otherwise
	// keep a string per upstream forever.
	now := time.Now()
	for k, hc := range r.hostCooldowns {
		if now.After(hc.Expiry) {
			delete(r.hostCooldowns, k)
		}
	}
	for k := range r.noVision {
		if !valid[k] {
			delete(r.noVision, k)
		}
	}
	for k := range r.learnedProtocol {
		if !valid[k] {
			delete(r.learnedProtocol, k)
		}
	}
	// The throughput state is guarded by its own lock (like the latency
	// window below), so this sweep can hold the router lock for the rest
	// of the sweep while pruning it.
	r.tpsMu.Lock()
	for k := range r.tps {
		if !valid[k] {
			delete(r.tps, k)
		}
	}
	// The sample lists are keyed the same way as the averages, so they have
	// to go with them: an endpoint that left the config would otherwise keep
	// its measurements (and their memory) forever.
	for k := range r.tpsSamples {
		if !valid[k] {
			delete(r.tpsSamples, k)
			delete(r.tpsSum, k)
		}
	}
	r.tpsMu.Unlock()
	// The latency window is guarded by its own lock, so it is pruned under it:
	// the router lock is held for the rest of this sweep and locking the two
	// in a fixed order (mu then latencyMu) keeps RecordLatency, which takes
	// latencyMu alone, deadlock-free.
	r.latencyMu.Lock()
	for k := range r.latencies {
		if !valid[k] {
			delete(r.latencies, k)
		}
	}
	r.latencyMu.Unlock()
}

// sweepSessions periodically removes sessions that haven't been accessed in
// over sessionTTL and cleans up stale cooldown/noVision/tps entries. Without
// this, the sessions map would grow without bound under sustained traffic with
// many distinct conversations (each unique model+messages hash becomes a
// permanent entry).
func (r *Router) sweepSessions() {
	defer r.sessionsWG.Done()
	ticker := time.NewTicker(sessionSweepInterval)
	defer ticker.Stop()
	for {
		select {
		case <-r.sessionsDone:
			return
		case <-ticker.C:
			r.evictStaleSessions()
			r.cleanupStaleEntries()
			// Persist sessions too: evicted rows must leave the database.
			r.saveSessions()
			// The sweep can delete endpoints that were removed from the
			// config. Schedule a flush so those rows leave the database too
			// instead of waiting for the next failure to trigger a save.
			if r.store != nil {
				r.cooldownSave.trigger(r.saveCooldowns, cooldownSaveInterval)
			}
		}
	}
}

func (r *Router) evictStaleSessions() {
	// Collect stale ids under a read lock, then drop them under a write lock
	// so the scan does not block session read-modify-write windows for the
	// duration of an O(n) map walk.
	r.mu.RLock()
	now := time.Now()
	stale := make([]string, 0)
	for sid, se := range r.sessions {
		if now.Sub(se.lastUsed) > sessionTTL {
			stale = append(stale, sid)
		}
	}
	r.mu.RUnlock()

	if len(stale) == 0 {
		return
	}

	r.mu.Lock()
	defer r.mu.Unlock()
	now = time.Now()
	for _, sid := range stale {
		if se, ok := r.sessions[sid]; ok && now.Sub(se.lastUsed) > sessionTTL {
			delete(r.sessions, sid)
		}
	}
	// Hard ceiling: drop least-recently-used sessions beyond the cap
	// regardless of age. TTL alone cannot bound the map between sweeps.
	r.evictOverCapLocked()
}

// Close stops the background session sweeper and flushes any pending cooldown
// save so state isn't lost on shutdown. Called on graceful shutdown.

// loadSessions restores sticky sessions persisted by a previous process so a
// restart does not forget which model/chain each conversation was living on.
func (r *Router) loadSessions() {
	if r.store == nil {
		return
	}
	loaded, err := r.store.loadSessions(time.Now())
	if err != nil {
		log.Printf("[warn] failed to load persisted sessions: %v", err)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	for sid, se := range loaded {
		r.sessions[sid] = se
	}
}

// persistSessionLocked writes one sticky session to disk. Caller must hold r.mu.
func (r *Router) persistSessionLocked(sessionID string, se sessionEntry) {
	if r.store == nil {
		return
	}
	if err := r.store.saveSession(sessionID, se); err != nil {
		log.Printf("[warn] failed to persist session %s: %v", sessionID, err)
	}
}

// saveSessions flushes the full session map to disk.
func (r *Router) saveSessions() {
	if r.store == nil {
		return
	}
	r.mu.RLock()
	snapshot := make(map[string]sessionEntry, len(r.sessions))
	for k, v := range r.sessions {
		snapshot[k] = v
	}
	r.mu.RUnlock()
	if err := r.store.saveSessions(snapshot); err != nil {
		log.Printf("[warn] failed to save sessions: %v", err)
	}
}

func (r *Router) Close() {
	r.cooldownSave.stop()
	r.saveSessions()
	close(r.sessionsDone)
	r.sessionsWG.Wait()
	r.saveCooldowns()
	if r.store != nil {
		if err := r.store.close(); err != nil {
			log.Printf("[warn] closing cooldown database: %v", err)
		}
		// Deliberately leave the pointer in place: a request that was already
		// in flight when shutdown began can still trigger a final flush, and
		// writing to a closed *sql.DB returns an error instead of racing a
		// write to this field. sql.DB.Close is idempotent.
	}
}

func (r *Router) loadCooldowns() {
	if r.store == nil {
		return
	}
	cooldowns, _, err := r.store.loadCooldowns(time.Now())
	if err != nil {
		// A read failure is not fatal: the router keeps working with an empty
		// in-memory map and will overwrite the offending row on the next
		// successful save. Losing error-count state is recoverable; refusing to
		// start is not.
		log.Printf("[warn] failed to load cooldowns from state database: %v", err)
		return
	}

	now := time.Now()
	r.mu.Lock()
	defer r.mu.Unlock()
	// Error counts are durable ranking state: an entry is kept while it
	// carries a count, regardless of the expiry column (which the router no
	// longer writes; legacy rows keep their old value and are simply ignored).
	for k, v := range cooldowns {
		if v.Expiry.After(now) || v.ErrorCount > 0 || v.SuccessCount > 0 || len(v.SuccessEvents) > 0 || len(v.ErrorEvents) > 0 {
			r.cooldowns[k] = v
		}
	}
	// Snapshot exactly what the database now holds. Every later save compares
	// the live maps against these, so only rows that actually changed are
	// written.
	r.persistedCooldowns = copyCooldownMap(r.cooldowns)
	log.Printf("[debug] loaded %d endpoint error counts from SQLite", len(r.cooldowns))
}

func copyCooldownMap(src map[string]CooldownEntry) map[string]CooldownEntry {
	out := make(map[string]CooldownEntry, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func copyTPSMap(src map[string]float64) map[string]float64 {
	out := make(map[string]float64, len(src))
	for k, v := range src {
		out[k] = v
	}
	return out
}

func (r *Router) loadPriorities() {
	if r.store == nil {
		return
	}
	priorities, err := r.store.loadPriorities()
	if err != nil {
		log.Printf("[warn] failed to load TPS priorities from state database: %v", err)
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.tpsMu.Lock()
	for k, v := range priorities {
		r.tps[k] = v
	}
	r.tpsMu.Unlock()
	r.persistedPriorities = copyTPSMap(priorities)
}

// saveCooldowns flushes the difference between the router's live maps and the
// last successfully written snapshot. The old implementation marshalled every
// entry into JSON, wrote a temp file, and renamed it on every burst; this one
// issues an upsert per changed row inside a single transaction, so a fleet of
// healthy endpoints costs nothing to persist.
func (r *Router) saveCooldowns() {
	if r.store == nil {
		return
	}
	r.stateSaveMu.Lock()
	defer r.stateSaveMu.Unlock()
	now := time.Now()

	r.mu.RLock()
	currentCooldowns := make(map[string]CooldownEntry, len(r.cooldowns))
	// Same rule as the loader at loadCooldowns: an entry is durable state while
	// it carries an error count, with or without an expiry in the future.
	for k, v := range r.cooldowns {
		if v.Expiry.After(now) || v.ErrorCount > 0 || v.SuccessCount > 0 || len(v.SuccessEvents) > 0 || len(v.ErrorEvents) > 0 {
			currentCooldowns[k] = v
		}
	}
	previousCooldowns := r.persistedCooldowns
	previousPriorities := r.persistedPriorities
	r.mu.RUnlock()

	r.tpsMu.Lock()
	currentPriorities := copyTPSMap(r.tps)
	r.tpsMu.Unlock()

	diff := cooldownDiff{
		upsertCooldowns:  make(map[string]CooldownEntry),
		upsertPriorities: make(map[string]float64),
	}
	for k, v := range currentCooldowns {
		if old, ok := previousCooldowns[k]; !ok || !cooldownEqual(old, v) {
			diff.upsertCooldowns[k] = v
		}
	}
	for k := range previousCooldowns {
		if _, ok := currentCooldowns[k]; !ok {
			diff.deleteCooldowns = append(diff.deleteCooldowns, k)
		}
	}
	for k, v := range currentPriorities {
		if old, ok := previousPriorities[k]; !ok || old != v {
			diff.upsertPriorities[k] = v
		}
	}
	for k := range previousPriorities {
		if _, ok := currentPriorities[k]; !ok {
			diff.deletePriorities = append(diff.deletePriorities, k)
		}
	}
	if diff.empty() {
		return
	}

	if err := r.store.apply(diff, now); err != nil {
		// Keep the old snapshot on failure: the next flush re-computes the
		// same diff and retries it. The in-memory state is still authoritative.
		log.Printf("[warn] failed to persist cooldown state to SQLite: %v", err)
		return
	}

	r.mu.Lock()
	// These snapshots are what we actually wrote. A change that landed while
	// the transaction was in flight leaves the live map different from the
	// snapshot, so the next save picks it up instead of being lost.
	r.persistedCooldowns = currentCooldowns
	r.persistedPriorities = currentPriorities
	r.mu.Unlock()
}

// savePriorities is kept as a name for callers that want an immediate flush of
// the whole state. With SQLite the priority rows are part of the same diffed
// save, so there is nothing separate to write.
func (r *Router) savePriorities() {
	r.saveCooldowns()
}

func (r *Router) RecordTPS(ep ModelEndpoint, tps float64) {
	// tpsMu, not the router lock: RecordTPS runs on every answered request
	// and must not serialise the walk's selections (same treatment as
	// RecordLatency; lock order is mu -> tpsMu, never the reverse).
	r.tpsMu.Lock()
	key := ep.Key()
	now := time.Now()
	samples := append(r.tpsSamples[key], tpsSample{Timestamp: now, Value: tps})
	sum := r.tpsSum[key] + tps
	// Prune samples outside the 24h window and compute the rolling average.
	// Samples are appended in time order, so the expired ones are a prefix:
	// they are dropped in place. The list used to be rebuilt on every call,
	// which allocated a fresh slice per answered request and copied every
	// sample the endpoint had ever recorded.
	cutoff := now.Add(-errorDecayWindow)
	drop := 0
	for drop < len(samples) && samples[drop].Timestamp.Before(cutoff) {
		drop++
	}
	if drop > 0 {
		for _, s := range samples[:drop] {
			sum -= s.Value
		}
		samples = samples[:copy(samples, samples[drop:])]
	}
	// Keep the most recent measurements only. The average is a rolling
	// estimate of the endpoint's current throughput, not a lifetime
	// statistic, and the list is re-scanned on every ranking.
	if len(samples) > maxTPSamples {
		for _, s := range samples[:len(samples)-maxTPSamples] {
			sum -= s.Value
		}
		samples = samples[:copy(samples, samples[len(samples)-maxTPSamples:])]
	}
	r.tpsSamples[key] = samples
	r.tpsSum[key] = sum
	if len(samples) > 0 {
		r.tps[key] = sum / float64(len(samples))
	}
	r.tpsMu.Unlock()
}

// RecordLatency records a recent round-trip latency for an endpoint. It keeps
// a rolling window of the last 10 samples so operators and adaptive timeout
// logic can reason about the endpoint's current health without being skewed by
// historical outliers.
func (r *Router) RecordLatency(ep ModelEndpoint, d time.Duration) {
	// No defer: this runs on every attempt of every request, and the deferred
	// closure is itself a heap object the collector has to scan.
	r.latencyMu.Lock()
	key := ep.Key()
	samples := r.latencies[key]
	samples = append(samples, d)
	if len(samples) > 10 {
		samples = samples[len(samples)-10:]
	}
	r.latencies[key] = samples
	r.latencyMu.Unlock()
}

// AvgLatency returns the average of the recent latency samples for an endpoint.
// Returns 0 if no samples have been recorded.
func (r *Router) AvgLatency(ep ModelEndpoint) time.Duration {
	// Read the window under its own lock and copy nothing: the slice is
	// never handed out, and the caller only averages it.
	r.latencyMu.Lock()
	samples := r.latencies[ep.Key()]
	r.latencyMu.Unlock()
	if len(samples) == 0 {
		return 0
	}
	var total time.Duration
	for _, s := range samples {
		total += s
	}
	return total / time.Duration(len(samples))
}

// MaxLatency returns the maximum of the recent latency samples for an endpoint.
func (r *Router) MaxLatency(ep ModelEndpoint) time.Duration {
	r.latencyMu.Lock()
	samples := r.latencies[ep.Key()]
	r.latencyMu.Unlock()
	if len(samples) == 0 {
		return 0
	}
	var max time.Duration
	for _, s := range samples {
		if s > max {
			max = s
		}
	}
	return max
}

// DNSHealthy performs a DNS resolution check for the endpoint's provider URL
// hostname. It returns true if the hostname resolves successfully within a
// short timeout, false otherwise. This allows proactive detection of DNS
// failures before attempting a full request.
func (r *Router) DNSHealthy(ep ModelEndpoint) bool {
	cfg := r.Config()
	if cfg == nil {
		return true
	}
	pc, ok := cfg.Providers[ep.Provider]
	if !ok {
		return true
	}
	u, err := url.Parse(pc.URL)
	if err != nil {
		return true
	}
	host := u.Hostname()
	if host == "" {
		return true
	}
	// DNS lookup with the gateway-wide minimum timeout: a resolver that is
	// slower than that must not turn into a "context deadline exceeded" on a
	// request the client never got answered.
	ctx, cancel := context.WithTimeout(context.Background(), minContextTimeout)
	defer cancel()
	ips, err := net.DefaultResolver.LookupHost(ctx, host)
	if err != nil {
		return false
	}
	return len(ips) > 0
}

// IsAvailable reports whether ep is currently eligible for non-sticky traffic.
// With priority-scored routing nothing is ever hard-blocked, so this is always
// true; the selector ranks by score instead of gating on availability.
func (r *Router) IsAvailable(ep *ModelEndpoint) bool {
	return true
}

// HealthScore returns the endpoint's live routing score: intelligence and
// measured throughput raise it, consecutive failures divide it down. It is the
// same value selectInitialEndpoint and the fallback walk rank by.
func (r *Router) HealthScore(ep *ModelEndpoint) float64 {
	return r.PriorityScore(ep)
}

// hostPenaltyLocked returns a penalty multiplier (0..1) based on the error
// count recorded against an endpoint's upstream host. Must be called with r.mu
// held.
func (r *Router) hostPenaltyLocked(hk string) float64 {
	hc, ok := r.hostCooldowns[hk]
	if !ok || hc.ErrorCount == 0 {
		return 1.0
	}
	// Each error reduces by ~10%, floor at 0.1
	return 1.0 / (1.0 + 0.1*float64(hc.ErrorCount))
}

// SessionRetryBudget is gone: a per-session retry counter degraded every
// request the session made after it was spent -- including ones where every
// endpoint was healthy -- and a degraded 200 is exactly what makes a client
// retry the same body forever. A request now keeps cycling its requested
// profile's chain until an endpoint answers or the client disconnects.

// Why this exists separately from IsAvailable: the dashboard's chain-status
// card calls into the router on every 30s refresh, so it must be a read-only
// question. Priority routing already has no gate to flip, so this reports
// eligibility plus the last recorded error and nothing else.
//
// The second return (a cooling-down flag) and the fourth (an expiry) stay for
// signature compatibility with the dashboard shape; both are always the zero
// value because no endpoint is ever parked in time.
func (r *Router) ProbeAvailability(ep *ModelEndpoint) (bool, bool, string, time.Time) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.probeAvailabilityLocked(ep)
}

func minDuration(a, b time.Duration) time.Duration {
	if a < b {
		return a
	}
	return b
}

func (r *Router) probeAvailabilityLocked(ep *ModelEndpoint) (bool, bool, string, time.Time) {
	// Priority routing has no availability state to probe: an endpoint is
	// always selectable, at a rank set by its live error count. The second
	// return stays for signature compatibility with the dashboard shape.
	if cd, ok := r.cooldowns[ep.Key()]; ok && cd.ErrorCount > 0 {
		return true, false, cd.LastError, time.Time{}
	}
	return true, false, "", time.Time{}
}

// SelectEndpoint selects the next endpoint for a logical model, considering the
// session's sticky routing, the live priority ranking, vision eligibility, and
// the set of endpoints already tried in the current fallback sequence (tried).
//
// The tried set is per-request (local to each handleStream/handleCompletion
// fallback loop), NOT stored in the shared session. This prevents concurrent
// requests with the same session ID from interfering with each other's
// endpoint selection — one request's failures do not cause the other to skip
// an endpoint it has not independently tried.
//
// The selection only ever consults the chain the client asked for. When that
// chain has nothing left to offer the selection returns nil, and the caller's
// walk cycles the same chain again.
func (r *Router) SelectEndpoint(logicalModel, sessionID string, requireVision bool, tried map[string]bool) (*ModelEndpoint, time.Duration) {
	return r.SelectEndpointForTokens(logicalModel, sessionID, requireVision, tried, 0)
}

// contextFits reports whether ep's advertised context window can hold a prompt
// of promptTokens tokens.
//
// An endpoint whose window is unknown (zero) stays eligible. Excluding it would
// silently remove every model the fetcher has no metadata for -- which is how a
// working model disappears from a chain without anyone editing the config -- so
// "unknown" is treated as "cannot be proven too small", the same way a nil
// Vision flag is treated as "vision supported".
//
// A non-positive promptTokens means the request's size is unknown, which fits
// everywhere. That keeps every caller that does not know the size on the exact
// pre-existing behaviour.
func contextFits(ep *ModelEndpoint, promptTokens int) bool {
	if promptTokens <= 0 {
		return true
	}
	window := ep.ContextWindow()
	return window <= 0 || window >= promptTokens
}

// SelectEndpointForTokens is SelectEndpoint with the request's estimated prompt
// size, so endpoints whose context window cannot hold it are skipped.
//
// Without this, a prompt larger than a chain head's window is sent anyway: the
// upstream accepts the connection and then produces nothing until our attempt
// timeout fires. Measured 2026-10-28 on `work` (head window 131072) with a
// ~340k-token conversation: 1-2 attempts consumed the whole 30s interruption
// budget and the client got an SSE error, while the same chain held nine
// endpoints whose windows fit the request untouched.
//
// When no endpoint anywhere can hold the prompt, the caller should reject the
// request up front with a context_length_exceeded error rather than walk a
// chain that cannot succeed; see ContextCapacity.
// expandChainWithAPIKeys expands a chain by creating virtual endpoints for each
// API key index of providers that have multiple keys. Returns a slice of
// ModelEndpoint where each entry has APIKeyIndex set appropriately.
func (r *Router) expandChainWithAPIKeys(cfg *Config, chain []ModelEndpoint) []ModelEndpoint {
	return appendExpandedChain(nil, cfg, chain)
}

// expandedChainLocked returns the key expansion of the named chain, memoized
// per config generation. The cached slice is pristine and is never returned:
// callers sort and truncate in place, so each caller gets a fresh copy in
// its own scratch buffer. The memo exists because expansion re-walks the
// config and re-allocates the key entries on every attempt of every request,
// and the config only changes on hot reload.
func (r *Router) expandedChainLocked(cfg *Config, name string, chain []ModelEndpoint, scratch []ModelEndpoint) []ModelEndpoint {
	if r.expandCacheCfg != cfg {
		r.expandCache = make(map[string][]ModelEndpoint)
		r.expandCacheCfg = cfg
	}
	cached, ok := r.expandCache[name]
	if !ok {
		cached = appendExpandedChain(nil, cfg, chain)
		r.expandCache[name] = cached
	}
	return append(scratch[:0], cached...)
}

// appendExpandedChain writes the API-key expansion of chain into dst and
// returns it. Passing a reusable buffer keeps the selection off the
// allocator: the expansion is rebuilt on every attempt of every request.
func appendExpandedChain(dst []ModelEndpoint, cfg *Config, chain []ModelEndpoint) []ModelEndpoint {
	expanded := dst[:0]
	for _, ep := range chain {
		providerCfg, ok := cfg.Providers[ep.Provider]
		if !ok {
			// Provider not found, keep as-is with index 0
			expanded = append(expanded, ep)
			continue
		}
		numKeys := providerCfg.NumAPIKeys()
		if numKeys <= 1 {
			// Single key (or none), keep as-is with index 0
			e := ep
			e.setKeyIndex(0)
			expanded = append(expanded, e)
		} else {
			// Multiple keys: create one entry per key index
			for idx := 0; idx < numKeys; idx++ {
				e := ep
				e.setKeyIndex(idx)
				expanded = append(expanded, e)
			}
		}
	}
	return expanded
}

func (r *Router) SelectEndpointForTokens(logicalModel, sessionID string, requireVision bool, tried map[string]bool, promptTokens int) (*ModelEndpoint, time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()

	cfg := r.config.Load()
	model, ok := cfg.Models[logicalModel]
	if !ok || len(model.Chain) == 0 {
		return nil, 0
	}

	se, known := r.sessions[sessionID]
	if known {
		// A session entry persisted before the chain column existed (or
		// restored by a hot reload) carries neither a chain nor a model.
		// Such a session is bound to the chain the client is asking for
		// right now: sticky within the requested chain, re-pinned when its
		// endpoint stops working.
		if se.chain == "" {
			se.chain = logicalModel
			se.model = logicalModel
		}
		// Refresh lastUsed so an active session is not evicted by the
		// background sweeper while it is still in use.
		se.lastUsed = time.Now()
		// The conversation's prompt floor grows with the conversation: the
		// peak size this session has presented. It is raised here, before
		// the walk, so every attempt of this request is sized against it.
		if promptTokens > se.maxPromptTokens {
			se.maxPromptTokens = promptTokens
			r.persistSessionLocked(sessionID, se)
		}
		r.sessions[sessionID] = se
	}

	// The size the walk has to accommodate: this request's prompt, or the
	// session's peak floor when that is larger. The floor is what stops a
	// grown conversation from oscillating back to a smaller window.
	//
	// The floor is bounded by the largest window the chain advertises, so a
	// stale peak can narrow the walk but never empty it. The CURRENT request
	// is never clamped: an impossible request must still find nothing on
	// offer rather than being made to fit by the floor.
	floor := promptTokens
	if known && se.maxPromptTokens > floor {
		if clamped := r.clampPromptFloorLocked(cfg, logicalModel, se.maxPromptTokens); clamped > floor {
			floor = clamped
		}
	}

	// The chain this selection may consult: the one the client asked for. A
	// request is never served from another profile's chain.
	chains := r.chainOrderLocked(cfg, logicalModel, r.chainOrderBuf)
	r.chainOrderBuf = chains

	for _, chainName := range chains {
		nextChain, hasChain := cfg.Models[chainName]
		if !hasChain || len(nextChain.Chain) == 0 {
			continue
		}

		// The sticky endpoint: only valid while it is still a member of THIS
		// chain. A hot-reload (the nightly model sync rewrites the chains and
		// the file watcher reloads config.yaml in place) can remove it;
		// nothing in the router knows about chain membership, and the session
		// sweeper even deletes error entries for endpoints no longer in the
		// config, so a removed endpoint would otherwise look
		// permanently available and keep receiving this session's traffic
		// until the session TTL expires. Falling through re-pins the session
		// to a current endpoint below.
		//
		// The membership test runs against the RAW chain rather than the
		// expanded one, and before the expansion and ranking below: a sticky
		// hit serves the pinned endpoint without rebuilding a 40-130 entry
		// expansion or re-sorting the chain under the global lock, which was
		// the dominant selection cost on the steady-state path. Raw-chain
		// membership (provider + model) still implies expanded membership,
		// and the capability check below re-checks the pinned endpoint
		// itself, so behavior is unchanged.
		capabilityFallback := false
		if known && chainName == se.chain {
			ep := se.ep
			available := r.endpointInRawChainLocked(nextChain.Chain, ep)
			if available && r.visionEligible(&ep, requireVision) && contextFits(&ep, floor) && !tried[ep.Key()] {
				// The client may have asked for a different logical model
				// than the one this session was pinned to. Record the model
				// it asks for now, so the dashboard reports the profile the
				// client is actually talking to.
				if se.model != logicalModel {
					se.model = logicalModel
					r.sessions[sessionID] = se
					r.persistSessionLocked(sessionID, se)
				}
				return &ep, 0
			}
			// The sticky model is out: demoted, marked no-vision, or already
			// tried and failed in this request's fallback sequence.
			capabilityFallback = available && (!r.visionEligible(&ep, requireVision) || !contextFits(&ep, floor))
		}

		// A brand new session's FIRST pick is spread across the top-K of the
		// ranked chain (see selectInitialEndpoint): a hash of the session id
		// decides which member of the elite tier is taken, so fresh traffic
		// spreads over the top of the chain instead of piling onto depth 0.
		// Applies only to a brand-new session's first pick on the requested
		// chain; retries walk the ranked chain in order.
		if !known && chainName == logicalModel {
			if ep := r.selectInitialEndpoint(logicalModel, sessionID, &nextChain, requireVision, floor); ep != nil && !tried[ep.Key()] {
				log.Printf("[debug] session=%s model=%s -> new session -> %s/%s", sessionID, logicalModel, ep.Provider, ep.Model)
				r.bindSessionLocked(sessionID, *ep, logicalModel, chainName, floor)
				return ep, 0
			}
		}

		// Expand the chain to include all API key indices for multi-key providers.
		// The expansion is memoized per config generation and copied into the
		// reused scratch buffer: the caller sorts it in place, so the cached
		// slice is never handed out.
		r.expandBuf = r.expandedChainLocked(cfg, chainName, nextChain.Chain, r.expandBuf)
		endpoints := r.expandBuf

		// Rank endpoints by live priority score (intelligence * tps * success
		// ratio, host-penalized) so the fallback walk always reaches
		// for the best currently-scoring model. The sort is stable, so equal
		// scores keep configured order and multi-key providers keep their
		// key-index grouping. The ranked list comes back in its own buffer;
		// the expansion is left in place for the next chain.
		ranked := r.rankEndpointsLocked(endpoints)

		// Walk this chain in ranked order, skipping everything the config, the
		// live error counts, or this request's own walk has ruled out.
		for i := range ranked {
			next := ranked[i]
			if r.isEligibleLocked(&next, requireVision) && contextFits(&next, floor) && !tried[next.Key()] {
				if capabilityFallback {
					log.Printf("[debug] session=%s model=%s -> fallback (no vision) %s/%s -> %s/%s", sessionID, logicalModel, se.ep.Provider, se.ep.Model, next.Provider, next.Model)
				}
				// Rebind the session when this pick changes where the
				// session lives:
				//   - a brand-new session always binds its first pick;
				//   - a pick binds only when nothing has been tried yet.
				//     That is the pre-existing rule: the sticky endpoint
				//     was unavailable, so the session moves down to the
				//     next model in its own chain. A mid-chain fallback is
				//     a per-request step, not a re-pin, and re-pinning on
				//     every one of them would thrash the session between
				//     depths.
				if !known || len(tried) == 0 {
					r.bindSessionLocked(sessionID, next, logicalModel, chainName, floor)
				}
				return &next, 0
			}
		}

		// Every endpoint in this chain has been tried in this request's
		// fallback sequence (or is ineligible). The walk reports nothing
		// selectable; the caller cycles the same chain again.
	}

	// Nothing selectable right now. There is no backoff window to wait out:
	// every endpoint stays ranked and selectable, so the caller's retry loop
	// (bounded by maxAttempts and the shared wall-clock budget) is the only
	// thing left, and the second return stays zero.
	return nil, 0
}

// SkipSameHost marks, in the caller's per-request tried set, every endpoint on
// every chain whose provider points at the same upstream as ep.
//
// The unit of a host-level failure is the upstream URL, not the provider name:
// nvidia/nvidia2/nvidia3 are three keys to one host, and a single provider can
// carry several models. Marking only the provider (and not its other models) is
// how the first version of this let a dead nvidia2 send a request straight from
// nvidia2/minimax to nvidia2/glm and burn the rest of the budget on the same
// silence.
func (r *Router) SkipSameHost(ep ModelEndpoint, tried map[string]bool) {
	cfg := r.config.Load()
	if cfg == nil {
		return
	}
	pc, ok := cfg.Providers[ep.Provider]
	if !ok {
		return
	}
	url := normalizeUpstreamURL(pc.URL)
	if url == "" {
		return
	}
	// Mark all API key indices for the failing endpoint's provider+model.
	numKeys := pc.NumAPIKeys()
	if numKeys <= 1 {
		tried[ep.Key()] = true
	} else {
		for idx := 0; idx < numKeys; idx++ {
			k := ep.ModelKey()
			if idx > 0 {
				k = fmt.Sprintf("%s:%d", k, idx)
			}
			tried[k] = true
		}
	}
	for _, mc := range cfg.Models {
		for i := range mc.Chain {
			cand := mc.Chain[i]
			other, ok := cfg.Providers[cand.Provider]
			if !ok {
				continue
			}
			if normalizeUpstreamURL(other.URL) == url {
				// Mark all API key indices for this provider+model on the same host.
				numKeys := other.NumAPIKeys()
				if numKeys <= 1 {
					tried[cand.Key()] = true
				} else {
					for idx := 0; idx < numKeys; idx++ {
						k := cand.ModelKey()
						if idx > 0 {
							k = fmt.Sprintf("%s:%d", k, idx)
						}
						tried[k] = true
					}
				}
			}
		}
	}
}

// hostKeyForEndpointKeyLocked is hostKeyForProviderLocked for a stored endpoint
// key ("provider:model"): it finds the chain entry behind the key and returns
// the penalty key of its upstream, or "" when the key is not in the current
// config or its provider has no URL. Callers hold r.mu.
func (r *Router) hostKeyForEndpointKeyLocked(modelKey string) string {
	cfg := r.config.Load()
	if cfg == nil {
		return ""
	}
	for _, mc := range cfg.Models {
		for _, ep := range mc.Chain {
			if ep.Key() == modelKey {
				return r.hostKeyForProviderLocked(ep.Provider)
			}
		}
	}
	return ""
}

// hostKeyForProviderLocked is the penalty key for the upstream behind a
// provider, or "" when the provider has no URL (a built-in that is not
// configured). Callers hold r.mu (or accept the atomic config read).
func (r *Router) hostKeyForProviderLocked(provider string) string {
	cfg := r.config.Load()
	if cfg == nil {
		return ""
	}
	return r.hostKeyLocked(cfg, provider)
}

// hostKeyLocked is hostKeyForProviderLocked with the config already in hand,
// so a ranking pass loads the atomic config pointer once instead of once per
// endpoint.
func (r *Router) hostKeyLocked(cfg *Config, provider string) string {
	hk, _ := r.providerStaticLocked(cfg, provider)
	return hk
}

// providerStaticLocked resolves a provider's two config-generation-static
// values — its upstream host key and its priority modifier — in ONE map
// lookup. Both are pure functions of the loaded config, so they are resolved
// once per generation into an immutable cache published atomically; they ride
// in a single map[string]providerStatics, so a lookup pays one string hash and
// one map probe instead of the two this used to cost (a modifiers map plus a
// byProvider map). A provider absent from the config (or a nil config) reads
// as ("", 1.0), matching ProviderPriorityModifier's neutral resolution.
func (r *Router) providerStaticLocked(cfg *Config, provider string) (string, float64) {
	if cfg == nil {
		return "", 1.0
	}
	st, ok := r.providerCache(cfg).statics[provider]
	if !ok {
		return "", 1.0
	}
	return st.hostKey, st.modifier
}

// providerCache returns the statics cache for cfg, building and publishing
// it on first use after a reload.
func (r *Router) providerCache(cfg *Config) *hostKeyCache {
	c := r.hostKeys.Load()
	if c != nil && c.cfg == cfg {
		return c
	}
	// The cache belongs to the config that was loaded when it was built.
	// A reload swaps the config pointer, so the mapping is rebuilt and
	// published atomically: the map is immutable once stored, so readers
	// under the read lock never see a half-built one. The modifier is set for
	// every provider; the host key only for one with a resolvable URL, so an
	// empty-URL provider keeps a neutral host key and its configured modifier.
	statics := make(map[string]providerStatics, len(cfg.Providers))
	neutral := true
	for name, pc := range cfg.Providers {
		st := providerStatics{modifier: ProviderPriorityModifier(cfg, name)}
		if st.modifier != 1.0 {
			neutral = false
		}
		if url := normalizeUpstreamURL(pc.URL); url != "" {
			st.hostKey = "host:" + url
		}
		statics[name] = st
	}
	c = &hostKeyCache{cfg: cfg, statics: statics, allModifiersNeutral: neutral}
	r.hostKeys.Store(c)
	return c
}

// hostKeyCache is the provider -> (upstream host key, priority modifier)
// mapping of one config version. The map is immutable once published.
type hostKeyCache struct {
	cfg     *Config
	statics map[string]providerStatics
	// allModifiersNeutral is true when EVERY configured provider resolves to
	// the neutral modifier 1.0 (unset, zero, negative and non-finite values
	// all resolve to 1.0). A provider absent from the config resolves
	// neutrally as well, so the bit speaks for the whole chain: the ranking's
	// steady state needs no per-provider modifier lookup at all.
	allModifiersNeutral bool
}

// providerStatics bundles the two config-generation-static per-provider values
// the ranking needs: the upstream host key (the host-penalty unit) and the
// static priority modifier. They always resolve together, so they live in one
// map entry and cost one lookup.
type providerStatics struct {
	hostKey  string
	modifier float64
}

// normalizeUpstreamURL reduces a provider URL to the thing two providers share
// when they are the same upstream: scheme, host and path, with a trailing
// slash and surrounding whitespace removed. A query or fragment is not part of
// provider URLs here.
func normalizeUpstreamURL(raw string) string {
	u := strings.TrimSpace(raw)
	if u == "" {
		return ""
	}
	u = strings.TrimRight(u, "/")
	return strings.ToLower(u)
}

// ContextCapacity reports whether any endpoint in the requested chain can hold
// promptTokens tokens, and the largest context window among them (0 when
// nothing advertises one). The client request is never switched to a different
// profile, so only the requested chain is consulted: if no endpoint in it can
// hold the prompt, the request is rejected up front rather than served by a
// chain with a larger window.
//
// Health is deliberately NOT part of the answer. This asks whether the request
// is possible on the requested chain at all; a low-ranked endpoint is not a
// reason to answer 400, because the walk still reaches it.
func (r *Router) ContextCapacity(logicalModel string, promptTokens int) (fits bool, largest int) {
	// Config is swapped atomically and chains are immutable after load, so a
	// read lock suffices; the writer lock serialised every request against
	// every concurrent selection on the router's global mutex.
	r.mu.RLock()
	defer r.mu.RUnlock()
	cfg := r.config.Load()
	var order [1]string
	for _, name := range r.chainOrderLocked(cfg, logicalModel, order[:0]) {
		chain, ok := cfg.Models[name]
		if !ok {
			continue
		}
		for i := range chain.Chain {
			ep := &chain.Chain[i]
			if w := ep.ContextWindow(); w > largest {
				largest = w
			}
			if contextFits(ep, promptTokens) {
				fits = true
			}
		}
	}
	return fits, largest
}

// chainOrderLocked returns the chains a selection may consult: the requested
// profile alone. A request is never switched to another profile — a smart
// session keeps walking the smart chain, cycling it when a pass runs dry,
// until one of its models answers.
//
// dst is a caller-owned buffer of at least one element (the write-lock
// callers share r.chainOrderBuf; read-lock callers pass a stack array, since
// concurrent readers must not share one buffer); the answer is written into
// it so the path allocates nothing once warm.
//
// The caller must hold r.mu.
func (r *Router) chainOrderLocked(cfg *Config, logicalModel string, dst []string) []string {
	if _, ok := cfg.Models[logicalModel]; !ok {
		return nil
	}
	if cap(dst) < 1 {
		dst = make([]string, 1)
	}
	dst = dst[:1]
	dst[0] = logicalModel
	return dst
}

// ContextEligible reports how many chain members can carry a request of the
// given size, and which ones they are.
//
// It answers "which models could serve this request at all?", which is what
// an operator needs when the walk keeps failing. A conversation that has
// outgrown the small windows is not a provider outage, and the two look
// identical in the fallback log: measured 2026-12-07, a 264,743-token
// request could only reach the four 1M-window members of `smart` -- Gemini
// (daily quota exhausted), OpenCode (free usage limit), KiloCode (401) and
// Command Code (no credits) -- while the eight NVIDIA members that were
// answering normally were all excluded by their 128k/256k windows. The
// result was 19 attempts per pass, pass after pass, with nothing in the log
// saying why the healthy models were never tried.
func (r *Router) ContextEligible(logicalModel string, promptTokens int) (eligible []string, total int) {
	// Read-only: it reports state, it never writes it. The shared lock would
	// serialise it against every concurrent selection on the same router,
	// and every chat/completions request calls this through logContextSubset.
	r.mu.RLock()
	defer r.mu.RUnlock()
	cfg := r.config.Load()
	var order [1]string
	for _, name := range r.chainOrderLocked(cfg, logicalModel, order[:0]) {
		chain, ok := cfg.Models[name]
		if !ok {
			continue
		}
		for i := range chain.Chain {
			ep := &chain.Chain[i]
			total++
			if contextFits(ep, promptTokens) {
				eligible = append(eligible, ep.Provider+"/"+ep.Model)
			}
		}
	}
	return eligible, total
}

// bindSessionLocked points the session at ep, which lives in chain, keeping
// `model` as the logical model the client asked for so the dashboard reports
// the profile the client is talking to.
//
// The session's prompt floor is carried over: it is a property of the
// conversation, not of the endpoint that happens to serve it, so a re-pin
// never lowers it.
//
// The caller must hold r.mu.
func (r *Router) bindSessionLocked(sessionID string, ep ModelEndpoint, model, chain string, promptTokens int) {
	peak := promptTokens
	if prev, ok := r.sessions[sessionID]; ok && prev.maxPromptTokens > peak {
		peak = prev.maxPromptTokens
	}
	se := sessionEntry{
		ep:              ep,
		lastUsed:        time.Now(),
		model:           model,
		chain:           chain,
		maxPromptTokens: peak,
	}
	r.sessions[sessionID] = se
	r.persistSessionLocked(sessionID, se)
	r.evictOverCapLocked()
}

// clampPromptFloorLocked bounds a session's prompt floor by the largest
// context window the requested chain advertises.
//
// The floor exists so a grown conversation keeps a model whose window can
// hold it (see SelectEndpointForTokens). It must never make the chain
// unservable, so a stale or oversized peak is capped at the largest window
// on offer: the floor can then only narrow the walk to the models that could
// still hold the conversation, never empty it.
//
// The caller must hold r.mu.
func (r *Router) clampPromptFloorLocked(cfg *Config, logicalModel string, floor int) int {
	if floor <= 0 {
		return 0
	}
	largest := 0
	for _, name := range r.chainOrderLocked(cfg, logicalModel, r.chainOrderBuf) {
		chain, ok := cfg.Models[name]
		if !ok {
			continue
		}
		for i := range chain.Chain {
			if w := chain.Chain[i].ContextWindow(); w > largest {
				largest = w
			}
		}
	}
	if largest > 0 && floor > largest {
		return largest
	}
	return floor
}

// evictOverCapLocked trims the sessions map to maxSessionEntries by evicting the
// least-recently-used entries. Caller must hold r.mu (write).
//
// The trim runs in batches: the LRU order is found with an O(n) average
// quickselect rather than a full sort, and the trim drops the map to a lower
// watermark so the cost is amortised over the sessions that filled the batch.
func (r *Router) evictOverCapLocked() {
	if len(r.sessions) <= maxSessionEntries {
		return
	}
	target := maxSessionEntries * 9 / 10
	items := r.evictionItems[:0]
	for sid, se := range r.sessions {
		items = append(items, sessionEvictItem{id: sid, lastUsed: se.lastUsed})
	}
	excess := len(r.sessions) - target
	selectOldestSessions(items, excess)
	for i := 0; i < excess; i++ {
		delete(r.sessions, items[i].id)
	}
	r.evictionItems = items[:0]
}

type sessionEvictItem struct {
	id       string
	lastUsed time.Time
}

// selectOldestSessions rearranges items so that the k entries with the oldest
// lastUsed occupy items[:k], in any order. Average O(n) via quickselect.
func selectOldestSessions(items []sessionEvictItem, k int) {
	if k <= 0 {
		return
	}
	lo, hi := 0, len(items)-1
	for lo < hi {
		mid := int(uint(lo+hi) >> 1)
		pivot := items[mid].lastUsed
		items[mid], items[hi] = items[hi], items[mid]
		i := lo
		for j := lo; j < hi; j++ {
			if items[j].lastUsed.Before(pivot) {
				items[i], items[j] = items[j], items[i]
				i++
			}
		}
		items[i], items[hi] = items[hi], items[i]
		switch {
		case i == k:
			return
		case i < k:
			lo = i + 1
		default:
			hi = i - 1
		}
	}
}

// endpointInChain reports whether ep is a member of chain, by key.
//
// The caller must hold r.mu only for consistency with the other chain walkers;
// this function itself only reads its argument.
// endpointInRawChainLocked reports whether ep's provider+model pair appears
// in the unexpanded chain. The pinned endpoint's key index is irrelevant to
// membership: expansion only adds key-index copies of a member. Caller holds
// r.mu.
func (r *Router) endpointInRawChainLocked(chain []ModelEndpoint, ep ModelEndpoint) bool {
	for i := range chain {
		if chain[i].Provider == ep.Provider && chain[i].Model == ep.Model {
			return true
		}
	}
	return false
}

// selectInitialEndpoint picks the first endpoint for a brand new session.
//
// The chain is ranked by live priority score (intelligence * tps * the 24h
// success ratio, host-penalized) and the pick is spread across the top K of
// that ranking. Ranking means the best currently-scoring models are the ones
// new traffic lands on, and errors demote a model out of the elite tier
// automatically; the K-wide jitter means not every client stampedes the single
// best model at once.
//
// The jitter is deliberately narrow:
//
//   - It applies ONLY to the first endpoint of a brand new session. Once a
//     session is pinned, every later request in it is sticky; and once a
//     request is retrying, the chain is walked strictly in ranked order. So
//     jitter can never delay escalation to a better model.
//   - The tier is bounded (preferences.top_k_jitter, default 3), so a session
//     is never started on a model far down the ranking. Only the top of the
//     chain is load-bearing; the tail remains reactive fallback.
//   - Only endpoints that are currently eligible participate: one lacking a
//     required capability or too small for the prompt is dropped from the
//     tier rather than handed to a new session.
//
// The pick is a pure function of the session identity and the candidate keys,
// so concurrent requests sharing a session agree on one endpoint while
// distinct sessions spread across the tier.
// dedupeByModelLocked keeps the first (key index 0) entry of each model in an
// already-ranked list, preserving rank order.
//
// The set is keyed by the provider and model as a struct, so no key string is
// built per endpoint: this runs on the first pick of every new session, and
// the string form was the largest allocation source on that path.
func (r *Router) dedupeByModelLocked(endpoints []ModelEndpoint) []ModelEndpoint {
	seen := r.dedupeSeen
	if seen == nil {
		seen = make(map[modelPair]bool, len(endpoints))
		r.dedupeSeen = seen
	}
	clear(seen)
	out := endpoints[:0]
	for _, ep := range endpoints {
		p := modelPair{provider: ep.Provider, model: ep.Model}
		if seen[p] {
			continue
		}
		seen[p] = true
		out = append(out, ep)
	}
	return out
}

// chainUniqueLocked reports whether the named logical model's raw chain is free
// of repeated (provider, model) pairs, memoized per config generation. The
// initial pick only needs dedupeByModelLocked as a safety net for a hand-edited
// chain that repeats a model; a chain with no repeats needs none, and a filtered
// subset of a repeat-free chain is still repeat-free. Walking the chain once per
// generation turns that question into a cached bit instead of a map pass on
// every selection. The check reuses the dedupe's seen buffer: the two never run
// at the same instant (this decides WHETHER dedupe runs) and both are under the
// router's write lock. Caller holds r.mu.
func (r *Router) chainUniqueLocked(cfg *Config, name string, chain []ModelEndpoint) bool {
	if r.chainUniqueCfg != cfg {
		r.chainUnique = make(map[string]bool)
		r.chainUniqueCfg = cfg
	}
	if u, ok := r.chainUnique[name]; ok {
		return u
	}
	seen := r.dedupeSeen
	if seen == nil {
		seen = make(map[modelPair]bool, len(chain))
		r.dedupeSeen = seen
	}
	clear(seen)
	u := true
	for i := range chain {
		p := modelPair{provider: chain[i].Provider, model: chain[i].Model}
		if seen[p] {
			u = false
			break
		}
		seen[p] = true
	}
	r.chainUnique[name] = u
	return u
}

// modelPair identifies a model within a chain without building a key string.
type modelPair struct {
	provider string
	model    string
}

func (r *Router) selectInitialEndpoint(logicalModel, sessionID string, chain *ModelConfig, requireVision bool, promptTokens int) *ModelEndpoint {
	// The initial pick only ever starts a session on key index 0 (a
	// multi-key provider's remaining keys are reached by the fallback walk),
	// so rank the RAW chain — one entry per (provider, model) — instead of
	// expanding to every key and collapsing the identical key-0 copies back
	// in dedupe. The expansion produced N entries for M distinct models, every
	// key copy of a model scoring identically (the rank key is
	// provider:model at index 0) and then being deduped away. Same candidate
	// keys, same scores, same stable order — but the ranking and dedupe passes
	// now do M's worth of work instead of N's. The eligible buffer is owned by
	// this call; the caller's expanded chain must survive it.
	endpoints := chain.Chain

	// eligible is the tier's filter: usable right now, able to accept the
	// request's images, and able to hold its prompt.
	eligible := r.initialEligible[:0]
	for i := range endpoints {
		ep := &endpoints[i]
		if !r.visionEligible(ep, requireVision) || !contextFits(ep, promptTokens) {
			continue
		}
		// A multi-key provider always starts on its first key; the remaining
		// keys are reached by the fallback walk. The endpoint is copied into
		// the buffer first: the chain belongs to the config, and the key
		// retarget must not touch it.
		eligible = append(eligible, *ep)
		eligible[len(eligible)-1].setKeyIndex(0)
	}
	if len(eligible) == 0 {
		return nil
	}
	r.initialEligible = eligible

	// The ranking writes its result into its own buffer: the input is the
	// copy above, and the caller reads the ranked order from the result.
	ranked := r.rankEndpointsLocked(eligible)
	// One entry per MODEL, key index 0. The raw chain is already one entry per
	// (provider, model) for any config that went through prepareEndpoints, so
	// the dedupe is a no-op there; it is the safety net for a hand-edited chain
	// that repeats a model. The per-generation uniqueness flag lets a repeat-free
	// chain skip the map pass entirely -- a filtered subset of a repeat-free
	// chain is still repeat-free -- while a chain that DOES repeat a model keeps
	// the dedupe, so the elite tier can never be filled with duplicates of one
	// model hiding the spread.
	candidates := ranked
	if !r.chainUniqueLocked(r.config.Load(), logicalModel, chain.Chain) {
		candidates = r.dedupeByModelLocked(ranked)
	}
	k := r.config.Load().Preferences.TopKJitterValue()
	ep := pickTopKJitteredLocked(candidates, logicalModel, sessionID, k)
	if ep == nil {
		return nil
	}
	ep.setKeyIndex(0)
	return ep
}

// ChainLength returns the number of endpoints in a logical model's fallback
// chain (0 if the model is unknown). Used to bound retry loops.
func (r *Router) ChainLength(logicalModel string) int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	chain, ok := r.config.Load().Models[logicalModel]
	if !ok {
		return 0
	}
	cfg := r.config.Load()
	// Count the expansion without materializing it: one entry per chain
	// endpoint, expanded to one per API key when the provider has several
	// (mirrors appendExpandedChain).
	n := 0
	for i := range chain.Chain {
		ep := &chain.Chain[i]
		if pc, ok := cfg.Providers[ep.Provider]; ok {
			if nk := pc.NumAPIKeys(); nk > 1 {
				n += nk
				continue
			}
		}
		n++
	}
	return n
}

// RebindSessionOnSuccess moves a session that had to leave its pinned endpoint
// onto the endpoint that actually answered, so the next request from the same
// conversation starts on the model that just worked instead of re-tripping the
// one that failed.
//
// `tried` is the request's per-request tried set; a non-empty tried set is
// the proof that the walk left the pinned endpoint. The rebind happens only
// then, so a request that answers on its pinned model never fights a
// concurrent same-session request over the sticky entry.
func (r *Router) RebindSessionOnSuccess(sessionID string, ep ModelEndpoint, tried map[string]bool) {
	if sessionID == "" || ep.Key() == "" || len(tried) == 0 {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	se, ok := r.sessions[sessionID]
	if !ok || se.ep.Key() == ep.Key() {
		return
	}
	r.bindSessionLocked(sessionID, ep, se.model, se.chain, 0)
}

// Config returns the current configuration snapshot. It uses atomic.Load,
// so it satisfies TSan. Used by the dashboard to render chains.
func (r *Router) Config() *Config {
	return r.config.Load()
}

// truncateErr reduces an error message to at most maxLen runes, adding an
// ellipsis if it was cut. It rounds on runes (not bytes) so multi-byte UTF-8
// characters are never split.
func truncateErr(msg string, maxLen int) string {
	// Rune-boundary truncation without materializing []rune(msg): this is
	// called on the raw upstream body, which can be a megabyte, on every
	// failed attempt.
	runes := 0
	for i := range msg {
		if runes == maxLen {
			return msg[:i] + "..."
		}
		runes++
	}
	return msg
}

// truncateErrBytes is truncateErr for a raw error body: it truncates to at
// most maxLen runes without copying the (possibly megabyte) body into a
// string first.
func truncateErrBytes(body []byte, maxLen int) string {
	n := 0
	for i := 0; i < len(body); {
		if n == maxLen {
			return string(body[:i]) + "..."
		}
		_, size := utf8.DecodeRune(body[i:])
		i += size
		n++
	}
	return string(body)
}

// errString converts a fallback's error + body into a single string suitable
// for the [fallback] log line and for classification. Prefers the error's text
// (which carries the type of failure) and falls back to the body for the
// status-code path, which arrives with a nil error.
func errString(err error, body string) string {
	if err != nil {
		return err.Error()
	}
	return body
}

// summarizeError reduces a provider error body to a single short line for logs
// so we don't dump multi-kilobyte JSON (e.g. Gemini's full error payload) on
// every recorded failure.
func summarizeError(msg string) string {
	msg = strings.TrimSpace(msg)
	if i := strings.IndexByte(msg, '\n'); i >= 0 {
		msg = msg[:i]
	}
	const max = 120
	// Rune-boundary truncation without materializing []rune(msg): error bodies
	// can be a megabyte, and []rune copies the whole string to keep 120 runes.
	// Leading whitespace was already trimmed, so the first newline is not at
	// position 0.
	runes := 0
	for i := range msg {
		if runes == max {
			return msg[:i] + "..."
		}
		runes++
	}
	return msg
}

// ClearErrors drops recorded endpoint error counts so a demoted model returns
// to full rank immediately. When modelKey is empty every entry is cleared;
// otherwise only the named endpoint is reset. It returns the number of entries
// removed.
//
// This exists because the only other way to clear ranking state was to stop
// the daemon, hand-edit the state database, and start it again. That is a
// footgun: the router holds the authoritative copy in memory and rewrites the
// changed rows from it on the next failure, so an edit made while the daemon
// is running is silently reverted.
func (r *Router) ClearErrors(modelKey string) int {
	r.mu.Lock()
	removed := 0
	if modelKey == "" {
		removed = len(r.cooldowns)
		r.cooldowns = make(map[string]CooldownEntry)
		// Host penalties demote every sibling key sharing an upstream, so a
		// bulk clear must take them too: leaving them behind would keep half
		// of each key group demoted after the operator asked for a clean
		// slate, and no success on a single endpoint could reach them all.
		r.hostCooldowns = make(map[string]CooldownEntry)
	} else {
		if _, ok := r.cooldowns[modelKey]; ok {
			delete(r.cooldowns, modelKey)
			removed++
		}
		// The named endpoint's host penalty is just as much recorded state as
		// its own counter; drop it so this endpoint is fully restored, not
		// merely undistinguished from its penalized siblings.
		if hk := r.hostKeyForEndpointKeyLocked(modelKey); hk != "" {
			delete(r.hostCooldowns, hk)
		}
	}
	r.mu.Unlock()
	if removed > 0 {
		// Persist immediately rather than waiting for the debounced save timer:
		// an operator clearing state needs it durable now, and a pending
		// failure would otherwise re-arm the timer and rewrite the file.
		r.saveCooldowns()
	}
	return removed
}

// isProtocolUnsupported reports whether a provider body is the refusal
// "this model does not support this protocol" -- OpenCode's
// ModelProtocolUnsupported, measured live 2026-10-02.
//
// It needs its own predicate because it arrives as HTTP 400, and 400 is
// otherwise treated as a client request error, which is never the endpoint's
// fault. That is correct for a genuinely bad request, where a byte-identical
// retry is rejected identically and re-asking wastes a round trip. It is exactly
// wrong here, because this 400 is not about the request. It is the provider
// saying the MODEL cannot serve the protocol we are speaking -- a permanent
// property of the endpoint, identical in kind to a model that has been
// removed.
//
// The symptom this fixes, from the live daemon on 2026-10-02:
//
//	cooldown opencode/muse-spark-1.3-contributor-free status=400 errors=15 for 0s:
//	  {"type":"error","error":{"type":"ModelProtocolUnsupported",...}}
//
// The other protocol answers, so the refusal is a statement about the wire
// shape and the endpoint keeps serving the shape that works. Verified directly:
// that model answers 400 on /zen/v1/chat/completions, so the incompatibility
// is permanent.
func isProtocolUnsupported(statusCode int, body string) bool {
	if statusCode != 400 && statusCode != 404 && statusCode != 422 && statusCode != 501 {
		return false
	}
	lower := strings.ToLower(body)
	return strings.Contains(lower, "modelprotocolunsupported") ||
		strings.Contains(lower, "model does not support this protocol")
}

// quotaExhaustedPhrases are the words an upstream uses when the ACCOUNT is
// out of allowance rather than the request being wrong. They are deliberately
// narrow: a generic "limit" or "exceeded" would swallow plain rate limits
// and turn every momentary 429 into a quota finding.
var quotaExhaustedPhrases = []string{
	"exceeded your current quota",
	"quota exceeded",
	"quota_exceeded",
	"resource_exhausted",
	"per day limit exceeded",
	"daily limit",
	"free usage limit",
	"freeusagelimiterror",
	"insufficient credits",
	"out of credits",
	"not enough credits",
	"purchase more credits",
	"insufficient quota",
}

// isQuotaExhaustedRefusal reports whether a refusal is an exhausted ACCOUNT
// rather than a malformed request or a momentary rate limit.
//
// It is the failover-reason classifier's counterpart to isQuotaRefusal. That
// predicate answers for HTTP 400 only, because it decides whether a 400 is
// the endpoint's fault (demote) or the client's (do not). The failover reason
// needs a wider question: "is this a durable account state or a transient
// limit?", and the providers answer that in two shapes:
//
//   - a 400 credit refusal ("insufficient credits", "purchase more credits"),
//     the Command Code shape, and
//   - a 429 quota refusal ("Quota exceeded for metric ...", "per day limit
//     exceeded on Free Tier", OpenCode's FreeUsageLimitError), the Google and
//     OpenCode shape.
//
// The distinction is the one an operator acts on: a rate limit clears in
// seconds, an exhausted balance or a daily free-tier cap does not, and the
// two were filed under the same "http_429" label.
//
// A plain rate limit ("rate limited", "too many requests") carries none of
// these words and stays a rate limit.
func isQuotaExhaustedRefusal(statusCode int, msg string) bool {
	switch statusCode {
	case 400, 402, 422, 429:
	default:
		return false
	}
	lower := strings.ToLower(msg)
	for _, phrase := range quotaExhaustedPhrases {
		if strings.Contains(lower, phrase) {
			return true
		}
	}
	return false
}

// isQuotaRefusal reports whether a 400 body is a quota or credit
// exhaustion refusal -- "insufficient credits", "purchase more
// credits", "quota exceeded" -- rather than a malformed request.
//
// It needs its own predicate because it arrives as HTTP 400, and 400
// is otherwise treated as a client request error, which is never the
// endpoint's fault. That is correct for a genuinely bad request, where a
// byte-identical retry is rejected identically. It is exactly wrong
// here, because this 400 is not about the request. It is the provider
// saying the ENDPOINT's balance is exhausted -- a property of the
// account, identical in kind to a 402 payment-required, which the
// ranking counts as a rate limit.
//
// The live symptom this fixes, from the daemon on 2026-10-12:
//
//	cooldown commandcode/stealth/glyph-cluster:free status=400
//	  errors=100 for 0s: {"error":{"message":"You have insufficient
//	  credits to make this request. Please purchase more credits ..."}}
//
// A generic 400 charged nothing to the endpoint, so it kept full rank on
// every request: 708 failed round trips in 90 minutes, each burning 1-6s
// of the caller's latency budget before the chain walked on. The demotion
// is what makes it fall behind a healthy sibling. The message list is
// deliberately narrow: an ordinary 400 (a validation error, a token
// minimum, an unsupported parameter) is still a client request error and
// must not demote a healthy endpoint.
func isQuotaRefusal(statusCode int, msg string) bool {
	if statusCode != 400 {
		return false
	}
	lower := strings.ToLower(msg)
	return strings.Contains(lower, "insufficient credits") ||
		strings.Contains(lower, "out of credits") ||
		strings.Contains(lower, "not enough credits") ||
		strings.Contains(lower, "purchase more credits") ||
		strings.Contains(lower, "insufficient quota") ||
		strings.Contains(lower, "quota exceeded")
}

// isTimeoutFailure reports whether err is a deadline, by TYPE rather than by
// message. net.Error.Timeout() is true for context.DeadlineExceeded, for the
// *url.Error that wraps it, and for net/http's own header timeout, so one check
// covers every shape a deadline takes in this codebase -- including the
// per-request context.WithTimeout in api.go/responses_api.go, whose message
// ("context deadline exceeded") is shared with several unrelated failures.
func isTimeoutFailure(err error) bool {
	if err == nil {
		return false
	}
	var nerr net.Error
	return errors.As(err, &nerr) && nerr.Timeout()
}

// MarkNoVision records that an endpoint rejected an image request, so it is
// skipped for subsequent vision requests. Runtime-only; not persisted.
// LearnProtocol records which protocol answered for this endpoint after the
// other one refused.
func (r *Router) LearnProtocol(ep *ModelEndpoint, p protocol) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.learnedProtocol[ep.ModelKey()] = p
}

// ProtocolFor returns the protocol to address ep with: a learned one if the
// endpoint has proved which shape it speaks, otherwise the configured one.
func (r *Router) ProtocolFor(ep *ModelEndpoint) protocol {
	r.mu.Lock()
	learned, ok := r.learnedProtocol[ep.ModelKey()]
	r.mu.Unlock()
	if ok {
		// A learned protocol outranks the configured one in BOTH directions.
		// The common case is exactly this: an endpoint configured for chat that
		// turned out to be responses-only. Returning the configured value
		// whenever that is chat would ignore the learning forever.
		return learned
	}
	return ep.UpstreamProtocol()
}

func (r *Router) MarkNoVision(ep *ModelEndpoint) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.noVision[ep.ModelKey()] = true
}

// visionEligible reports whether ep can serve a request that requires vision.
// Non-vision requests (requireVision=false) are always eligible.
func (r *Router) visionEligible(ep *ModelEndpoint, requireVision bool) bool {
	if !requireVision {
		return true
	}
	return ep.SupportsVision() && !r.noVision[ep.ModelKey()]
}

// isEligibleLocked reports whether ep can serve the request at all. Priority
// routing never blocks an endpoint, so only capability eligibility remains:
// vision (when required) and learned noVision marks.
func (r *Router) isEligibleLocked(ep *ModelEndpoint, requireVision bool) bool {
	return r.visionEligible(ep, requireVision)
}

// isVisionUnsupported reports whether a provider error indicates the model
// cannot handle image/multimodal content, so we can mark it noVision.
func isVisionUnsupported(msg string) bool {
	s := strings.ToLower(msg)
	return strings.Contains(s, "image_url") ||
		strings.Contains(s, "multimodal") ||
		(strings.Contains(s, "vision") && strings.Contains(s, "support")) ||
		strings.Contains(s, "does not support image")
}

func (r *Router) GetSession(sessionID string) (ModelEndpoint, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	se, ok := r.sessions[sessionID]
	if !ok {
		return ModelEndpoint{}, false
	}
	return se.ep, true
}

func (r *Router) GetAllSessions() map[string]ModelEndpoint {
	r.mu.RLock()
	defer r.mu.RUnlock()
	result := make(map[string]ModelEndpoint, len(r.sessions))
	for k, se := range r.sessions {
		result[k] = se.ep
	}
	return result
}

// ServingChain returns the logical model (profile) a session is bound to —
// the profile the client requested. The inflight panel must show that profile,
// so an operator never sees an impossible pairing like "smart" serving a
// work-chain endpoint.
func (r *Router) ServingChain(sessionID string) string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	se, ok := r.sessions[sessionID]
	if !ok {
		return ""
	}
	return se.model
}

func (r *Router) GetAllCooldowns() map[string]CooldownEntry {
	r.mu.RLock()
	defer r.mu.RUnlock()
	result := make(map[string]CooldownEntry, len(r.cooldowns))
	for k, v := range r.cooldowns {
		result[k] = v
	}
	return result
}

// GetAllSqliteStats returns a read-only snapshot of every table in the
// underlying SQLite state database (priorities/TPS, sticky sessions, meta,
// plus the database path and on-disk size). It is surfaced on the admin
// dashboard so an operator can see the persisted state without opening the
// database by hand.
func (r *Router) GetAllSqliteStats() map[string]interface{} {
	if r == nil || r.store == nil {
		return map[string]interface{}{}
	}
	stats, err := r.store.loadAllStats()
	if err != nil {
		return map[string]interface{}{"error": err.Error()}
	}
	return stats
}

// GetAllPriorities returns the persisted priorities (observed tokens-per-
// second) map straight from the store.
func (r *Router) GetAllPriorities() map[string]float64 {
	if r == nil || r.store == nil {
		return nil
	}
	p, err := r.store.loadPriorities()
	if err != nil {
		return nil
	}
	return p
}

// GetAllMeta returns the persisted meta key/values straight from the store.
func (r *Router) GetAllMeta() map[string]string {
	if r == nil || r.store == nil {
		return nil
	}
	m, err := r.store.loadMeta()
	if err != nil {
		return nil
	}
	return m
}

// EndpointErrorState is one endpoint's live ranking state: the successes and
// failures behind its success ratio, plus the score the selector ranks by.
type EndpointErrorState struct {
	ModelKey     string  `json:"model_key"`
	ErrorCount   int     `json:"error_count"`
	SuccessCount int     `json:"success_count"`
	StatusCode   int     `json:"status_code"`
	LastError    string  `json:"last_error"`
	Score        float64 `json:"score"`
}

// GetAllEndpointState snapshots every endpoint's error count and live score,
// keyed order irrelevant. Used by the /v1/airouter/state endpoint.
func (r *Router) GetAllEndpointState() []EndpointErrorState {
	r.mu.RLock()
	defer r.mu.RUnlock()
	// Score needs the endpoint's intelligence, which lives in the config
	// rather than the error table, so index the chains by key first.
	eps := map[string]ModelEndpoint{}
	if cfg := r.config.Load(); cfg != nil {
		for _, mc := range cfg.Models {
			for _, ep := range mc.Chain {
				eps[ep.Key()] = ep
			}
		}
	}
	out := make([]EndpointErrorState, 0, len(r.cooldowns))
	for key, cd := range r.cooldowns {
		// Same arithmetic rankEndpointsLocked ranks by, so the admin views
		// report the number that actually decided the selection.
		hostPenalty := 1.0
		if ep, ok := eps[key]; ok {
			if hk := r.hostKeyForProviderLocked(ep.Provider); hk != "" {
				hostPenalty = r.hostPenaltyLocked(hk)
			}
		}
		successCount, errCount := attemptWindowCounts(cd.SuccessEvents, cd.ErrorEvents, time.Now())
		out = append(out, EndpointErrorState{
			ModelKey:     key,
			ErrorCount:   cd.ErrorCount,
			SuccessCount: cd.SuccessCount,
			StatusCode:   cd.StatusCode,
			LastError:    cd.LastError,
			Score: func() float64 {
				now := time.Now()
				r.tpsMu.Lock()
				effectiveTPS := effectiveTPSFromSamples(r.tpsSamples[key], now)
				if effectiveTPS <= 0 {
					effectiveTPS = r.tps[key]
				}
				r.tpsMu.Unlock()
				auditEP := eps[key]
				return endpointPriorityScore(&auditEP, successCount, errCount, effectiveTPS, hostPenalty, r.priorityModifierOf(auditEP))
			}(),
		})
	}
	return out
}

// ProviderError is an upstream failure that carries the HTTP response that
// produced it, so the router can classify the failure (status code, Retry-After
// hint, body excerpt) instead of guessing from the message.
type ProviderError struct {
	StatusCode int
	Body       []byte
	Err        error
	RetryAfter time.Duration
	Proxy      *ProxyInfo
	// QuotaRefusal is set by ccMapError for a Command Code quota/credit
	// exhaustion (429 RATE_LIMITED window, insufficient_quota monthly, or a
	// 400/402/422 credit refusal). It carries the parsed window + reset that
	// ccMapError's rebuilt client body drops, so the Command Code shim can
	// track which key is windowed-out and until when. Nil for every other
	// provider and for non-quota Command Code errors.
	QuotaRefusal *ccQuotaRefusal
}

func (e *ProviderError) Error() string {
	if e.Err != nil {
		if e.RetryAfter > 0 {
			return fmt.Sprintf("%v (retry-after %v)", e.Err, e.RetryAfter)
		}
		return e.Err.Error()
	}
	if len(e.Body) > 0 {
		return string(e.Body)
	}
	return "provider error"
}

func (e *ProviderError) Unwrap() error {
	return e.Err
}

// ProxyURL is the URL of the proxy that carried this attempt, or "" when the
// attempt went direct (or no proxy is recorded). Mirrors ProxyError.ProxyURL.
func (e *ProviderError) ProxyURL() string {
	if e == nil || e.Proxy == nil {
		return ""
	}
	return e.Proxy.URL
}

// maxRetryAfter is the ceiling on a parsed Retry-After value.
//
// It exists to keep ParseRetryAfter's contract total: secs*time.Second can
// overflow int64 once the delta exceeds ~292 years, and an overflowed product is
// a NEGATIVE Duration, which callers read as "no hint" and silently ignore.
// A hostile or buggy upstream could therefore erase its own backoff floor just
// by sending a huge integer. Clamping to a generous fixed bound keeps the value
// honest, positive, and bounded, so honouring it can never overflow downstream
// arithmetic.
const maxRetryAfter = 7 * 24 * time.Hour

// ParseRetryAfter parses an HTTP Retry-After header value into a Duration.
// It accepts both the delta-seconds form (an integer, e.g. "120") and the
// HTTP-date form (RFC 1123 / RFC 7231). On any parse failure it returns 0 so
// callers can fall back to their own backoff. A negative or zero value is
// treated as "no useful hint" and also returns 0.
//
// The returned Duration is always non-negative and never exceeds maxRetryAfter,
// including for absurd delta-seconds values that would otherwise overflow
// time.Duration and come back negative.
func ParseRetryAfter(raw string) time.Duration {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0
	}
	// Delta-seconds form: "120"
	if secs, err := strconv.Atoi(raw); err == nil {
		if secs <= 0 {
			return 0
		}
		// Compare before multiplying: int64(secs)*int64(time.Second) would
		// overflow here, and the overflowed (negative) result would be
		// indistinguishable from "no hint".
		if int64(secs) > int64(maxRetryAfter/time.Second) {
			return maxRetryAfter
		}
		return time.Duration(secs) * time.Second
	}
	// HTTP-date form: "Wed, 21 Oct 2015 07:28:00 GMT"
	if t, err := http.ParseTime(raw); err == nil {
		d := time.Until(t)
		if d <= 0 {
			return 0
		}
		if d > maxRetryAfter {
			return maxRetryAfter
		}
		return d
	}
	return 0
}
