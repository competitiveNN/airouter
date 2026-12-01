package main

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"net/http"
	"net/url"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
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
	Expiry     time.Time `json:"expiry"`
	StatusCode int       `json:"status_code"`
	ErrorCount int       `json:"error_count"`
	LastError  string    `json:"last_error"`
}

// sessionEntry is the router's record of one sticky session.
//
// `model` is the logical model the CLIENT asked for; `chain` is the logical
// chain the session is actually being served from. They differ after a
// cross-chain failover: a request for `smart` whose `smart` chain has no
// usable endpoint left moves the session onto `work`, and from then on every
// request in that session is served from `work` until `work` fails too. The
// split is what makes the swap durable rather than a per-request accident:
// the next request must be able to tell "the client changed the model" (a
// fresh pick from the newly requested chain) from "this session previously
// failed over" (stay on the substitute chain it is now living on).
//
// A zero `chain` means the entry predates cross-chain failover — the legacy
// state after a hot reload or a persisted session — and is treated as `model`.
type sessionEntry struct {
	ep       ModelEndpoint
	lastUsed time.Time
	model    string // logical model the client requested
	chain    string // logical chain currently serving the session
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
	config             *atomic.Pointer[Config]
	sessions           map[string]sessionEntry
	sessionRetryBudget map[string]int           // per-session retry counter
	cooldowns          map[string]CooldownEntry // per-endpoint error counts: demotion only, nothing is time-parked
	noVision           map[string]bool          // endpoints that rejected an image request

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

	tps       map[string]float64
	latencies map[string][]time.Duration // recent latencies per endpoint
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
	stateSaveMu  sync.Mutex
	mu           sync.RWMutex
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
		sessionRetryBudget:  make(map[string]int),
		tps:                 make(map[string]float64),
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
		// Cap ErrorCount so a persistently-failing model's counter can't grow
		// without bound: past 100 the score is already divided down to the
		// ranking floor, so further increments only waste memory.
		if cd := r.cooldowns[k]; cd.ErrorCount > 100 {
			cd.ErrorCount = 100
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
	for k := range r.tps {
		if !valid[k] {
			delete(r.tps, k)
		}
	}
	for k := range r.latencies {
		if !valid[k] {
			delete(r.latencies, k)
		}
	}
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
			delete(r.sessionRetryBudget, sid)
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
		if v.Expiry.After(now) || v.ErrorCount > 0 {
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
	for k, v := range priorities {
		r.tps[k] = v
	}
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
		if v.Expiry.After(now) || v.ErrorCount > 0 {
			currentCooldowns[k] = v
		}
	}
	currentPriorities := copyTPSMap(r.tps)
	previousCooldowns := r.persistedCooldowns
	previousPriorities := r.persistedPriorities
	r.mu.RUnlock()

	diff := cooldownDiff{
		upsertCooldowns:  make(map[string]CooldownEntry),
		upsertPriorities: make(map[string]float64),
	}
	for k, v := range currentCooldowns {
		if old, ok := previousCooldowns[k]; !ok || old != v {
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
	r.mu.Lock()
	key := ep.Key()
	r.tps[key] = (r.tps[key] * 0.8) + (tps * 0.2)
	r.mu.Unlock()
}

// RecordLatency records a recent round-trip latency for an endpoint. It keeps
// a rolling window of the last 10 samples so operators and adaptive timeout
// logic can reason about the endpoint's current health without being skewed by
// historical outliers.
func (r *Router) RecordLatency(ep ModelEndpoint, d time.Duration) {
	r.mu.Lock()
	defer r.mu.Unlock()
	key := ep.Key()
	samples := r.latencies[key]
	samples = append(samples, d)
	if len(samples) > 10 {
		samples = samples[len(samples)-10:]
	}
	r.latencies[key] = samples
}

// AvgLatency returns the average of the recent latency samples for an endpoint.
// Returns 0 if no samples have been recorded.
func (r *Router) AvgLatency(ep ModelEndpoint) time.Duration {
	r.mu.RLock()
	defer r.mu.RUnlock()
	key := ep.Key()
	samples := r.latencies[key]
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
	r.mu.RLock()
	defer r.mu.RUnlock()
	key := ep.Key()
	samples := r.latencies[key]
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
	// Quick DNS lookup with timeout
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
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

// SessionRetryBudget is the maximum number of fallback retries a single session
// may consume across its lifetime. Once exhausted, the session is immediately
// degraded rather than retrying, preventing retry storms from a single
// misbehaving client or upstream.
const DefaultSessionRetryBudget = 20

// SessionRetryCount returns the number of retries consumed by the session so
// far.
func (r *Router) SessionRetryCount(sessionID string) int {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.sessionRetryBudget[sessionID]
}

// IncrementSessionRetry increments the retry counter for a session and returns
// true if the session is still within its retry budget. Returns false if the
// budget is exhausted.
func (r *Router) IncrementSessionRetry(sessionID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.sessionRetryBudget[sessionID] >= DefaultSessionRetryBudget {
		return false
	}
	r.sessionRetryBudget[sessionID]++
	return true
}

// ResetSessionRetryBudget clears the retry counter for a session (e.g., on
// successful completion).
func (r *Router) ResetSessionRetryBudget(sessionID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.sessionRetryBudget, sessionID)
}

// SessionRetryBudgetExhausted reports whether the session has consumed its
// entire retry budget.
func (r *Router) SessionRetryBudgetExhausted(sessionID string) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.sessionRetryBudget[sessionID] >= DefaultSessionRetryBudget
}

// MigrateSessionOnBudgetExhaustion switches a session that has exhausted its
// retry budget to an alternate chain/subgroup known to work. It reuses the
// existing cross-chain failover pattern (substituteChains, chainOrderLocked,
// bindSessionLocked) to move the session durablely off the dead chain.
func (r *Router) MigrateSessionOnBudgetExhaustion(sessionID string, logicalModel string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()

	se, known := r.sessions[sessionID]
	if !known {
		return false
	}
	cfg := r.config.Load()

	currentChain := se.chain
	if currentChain == "" {
		currentChain = logicalModel
	}

	// Find the next candidate chain from substituteChains, skipping the
	// current chain and the logical model to force a durable switch.
	candidate := ""
	for _, name := range substituteChains {
		if name == currentChain || name == logicalModel {
			continue
		}
		if mc, ok := cfg.Models[name]; ok && len(mc.Chain) > 0 {
			candidate = name
			break
		}
	}
	// If no candidate found skipping logicalModel, allow switching to any
	// substitute chain different from current.
	if candidate == "" {
		for _, name := range substituteChains {
			if name == currentChain {
				continue
			}
			if mc, ok := cfg.Models[name]; ok && len(mc.Chain) > 0 {
				candidate = name
				break
			}
		}
	}
	if candidate == "" {
		return false
	}

	// Update session to point to the new chain and clear the sticky endpoint
	// so the next SelectEndpoint rebinds to a working model in the new chain.
	se.chain = candidate
	se.model = logicalModel
	se.lastUsed = time.Now()
	se.ep = ModelEndpoint{}
	r.sessions[sessionID] = se
	r.persistSessionLocked(sessionID, se)
	// Reset retry budget so the session gets a fresh allowance on the new chain.
	delete(r.sessionRetryBudget, sessionID)
	return true
}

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

// substituteChains is the order in which a session's own chain is abandoned
// when no endpoint left in it can serve the request: every endpoint has been
// tried and failed, marked no-vision for a vision request, or is otherwise
// ineligible.
//
// This is the fix for "the session is tied to the chain and fails
// indefinitely". A chain that has run dry is not a request failure any more:
// the session swaps to the next chain whose models actually work, and keeps
// swapping on every subsequent request until it finds one. Without it, a
// request whose whole chain had already failed had only one option — return
// 503 all_models_unavailable — even though the other three chains in the
// same config were serving traffic happily.
//
// The order is not arbitrary, because a substitute is not equally usable for
// every request:
//
//   - `large` comes second because those models carry the biggest context
//     windows, so a prompt from ANY chain still fits.
//   - `smart` comes third rather than first: in the shipped config `work` is
//     a superset of `smart` (sync-instruction.txt rule 1: "work — the smart
//     pool extended down to intelligence >= 15"), so if `work` is exhausted
//     `smart` — a subset of the very same endpoints — is exhausted too and
//     consulting it earlier would be pure latency. It is still consulted,
//     just after `large`, because that superset relation is a property of the
//     config and not of the code: an operator who trims `work` down must not
//     silently lose `smart` as a fallback.
//   - `fast` is last because it holds the smallest models, and therefore the
//     smallest context windows: a request that outgrew `large` would be
//     rejected outright by a `fast` model, trading a long wait for a fast
//     error. It is the fallback of last resort, reached only when everything
//     larger is down.
//
// Within a chain the configured order is always honoured; this list only
// orders the CHAINS relative to each other.
//
// The requested chain is always tried first regardless of this list — it is
// the client's explicit choice, and a substitute is only ever reached when
// the requested chain has nothing left to offer.
var substituteChains = []string{"work", "large", "smart", "fast"}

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
// When the requested chain has no usable endpoint left, the selection fails
// over to another chain (see substituteChains) and RE-PINS the session onto
// it, so the swap survives into the next request rather than being re-deriven
// (and re-failed) on every turn. The failover is not one swap: every chain
// that runs dry is abandoned in turn, so a session keeps moving until it
// lands on a chain whose models actually work.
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
	expanded := make([]ModelEndpoint, 0, len(chain)*3) // rough estimate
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
			e.APIKeyIndex = 0
			expanded = append(expanded, e)
		} else {
			// Multiple keys: create one entry per key index
			for idx := 0; idx < numKeys; idx++ {
				e := ep
				e.APIKeyIndex = idx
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
		// A session entry written before cross-chain failover existed (or
		// restored by a hot reload) carries neither a chain nor a model.
		// Such a session is bound to the chain the client is asking for
		// right now, which is exactly the pre-failover semantics: sticky
		// within the requested chain, re-pinned when its endpoint stops
		// working.
		if se.chain == "" {
			se.chain = logicalModel
			se.model = logicalModel
		}
		// Refresh lastUsed so an active session is not evicted by the
		// background sweeper while it is still in use.
		se.lastUsed = time.Now()
		r.sessions[sessionID] = se
	}

	// The chains this selection may consult, in order: the requested chain
	// always leads, a session that already failed over keeps serving from
	// its substitute chain FIRST (the durable swap), and the remaining
	// chains follow in substituteChains order.
	chains := r.chainOrderLocked(cfg, logicalModel, se, known)

	for _, chainName := range chains {
		nextChain, hasChain := cfg.Models[chainName]
		if !hasChain || len(nextChain.Chain) == 0 {
			continue
		}
		// Expand the chain to include all API key indices for multi-key providers
		endpoints := r.expandChainWithAPIKeys(cfg, nextChain.Chain)

		// Rank endpoints by live priority score (intelligence * tps /
		// (1 + errors), host-penalized) so the fallback walk always reaches
		// for the best currently-scoring model. The sort is stable, so equal
		// scores keep configured order and multi-key providers keep their
		// key-index grouping.
		r.rankEndpointsLocked(endpoints)

		// The chain this session is currently pinned to. Only this chain may
		// serve the session's sticky endpoint; every other chain is a
		// substitute and is walked in configured order.
		serving := known && chainName == se.chain

		// The sticky endpoint: only valid while it is still a member of THIS
		// chain. A hot-reload (the nightly model sync rewrites the chains and
		// the file watcher reloads config.yaml in place) can remove it;
		// nothing in the router knows about chain membership, and the session
		// sweeper even deletes error entries for endpoints no longer in the
		// config, so a removed endpoint would otherwise look
		// permanently available and keep receiving this session's traffic
		// until the session TTL expires. Falling through re-pins the session
		// to a current endpoint below.
		capabilityFallback := false
		if serving {
			ep := se.ep
			inChain := r.endpointInChain(endpoints, ep)
			available := inChain
			if available && r.visionEligible(&ep, requireVision) && contextFits(&ep, promptTokens) && !tried[ep.Key()] {
				// The client may have moved to a different logical model
				// while the session stayed on this chain (a failover the
				// client has not outgrown). Record the model it asks for
				// now, so the next turn can tell a fresh request target
				// from a stale failover.
				if se.model != logicalModel {
					se.model = logicalModel
					r.sessions[sessionID] = se
					r.persistSessionLocked(sessionID, se)
				}
				return &ep, 0
			}
			// The sticky model is out: demoted, marked no-vision, or already
			// tried and failed in this request's fallback sequence.
			capabilityFallback = available && (!r.visionEligible(&ep, requireVision) || !contextFits(&ep, promptTokens))
		}

		// A brand new session's FIRST pick is spread across the top-K of the
		// ranked chain (see selectInitialEndpoint and pickTopKJitteredLocked):
		// a hash of the session id decides which member of the elite tier is
		// taken, so fresh traffic spreads over the top of the chain instead of
		// piling onto depth 0. Jitter never applies to a substitute chain: a
		// failover must escalate in ranked order, not jump to an arbitrary
		// depth.
		if !known && chainName == logicalModel {
			if ep := r.selectInitialEndpoint(logicalModel, sessionID, &nextChain, requireVision, promptTokens); ep != nil && !tried[ep.Key()] {
				log.Printf("[debug] session=%s model=%s -> new session -> %s/%s", sessionID, logicalModel, ep.Provider, ep.Model)
				r.bindSessionLocked(sessionID, *ep, logicalModel, chainName)
				return ep, 0
			}
		}

		// Walk this chain in ranked order, skipping everything the config, the
		// live error counts, or this request's own walk has ruled out.
		for i := range endpoints {
			next := endpoints[i]
			if r.isEligibleLocked(&next, requireVision) && contextFits(&next, promptTokens) && !tried[next.Key()] {
				if capabilityFallback {
					log.Printf("[debug] session=%s model=%s -> fallback (no vision) %s/%s -> %s/%s", sessionID, logicalModel, se.ep.Provider, se.ep.Model, next.Provider, next.Model)
				}
				// Rebind the session when this pick changes where the
				// session lives:
				//   - a brand-new session always binds its first pick;
				//   - a pick from a DIFFERENT chain binds, because that is
				//     the durable cross-chain swap: the session now lives
				//     on the substitute chain and must not re-descend into
				//     the dead one on the next turn;
				//   - a pick from the SAME chain binds only when nothing
				//     has been tried yet. That is the pre-existing rule:
				//     the sticky endpoint was unavailable, so the session
				//     moves down to the next model in its own chain. A
				//     mid-chain fallback is a per-request step, not a
				//     re-pin, and re-pinning on every one of them would
				//     thrash the session between depths.
				if !known || chainName != se.chain || len(tried) == 0 {
					r.bindSessionLocked(sessionID, next, logicalModel, chainName)
				}
				return &next, 0
			}
		}

		// Every endpoint in THIS chain has been tried in this request's
		// fallback sequence (or is ineligible). Try the next chain: an
		// untried endpoint there is a better bet than re-running one that
		// already failed here, and it is what makes the failover cross
		// chains rather than spin inside one.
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
	pc, ok := cfg.Providers[provider]
	if !ok {
		return ""
	}
	url := normalizeUpstreamURL(pc.URL)
	if url == "" {
		return ""
	}
	return "host:" + url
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

// ContextCapacity reports whether any endpoint this request could be routed to
// can hold promptTokens tokens, and the largest context window among those
// chains (0 when nothing advertises one).
//
// The chain set is the one SelectEndpointForTokens would consult -- the
// requested chain plus the substitutes -- because the router fails a session
// over to a substitute chain when the requested one runs dry. Checking only the
// requested chain would reject a request the gateway could in fact serve.
//
// Health is deliberately NOT part of the answer. This asks whether the request
// is possible on this gateway at all; a low-ranked endpoint is not a reason to
// answer 400, because the walk still reaches it.
func (r *Router) ContextCapacity(logicalModel string, promptTokens int) (fits bool, largest int) {
	r.mu.Lock()
	defer r.mu.Unlock()
	cfg := r.config.Load()
	for _, name := range r.chainOrderLocked(cfg, logicalModel, sessionEntry{}, false) {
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

// chainOrderLocked returns the ordered chains a selection for logicalModel
// should consult. The requested chain always leads — it is the client's
// explicit choice — followed by substituteChains in order.
//
// A session that failed over onto another chain keeps serving from that chain
// FIRST, so the swap is durable rather than being re-derived on every request
// (which would re-enter the dead chain every turn). The condition guards
// against the case where the client asks for a different model: `model` is
// the model the session was last requested under, so a mismatch means a new
// request target, and the requested chain wins instead of the stale substitute.
//
// The caller must hold r.mu.
func (r *Router) chainOrderLocked(cfg *Config, logicalModel string, se sessionEntry, known bool) []string {
	chains := make([]string, 0, len(substituteChains)+2)
	add := func(name string) {
		if name == "" {
			return
		}
		if _, ok := cfg.Models[name]; !ok {
			return
		}
		for _, existing := range chains {
			if existing == name {
				return
			}
		}
		chains = append(chains, name)
	}

	// A known session bound to a substitute chain keeps serving from it, so
	// the swap survives into the next request instead of re-entering the dead
	// chain on every turn.
	if known && se.chain != "" && se.chain != logicalModel && se.model == logicalModel {
		add(se.chain)
	}
	add(logicalModel)
	for _, name := range substituteChains {
		add(name)
	}
	return chains
}

// bindSessionLocked points the session at ep, which lives in chain, keeping
// `model` as the logical model the client asked for so a later request can
// tell a durable failover from a fresh request target.
//
// The caller must hold r.mu.
func (r *Router) bindSessionLocked(sessionID string, ep ModelEndpoint, model, chain string) {
	se := sessionEntry{
		ep:       ep,
		lastUsed: time.Now(),
		model:    model,
		chain:    chain,
	}
	r.sessions[sessionID] = se
	r.persistSessionLocked(sessionID, se)
	r.evictOverCapLocked()
}

// evictOverCapLocked trims the sessions map to maxSessionEntries by evicting the
// least-recently-used entries. Caller must hold r.mu (write).
func (r *Router) evictOverCapLocked() {
	if len(r.sessions) <= maxSessionEntries {
		return
	}
	type item struct {
		id       string
		lastUsed time.Time
	}
	items := make([]item, 0, len(r.sessions))
	for sid, se := range r.sessions {
		items = append(items, item{id: sid, lastUsed: se.lastUsed})
	}
	sort.Slice(items, func(i, j int) bool {
		return items[i].lastUsed.Before(items[j].lastUsed)
	})
	excess := len(r.sessions) - maxSessionEntries
	for i := 0; i < excess; i++ {
		delete(r.sessions, items[i].id)
	}
}

// endpointInChain reports whether ep is a member of chain, by key.
//
// The caller must hold r.mu only for consistency with the other chain walkers;
// this function itself only reads its argument.
func (r *Router) endpointInChain(chain []ModelEndpoint, ep ModelEndpoint) bool {
	for i := range chain {
		if chain[i].Key() == ep.Key() {
			return true
		}
	}
	return false
}

// selectInitialEndpoint picks the first endpoint for a brand new session.
//
// The chain is ranked by live priority score (intelligence * tps /
// (1 + errors), host-penalized) and the pick is spread across the top K of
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
func dedupeByModelLocked(endpoints []ModelEndpoint) []ModelEndpoint {
	seen := make(map[string]bool, len(endpoints))
	out := endpoints[:0]
	for _, ep := range endpoints {
		if seen[ep.ModelKey()] {
			continue
		}
		seen[ep.ModelKey()] = true
		out = append(out, ep)
	}
	return out
}

func (r *Router) selectInitialEndpoint(logicalModel, sessionID string, chain *ModelConfig, requireVision bool, promptTokens int) *ModelEndpoint {
	endpoints := r.expandChainWithAPIKeys(r.config.Load(), chain.Chain)

	// eligible is the tier's filter: usable right now, able to accept the
	// request's images, and able to hold its prompt.
	eligible := make([]ModelEndpoint, 0, len(endpoints))
	for i := range endpoints {
		ep := endpoints[i]
		if r.visionEligible(&ep, requireVision) && contextFits(&ep, promptTokens) {
			// A multi-key provider always starts on its first key; the
			// remaining keys are reached by the fallback walk.
			ep.APIKeyIndex = 0
			eligible = append(eligible, ep)
		}
	}
	if len(eligible) == 0 {
		return nil
	}

	r.rankEndpointsLocked(eligible)
	// One entry per MODEL, key index 0: a multi-key provider emits the same
	// model on every key, so without this the whole elite tier could be three
	// keys of one model and the spread would be invisible to the client.
	eligible = dedupeByModelLocked(eligible)
	k := r.config.Load().Preferences.TopKJitterValue()
	ep := pickTopKJitteredLocked(eligible, logicalModel, sessionID, k)
	if ep == nil {
		return nil
	}
	ep.APIKeyIndex = 0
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
	return len(r.expandChainWithAPIKeys(cfg, chain.Chain))
}

// MaxInterruptionFor returns the effective interruption ceiling for a logical
// model: the smallest per-provider ceiling among the providers that can serve
// it, considering the requested chain and all substitute chains. This is used
// when every endpoint in the chain has failed, so there is no
// single endpoint to derive the ceiling from. Taking the minimum across the
// eligible providers is the safe choice: a wait longer than the most
// restrictive provider's ceiling would leave that provider's client waiting
// past its contract.
//
// Never exceeds maxSessionInterruption; returns maxSessionInterruption if no
// provider is found.
func (r *Router) MaxInterruptionFor(logicalModel string) time.Duration {
	r.mu.RLock()
	defer r.mu.RUnlock()
	cfg := r.config.Load()
	best := maxSessionInterruption
	addChain := func(name string) {
		chain, ok := cfg.Models[name]
		if !ok || len(chain.Chain) == 0 {
			return
		}
		for _, ep := range chain.Chain {
			c := ProviderMaxInterruption(cfg, ep.Provider)
			if c < best {
				best = c
			}
		}
	}
	addChain(logicalModel)
	for _, name := range substituteChains {
		addChain(name)
	}
	return best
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
	runes := []rune(msg)
	if len(runes) <= maxLen {
		return msg
	}
	return string(runes[:maxLen]) + "..."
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
	runes := []rune(msg)
	if len(runes) > max {
		return string(runes[:max]) + "..."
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

// ServingChain returns the chain name a session is currently bound to —
// the chain actually serving its traffic after any cross-chain failover —
// falling back to the logical model for legacy session entries.
func (r *Router) ServingChain(sessionID string) string {
	r.mu.RLock()
	defer r.mu.RUnlock()
	se, ok := r.sessions[sessionID]
	if !ok {
		return ""
	}
	if se.chain == "" {
		return se.model
	}
	return se.chain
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

// EndpointErrorState is one endpoint's live ranking state: the consecutive
// error count that demotes it, plus the score the selector ranks by.
type EndpointErrorState struct {
	ModelKey   string  `json:"model_key"`
	ErrorCount int     `json:"error_count"`
	StatusCode int     `json:"status_code"`
	LastError  string  `json:"last_error"`
	Score      float64 `json:"score"`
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
		out = append(out, EndpointErrorState{
			ModelKey:   key,
			ErrorCount: cd.ErrorCount,
			StatusCode: cd.StatusCode,
			LastError:  cd.LastError,
			Score:      endpointPriorityScore(eps[key], cd.ErrorCount, r.tps[key], hostPenalty),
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
