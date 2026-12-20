package main

import (
	"encoding/json"
	"log"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// usageRollupRetentionDays is how many daily rollup buckets are kept. The
// minute ring only retains dashboardRingLen (~7d) ticks, so monthly (and
// longer) usage reports need durable per-day totals. 400 days covers just over
// a year of operational reporting while keeping the file small: one record per
// (active day, endpoint).
const usageRollupRetentionDays = 400

// usageCounters is one set of summed attempt telemetry for a single endpoint
// over a bucket (one minute tick or one rolled-up day). The fields mirror the
// per-tick maps in attemptTick so a rollup day can be folded from ticks without
// transforming the data.
type usageCounters struct {
	Attempts    int64 `json:"attempts"`
	Failures    int64 `json:"failures"`
	Tokens      int64 `json:"tokens"`
	LatencyNS   int64 `json:"latency_ns"`
	ActiveTicks int64 `json:"active_ticks"`
	// QuotaRefusals counts Command Code quota-window refusals (429 rate-limited
	// window, insufficient_quota monthly, or the free-model daily cap) that were
	// observed while an endpoint was being tried. A windowed key is not parked --
	// it is tried last and still gets its share of attempts -- so this is a
	// pressure gauge, not a failure count, and it folds with the daily rollup
	// exactly like every other counter.
	QuotaRefusals int64 `json:"quota_refusals"`
}

// usageRollupStore keeps durable per-day, per-endpoint usage totals. It is the
// long-retention companion to the in-memory minute ring: completed minute
// ticks are folded into the current day's bucket and the whole store is
// atomically rewritten, so a restart (or a ring that has aged past 7d) does not
// lose monthly history.
//
// The store has its own RWMutex and is only ever folded from the single
// dashboard telemetry goroutine (plus an idempotent restore at startup), while
// dashboard scrapes read daily ranges from HTTP goroutines. Lock ordering is
// m.mu -> rollup.mu on the restore path; no path takes rollup.mu and then m.mu,
// so the two never deadlock.
type usageRollupStore struct {
	path string
	mu   sync.RWMutex
	// days maps a UTC day ("2006-01-02") to endpoint raw key -> counters.
	days map[string]map[string]*usageCounters
}

// usageRollupFile is the on-disk JSON shape. A version field lets a future
// migration detect an incompatible file; unknown fields are ignored by the
// decoder.
type usageRollupFile struct {
	Version int                                  `json:"version"`
	Days    map[string]map[string]*usageCounters `json:"days"`
}

func newUsageRollupStore(path string) *usageRollupStore {
	return &usageRollupStore{
		path: path,
		days: make(map[string]map[string]*usageCounters),
	}
}

// EnableUsageRollup creates (or loads) the durable daily rollup store and
// attaches it to the metrics registry. It must be called before
// StartDashboardTelemetry so the journal restore can fold recent days into the
// store. An empty path disables rollups; a corrupt or unreadable file is logged
// and starts empty rather than failing startup — the minute ring still serves
// live and daily data.
func (m *Metrics) EnableUsageRollup(path string) error {
	if m == nil || path == "" {
		return nil
	}
	s := newUsageRollupStore(path)
	if err := s.load(); err != nil {
		log.Printf("[dashboard] usage rollup load failed (starting empty): %v", err)
	}
	m.mu.Lock()
	m.usageRollup = s
	m.mu.Unlock()
	return nil
}

// load reads the rollup file. A missing file is not an error. Each day/endpoint
// record is defensively validated: negative counters are clamped to zero and a
// day key that is not a real calendar date is dropped, so a torn or hand-edited
// file cannot poison the analytics query.
func (s *usageRollupStore) load() error {
	b, err := os.ReadFile(s.path)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}
	var f usageRollupFile
	if err := json.Unmarshal(b, &f); err != nil {
		return err
	}
	if f.Days == nil {
		return nil
	}
	days := make(map[string]map[string]*usageCounters, len(f.Days))
	for day, byEp := range f.Days {
		if _, err := time.Parse("2006-01-02", day); err != nil {
			continue
		}
		clean := make(map[string]*usageCounters, len(byEp))
		for ep, c := range byEp {
			if ep == "" || c == nil {
				continue
			}
			clean[ep] = sanitizeUsageCounters(*c)
		}
		if len(clean) > 0 {
			days[day] = clean
		}
	}
	s.mu.Lock()
	s.days = days
	s.mu.Unlock()
	return nil
}

// sanitizeUsageCounters clamps negative values to zero. Attempts/failures are
// monotonic counts and latency/tokens are non-negative sums, so a negative
// value can only come from a corrupt file or a bug; clamping keeps the rendered
// rates in [0,1] instead of producing nonsense.
func sanitizeUsageCounters(c usageCounters) *usageCounters {
	if c.Attempts < 0 {
		c.Attempts = 0
	}
	if c.Failures < 0 {
		c.Failures = 0
	}
	if c.Tokens < 0 {
		c.Tokens = 0
	}
	if c.LatencyNS < 0 {
		c.LatencyNS = 0
	}
	if c.ActiveTicks < 0 {
		c.ActiveTicks = 0
	}
	if c.QuotaRefusals < 0 {
		c.QuotaRefusals = 0
	}
	if c.Failures > c.Attempts && c.Attempts > 0 {
		// Failures are a subset of attempts; an inconsistent file should not
		// yield a >100% failure rate. Clamp rather than fabricate.
		c.Failures = c.Attempts
	}
	return &c
}

// save atomically rewrites the rollup file and prunes days older than the
// retention window. The write goes to a temp file in the same directory and is
// renamed into place, so a crash mid-write leaves either the old or the new
// file, never a half-written one.
func (s *usageRollupStore) save() error {
	if s == nil || s.path == "" {
		return nil
	}
	s.pruneLocked(usageRollupRetentionDays)

	s.mu.RLock()
	days := make(map[string]map[string]*usageCounters, len(s.days))
	for d, byEp := range s.days {
		cp := make(map[string]*usageCounters, len(byEp))
		for ep, c := range byEp {
			v := *c
			cp[ep] = &v
		}
		days[d] = cp
	}
	s.mu.RUnlock()

	f := usageRollupFile{Version: 1, Days: days}
	b, err := json.MarshalIndent(f, "", "  ")
	if err != nil {
		return err
	}
	if err := os.MkdirAll(filepath.Dir(s.path), 0o755); err != nil {
		return err
	}
	tmp := s.path + ".tmp"
	if err := os.WriteFile(tmp, b, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmp, s.path); err != nil {
		os.Remove(tmp)
		return err
	}
	return nil
}

// prune drops day buckets older than retentionDays. Caller need not hold the
// lock; pruneLocked takes it.
func (s *usageRollupStore) prune(retentionDays int) {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.pruneLocked(retentionDays)
}

func (s *usageRollupStore) pruneLocked(retentionDays int) {
	if retentionDays <= 0 {
		retentionDays = usageRollupRetentionDays
	}
	cutoff := time.Now().UTC().AddDate(0, 0, -retentionDays).Format("2006-01-02")
	for day := range s.days {
		// Day keys are zero-padded ISO dates, so lexicographic order matches
		// chronological order.
		if day < cutoff {
			delete(s.days, day)
		}
	}
}

// foldTick additively folds one completed minute tick into the bucket for its
// UTC day. It is called from the telemetry goroutine as each tick completes.
func (s *usageRollupStore) foldTick(t *attemptTick) {
	if s == nil || t == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	s.foldLocked(t.start, t)
}

// foldLocked folds t into the day bucket for day. Caller must hold s.mu (write).
func (s *usageRollupStore) foldLocked(day time.Time, t *attemptTick) {
	d := day.UTC().Format("2006-01-02")
	byEp := s.days[d]
	if byEp == nil {
		byEp = make(map[string]*usageCounters)
		s.days[d] = byEp
	}

	// accum folds one per-tick metric map into the matching endpoint counter,
	// resolving the raw endpoint string the dashboard renders.
	accum := func(src map[labelKey]int64, get func(*usageCounters) *int64) {
		for k, v := range src {
			ep := t.endpoints[k]
			if ep == "" {
				ep = string(k)
			}
			c := byEp[ep]
			if c == nil {
				c = &usageCounters{}
				byEp[ep] = c
			}
			*get(c) += v
		}
	}
	accum(t.attempts, func(c *usageCounters) *int64 { return &c.Attempts })
	accum(t.failures, func(c *usageCounters) *int64 { return &c.Failures })
	accum(t.tokens, func(c *usageCounters) *int64 { return &c.Tokens })
	accum(t.latencyNS, func(c *usageCounters) *int64 { return &c.LatencyNS })
	accum(t.activeTicks, func(c *usageCounters) *int64 { return &c.ActiveTicks })
	accum(t.quotaRefusals, func(c *usageCounters) *int64 { return &c.QuotaRefusals })
}

// replaceDaysFromTicks overwrites, rather than adds, the rollup days covered by
// the supplied ticks. It is used at journal restore: the journal is the
// authoritative record for the minutes it retains, so replaying it must not
// double-count days already present in the rollup file from before a restart.
// Days not covered by the ticks (older than the journal/ring retention) are
// left untouched.
func (s *usageRollupStore) replaceDaysFromTicks(ticks []*attemptTick) {
	if s == nil || len(ticks) == 0 {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	covered := make(map[string]bool)
	for _, t := range ticks {
		if t == nil {
			continue
		}
		covered[t.start.UTC().Format("2006-01-02")] = true
	}
	for d := range covered {
		delete(s.days, d)
	}
	for _, t := range ticks {
		if t == nil {
			continue
		}
		s.foldLocked(t.start, t)
	}
}

// dayRange returns a deep copy of the completed day buckets in [startDay,
// endDay) (UTC day keys), keyed by day then raw endpoint. It is read under
// RLock so a dashboard scrape never races the telemetry fold.
func (s *usageRollupStore) dayRange(startDay, endDay time.Time) map[string]map[string]usageCounters {
	if s == nil {
		return nil
	}
	first := startDay.UTC().Format("2006-01-02")
	last := endDay.UTC().Format("2006-01-02")

	s.mu.RLock()
	defer s.mu.RUnlock()

	out := make(map[string]map[string]usageCounters)
	for day, byEp := range s.days {
		// ISO date keys compare lexicographically in chronological order.
		if day < first || day >= last {
			continue
		}
		cp := make(map[string]usageCounters, len(byEp))
		for ep, c := range byEp {
			if c == nil {
				continue
			}
			cp[ep] = *sanitizeUsageCounters(*c)
		}
		if len(cp) > 0 {
			out[day] = cp
		}
	}
	return out
}

// hasDay reports whether the store has any rolled-up data for the given UTC
// day. Used for completeness notes.
func (s *usageRollupStore) hasDay(day time.Time) bool {
	if s == nil {
		return false
	}
	key := day.UTC().Format("2006-01-02")
	s.mu.RLock()
	defer s.mu.RUnlock()
	return len(s.days[key]) > 0
}
