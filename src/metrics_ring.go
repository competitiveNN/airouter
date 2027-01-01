package main

import (
	"log"
	"strings"
	"sync"
	"time"
)

// tickRow stores per-endpoint data for one minute tick in the attempt ring.
// The index map[labelKey]int32 is built once a tick outgrows tickIndexFrom,
// providing O(1) lookup; otherwise linear scan is used.
type tickRow struct {
	key       labelKey
	endpoint  string
	attempts  int32
	failures  int32
	latencyNS int64
	tokens    int64
	hist      [attemptHistSlots]uint32
}

// attemptTick is one minute's worth of per-endpoint attempt telemetry. It is
// the unit the attempt ring stores; the dashboard sums a range of ticks to
// answer its time-windowed questions.
//
// Each row is allocated rather than seven maps per tick, reducing per-tick
// memory from ~3.6 KB to ~1.3 KB. A labelKey→row index is built lazily when
// the tick has more than tickIndexFrom entries, keeping lookup fast.
//
// activeSeconds counts the ticks within the window in which the endpoint was
// actually reached. It exists because the dashboard's speed leaderboard is
// tokens per SECOND, and "second" is not the window: an endpoint that served
// 500 tokens in a minute of a 7d window, then went quiet for the other six
// days, is not a 0.000001 tok/s endpoint — it is a 8.3 tok/s endpoint that
// happened to be idle. Dividing by the window would rank every quiet endpoint
// near zero and bury the genuinely fast ones, which is the opposite of what
// a "fastest" leaderboard should do. The denominator is the time the endpoint
// was actually busy, which is what the operator wants to compare.
//
// hist holds the per-endpoint attempt latency histogram for this tick. It is
// the ring's local copy of the cumulative attemptHistByEnd buckets, kept
// separately so the dashboard can answer "what was the p95 latency of this
// endpoint over the last N hours" without reading the cumulative maps (which
// are keyed by labelKey and would require a reverse lookup to render).
// The bucket boundaries are attemptLatencyBounds; the last slot is +Inf.
// The inline [attemptHistSlots]uint32 array avoids per-row slice allocation.
type attemptTick struct {
	rows  []tickRow
	index map[labelKey]int32 // built once len(rows) >= tickIndexFrom; read-only after build
	start time.Time
}

// tickIndexFrom is the number of distinct endpoints after which we build the
// labelKey → row index for O(1) lookup instead of linear scan. The live
// journal averages ~5 endpoints per tick, and a linear scan of that handful is
// cheaper than a map allocation per minute; the index only matters for a
// pathological tick with dozens of churned endpoints.
const tickIndexFrom = 16

// newAttemptTick allocates a tick with zero maps. Row data is added lazily
// as observations arrive.
func newAttemptTick() *attemptTick {
	return &attemptTick{
		rows:  []tickRow{},
		start: time.Time{},
	}
}

// attemptTickForLocked returns the tick at the ring's current write position,
// creating it if this is the first observation in it. Caller must hold m.mu.
func (m *Metrics) attemptTickForLocked() *attemptTick {
	t := m.attemptRing[m.attemptRingNow]
	if t == nil {
		t = newAttemptTick()
		// The tick belongs to the minute it was created in, aligned to
		// the minute boundary the ticker advances on: the journal slots
		// a tick by its minute, so a lazily created tick must carry the
		// boundary, not the instant of its first write.
		t.start = time.Now().Truncate(time.Minute)
		m.attemptRing[m.attemptRingNow] = t
	}
	return t
}

// rowForKey returns the index of the row with the given key, creating one if
// needed. If the tick's row count has exceeded tickIndexFrom, the index map
// is built (or updated) to provide O(1) lookup. Linear scan is used below
// that threshold.
func (t *attemptTick) rowForKey(key labelKey, endpoint string) int {
	// Fast path: index already built.
	if t.index != nil {
		if idx, ok := t.index[key]; ok {
			return int(idx)
		}
	} else {
		// Linear scan while the tick is small.
		for i := range t.rows {
			if t.rows[i].key == key {
				return i
			}
		}
	}
	// Not found: append a new row.
	idx := len(t.rows)
	t.rows = append(t.rows, tickRow{
		key:      labelKey(internString(string(key))),
		endpoint: internString(endpoint),
		hist:     [attemptHistSlots]uint32{},
	})
	// Once the tick outgrows the linear-scan threshold, build the index once.
	// Rows are append-only, so the index never goes stale; subsequent new keys
	// are added to it incrementally.
	if t.index == nil && len(t.rows) >= tickIndexFrom {
		t.index = make(map[labelKey]int32, len(t.rows)+1)
		for i := range t.rows {
			t.index[t.rows[i].key] = int32(i)
		}
	} else if t.index != nil {
		t.index[key] = int32(idx)
	}
	return idx
}

// ensureRowExists ensures a row for the given key/endpoint exists and returns
// its index, creating one if needed. It also maintains the index if the tick
// has exceeded tickIndexFrom.
func (t *attemptTick) ensureRowExists(key labelKey, endpoint string) int {
	return t.rowForKey(key, endpoint)
}

// Record attempts, failures, latency, endpoints, and histogram for one
// observation. The key and endpoint are passed separately because the ring's
// maps are keyed on the raw endpoint string (the same value the dashboard
// renders). They are identical here by construction — see boundedAttemptKeyLocked.
func (m *Metrics) recordRingAttemptLocked(key labelKey, endpoint string, ns int64, ok bool, histIdx int) {
	if m.usageAnalyticsDisabled {
		return
	}
	t := m.attemptTickForLocked()
	idx := t.ensureRowExists(key, endpoint)
	row := &t.rows[idx]
	row.attempts++
	if !ok {
		row.failures++
	}
	row.latencyNS += ns
	// Record histogram bucket.
	if histIdx >= 0 && histIdx < attemptHistSlots {
		row.hist[histIdx]++
	} else {
		row.hist[attemptHistSlots-1]++
	}
}

// advanceRingTickLocked moves the ring forward by one minute, resetting the
// new current tick. Caller must hold m.mu.
//
// Before advancing, the completed tick is finalized: its rows backing array
// is compacted to an exact-length slice (freeing append-growth capacity) and
// its lazy index is released (no longer needed once the tick is closed and
// aggregation iterates rows). Journal serialization and usage rollup still
// read the tick's rows after unlock, so rows itself is never nilled.
func (m *Metrics) advanceRingTickLocked() {
	old := m.attemptRing[m.attemptRingNow]
	if old != nil {
		if cap(old.rows) > len(old.rows) {
			compacted := make([]tickRow, len(old.rows))
			copy(compacted, old.rows)
			old.rows = compacted
		}
		old.index = nil
	}
	m.attemptRingNow = (m.attemptRingNow + 1) % dashboardRingLen
	m.attemptRing[m.attemptRingNow] = nil
	m.attemptRingStarted = true
}

// restoreDashboardJournalLocked replays the journal into the ring.
// Caller must hold m.mu.
func (m *Metrics) restoreDashboardJournalLocked(path string) (int, error) {
	nowMinute := journalMinute(time.Now())
	// Clear every slot first so stale entries from a previous process
	// (or from a journal that no longer covers a given minute) cannot
	// leak into the restored window and be reported as recent data.
	for i := range m.attemptRing {
		m.attemptRing[i] = nil
	}
	// Stream the journal straight into ring slots instead of first decoding
	// every line into a map[int64]journalLine. Within the retention window a
	// minute maps to a unique slot, so a duplicate minute (two writers, or a
	// restart that re-appended a minute) simply overwrites the same slot —
	// last-wins, matching the old map semantics. The ring itself is therefore
	// the dedup set; no second full-size map of decoded lines is retained.
	restored, err := scanDashboardJournalLines(path, nowMinute, func(minute int64, line journalLine) {
		slot := journalSlot(minute)
		if slot < 0 || slot >= dashboardRingLen {
			return
		}
		tick := line.attemptTick()
		// Compact the restored tick's rows to exact length so append-growth
		// capacity is not retained for the lifetime of the ring slot.
		if cap(tick.rows) > len(tick.rows) {
			compacted := make([]tickRow, len(tick.rows))
			copy(compacted, tick.rows)
			tick.rows = compacted
		}
		tick.index = nil
		m.attemptRing[slot] = tick
	})
	if err != nil {
		return restored, err
	}
	m.attemptRingNow = journalSlot(nowMinute)
	// Fold the restored journal into the durable daily rollup, overwriting
	// exactly the days the journal retains (the last dashboardRingLen minutes).
	// Collect the unique ticks the ring now holds (one per occupied slot), so
	// a duplicated journal minute is folded once, not twice.
	if m.usageRollup != nil {
		restoredTicks := make([]*attemptTick, 0, restored)
		for _, t := range m.attemptRing {
			if t != nil {
				restoredTicks = append(restoredTicks, t)
			}
		}
		if len(restoredTicks) > 0 {
			m.usageRollup.replaceDaysFromTicks(restoredTicks)
		}
	}
	return restored, nil
}

// internMaxStrings is the process-wide high-water mark for the string dedup
// cache: a generous multiple of the default label cap, far above the distinct
// endpoints a live ring holds, while still a hard ceiling on retention. The
// configurable labelsCap bounds the cumulative maps; this bounds the intern
// side-channel, which otherwise retained every endpoint/label ever seen across
// config hot-reload and journal restore for the life of the process.
const (
	internMaxStrings = defaultMaxLabelValues * 8 // 4096 at the default cap
	internEvictBatch = 256
)

// stringInterner deduplicates equal strings so the 7-day attempt ring shares
// one backing array per distinct value instead of one per tick row.
//
// It is a bounded FIFO, not an insert-only map: on a miss at capacity the
// oldest admitted entries are dropped in a batch. Eviction is safe because the
// cache owns only the canonical string object — ring rows and cumulative
// counters already holding that string keep their own reference, Go string
// equality and map keys are content-based (never object identity), and a later
// lookup for an evicted value simply re-interns it. The lock is taken only on
// the new-row path (rowForKey / journal restore), never per recorded attempt.
type stringInterner struct {
	mu    sync.Mutex
	items map[string]string
	order []string // FIFO admission order; order[0] is the oldest entry
	cap   int
	batch int
}

func newStringInterner(cap, batch int) *stringInterner {
	if cap <= 0 {
		cap = internMaxStrings
	}
	if batch <= 0 {
		batch = internEvictBatch
	}
	if batch > cap {
		batch = cap
	}
	return &stringInterner{
		items: make(map[string]string, cap),
		order: make([]string, 0, cap),
		cap:   cap,
		batch: batch,
	}
}

// intern returns the canonical copy of s, inserting it on first sight.
func (c *stringInterner) intern(s string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	if v, ok := c.items[s]; ok {
		return v
	}
	if len(c.items) >= c.cap {
		c.evictOldestLocked(c.batch)
	}
	c.items[s] = s
	c.order = append(c.order, s)
	return s
}

// len reports the current number of interned entries.
func (c *stringInterner) len() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return len(c.items)
}

// evictOldestLocked drops the n oldest admitted entries (FIFO). Caller holds
// c.mu. The surviving order prefix is copied into a fresh backing array so the
// evicted string headers are not retained by the slice's spare capacity.
func (c *stringInterner) evictOldestLocked(n int) {
	if n <= 0 || len(c.order) == 0 {
		return
	}
	if n > len(c.order) {
		n = len(c.order)
	}
	for _, k := range c.order[:n] {
		delete(c.items, k)
	}
	rest := c.order[n:]
	compacted := make([]string, len(rest), c.cap)
	copy(compacted, rest)
	c.order = compacted
}

// defaultInterner is the process-wide dedup cache shared by all ring ticks.
var defaultInterner = newStringInterner(internMaxStrings, internEvictBatch)

// internString is the package entry point used on the ring new-row and
// journal-restore paths.
func internString(s string) string {
	return defaultInterner.intern(s)
}

// clone returns a deep copy of a tick suitable for aggregation outside the
// metrics lock. The current ring tick is mutated in place by every recorded
// attempt, so the dashboard must never iterate it after releasing the lock;
// completed ticks are immutable, but cloning the current one is the only way
// to include the still-filling minute in the window without a race.
func (t *attemptTick) clone() *attemptTick {
	if t == nil {
		return nil
	}
	c := &attemptTick{
		rows:  make([]tickRow, len(t.rows)),
		start: t.start,
	}
	copy(c.rows, t.rows)
	return c
}

// cloneInt64Map is no longer used for the ring; kept for backward compatibility.
func cloneInt64Map(src map[labelKey]int64) map[labelKey]int64 {
	if src == nil {
		return nil
	}
	dst := make(map[labelKey]int64, len(src))
	for k, v := range src {
		dst[k] = v
	}
	return dst
}

// attemptTickForJSON is used by the journal marshal/unmarshal to convert
// between the old map-based representation and the new row-based one.
// It is NOT used in the hot path; it only exists so existing journal files
// can still be restored.
func attemptTickForJSON(jl journalLine) *attemptTick {
	t := &attemptTick{
		rows:  []tickRow{},
		start: jl.Start,
	}
	// We need to rebuild rows from the seven maps. Iterate each map and
	// create/merge rows. This is only called during journal restore, not
	// on the request path, so performance is not critical.
	keys := map[labelKey]struct{}{}
	for m := range jl.Attempts {
		keys[m] = struct{}{}
	}
	for m := range jl.Failures {
		keys[m] = struct{}{}
	}
	for m := range jl.LatencyNS {
		keys[m] = struct{}{}
	}
	for m := range jl.Tokens {
		keys[m] = struct{}{}
	}
	for m := range jl.Active {
		keys[m] = struct{}{}
	}
	for m := range jl.Hist {
		keys[m] = struct{}{}
	}
	for m := range jl.Endpoints {
		keys[m] = struct{}{}
	}
	for k := range keys {
		ep := jl.Endpoints[k]
		if ep == "" {
			ep = string(k)
		}
		// Find or create row for this key.
		idx := -1
		for i, row := range t.rows {
			if row.key == k {
				idx = i
				break
			}
		}
		if idx == -1 {
			idx = len(t.rows)
			t.rows = append(t.rows, tickRow{})
		}
		row := &t.rows[idx]
		row.key = labelKey(internString(string(k)))
		row.endpoint = internString(ep)
		row.attempts = int32(jl.Attempts[k])
		row.failures = int32(jl.Failures[k])
		row.latencyNS = jl.LatencyNS[k]
		row.tokens = jl.Tokens[k]
		// histogram: on-disk buckets are int64 counts; the in-memory ring
		// stores them as uint32 (a single minute's per-endpoint bucket count
		// cannot overflow uint32), halving the inline array footprint.
		h := jl.Hist[k]
		if h != nil && len(h) == attemptHistSlots {
			for i, v := range h {
				row.hist[i] = uint32(v)
			}
		}
	}
	t.index = nil // index not meaningful for restored data
	return t
}

// journalLine returns the on-disk form of one attemptTick: a single
// minute's per-endpoint telemetry, one JSON object per line in the
// dashboard's append-only journal.
//
// The maps keep their labelKey key type: labelKey's underlying type
// is a string, which is exactly what encoding/json requires of a map
// key, so the ring's maps marshal and unmarshal without conversion —
// and therefore without a second place where the key type could be
// mistranslated.
//
// Fields are omitempty so a quiet minute (the common case: most
// minutes most endpoints are idle) serializes to a nearly empty line
// instead of seven empty maps.
func (t *attemptTick) journalLine() journalLine {
	// Build the seven maps from rows. If no rows, maps are nil (omitted).
	line := journalLine{
		Start:     t.start,
		Attempts:  make(map[labelKey]int64),
		Failures:  make(map[labelKey]int64),
		LatencyNS: make(map[labelKey]int64),
		Tokens:    make(map[labelKey]int64),
		Active:    make(map[labelKey]int64),
		Hist:      make(map[labelKey][]int64),
		Endpoints: make(map[labelKey]string),
	}
	for _, row := range t.rows {
		line.Attempts[row.key] = int64(row.attempts)
		line.Failures[row.key] = int64(row.failures)
		line.LatencyNS[row.key] = row.latencyNS
		line.Tokens[row.key] = row.tokens
		line.Active[row.key] = 1
		line.Endpoints[row.key] = row.endpoint
		// histogram: widen the compact uint32 ring buckets to the on-disk
		// int64 journal representation.
		h := make([]int64, attemptHistSlots)
		for i, v := range row.hist {
			h[i] = int64(v)
		}
		line.Hist[row.key] = h
	}
	return line
}

// On-disk journal format is unchanged: journalLine still uses seven maps.
// The attemptTickForJSON helper converts old-format lines to the new row
// representation for restore; new ticks are written via journalLine() which
// still uses maps for compatibility.
// StartDashboardTelemetry starts the background goroutine that advances
// the attempt ring once a minute and appends each completed tick to
// the dashboard journal at journalPath (empty disables persistence).
// It is idempotent: calling it twice does not start a second ticker.
// The returned function stops it.
func (m *Metrics) StartDashboardTelemetry(journalPath string) func() {
	m.mu.Lock()
	if m.attemptRingStarted {
		m.mu.Unlock()
		return func() {}
	}
	if m.usageAnalyticsDisabled {
		// Release the ring allocation; analytics stays disabled for process life.
		m.attemptRing = nil
		m.usageRollup = nil
		m.mu.Unlock()
		return func() {}
	}
	m.attemptRingStarted = true
	if journalPath != "" {
		if restored, err := m.restoreDashboardJournalLocked(journalPath); err != nil {
			log.Printf("[dashboard] journal restore failed: %v", err)
		} else if restored > 0 {
			log.Printf("[dashboard] journal restored %d ticks from %s", restored, journalPath)
		}
		if kept, err := pruneDashboardJournal(journalPath); err != nil {
			log.Printf("[dashboard] journal prune failed: %v", err)
		} else if kept == 0 {
			log.Printf("[dashboard] journal %s holds nothing within the retention window", journalPath)
		}
	}
	m.mu.Unlock()

	if m.usageRollup != nil {
		if err := m.usageRollup.save(); err != nil {
			log.Printf("[dashboard] usage rollup save after restore failed: %v", err)
		}
	}

	stop := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		now := time.Now()
		next := now.Add(dashboardTickSeconds * time.Second)
		next = time.Date(next.Year(), next.Month(), next.Day(), next.Hour(), next.Minute(), 0, 0, next.Location())
		select {
		case <-stop:
			return
		case <-time.After(time.Until(next)):
		}
		ticker := time.NewTicker(dashboardTickSeconds * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-stop:
				return
			case <-ticker.C:
				m.mu.Lock()
				completed := m.attemptRing[m.attemptRingNow]
				m.advanceRingTickLocked()
				m.mu.Unlock()
				if completed != nil {
					if journalPath != "" {
						if err := appendDashboardJournal(journalPath, completed); err != nil {
							log.Printf("[dashboard] journal append: %v", err)
						}
					}
					if m.usageRollup != nil {
						m.usageRollup.foldTick(completed)
						if err := m.usageRollup.save(); err != nil {
							log.Printf("[dashboard] usage rollup save: %v", err)
						}
					}
				}
			}
		}
	}()
	return func() {
		close(stop)
		wg.Wait()
		if m.usageRollup != nil {
			if err := m.usageRollup.save(); err != nil {
				log.Printf("[dashboard] usage rollup save final failed: %v", err)
			}
		}
	}
}

// RecordDashboardTokens records completion tokens for an endpoint in the current tick.
func (m *Metrics) RecordDashboardTokens(endpoint string, tokens int64) {
	if endpoint == "" || tokens <= 0 {
		return
	}
	m.mu.Lock()
	if m.usageAnalyticsDisabled {
		m.mu.Unlock()
		return
	}
	defer m.mu.Unlock()
	t := m.attemptTickForLocked()
	if strings.ContainsAny(endpoint, "\\\"\n") || len("endpoint")+len(endpoint)+3 > 160 {
		key := singleLabelKey("endpoint", endpoint)
		idx := t.ensureRowExists(key, endpoint)
		t.rows[idx].tokens += tokens
		if t.rows[idx].endpoint == "" {
			t.rows[idx].endpoint = endpoint
		}
		return
	}
	var buf [160]byte
	n := copy(buf[:], "endpoint")
	buf[n] = '='
	n++
	buf[n] = '"'
	n++
	n += copy(buf[n:], endpoint)
	buf[n] = '"'
	n++
	k := labelKey(buf[:n])
	idx := t.ensureRowExists(k, endpoint)
	t.rows[idx].tokens += tokens
	if t.rows[idx].endpoint == "" {
		t.rows[idx].endpoint = endpoint
	}
}

// endpointForKey returns the raw endpoint string for the given key, or "".
func (t *attemptTick) endpointForKey(k labelKey) string {
	for _, row := range t.rows {
		if row.key == k {
			return row.endpoint
		}
	}
	return ""
}
