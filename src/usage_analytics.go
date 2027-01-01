package main

import (
	"fmt"
	"sort"
	"strings"
	"time"
)

// Usage analytics: daily / weekly / monthly reporting for the Command Code
// proxy providers, rendered by the dashboard's Usage Analytics tab.
//
// The data comes from two sources that are kept disjoint to avoid double
// counting:
//
//   - The live minute ring (Metrics.attemptRing) answers intraday questions:
//     the last 24 hours of hourly buckets and the current, still-filling day.
//   - The durable daily rollup (usageRollupStore) answers completed days beyond
//     the ring's ~7-day retention, which is what makes a monthly report real.
//
// When rollups are disabled the query degrades to ring-only data and says so in
// the Validation notes rather than silently presenting an incomplete month as
// complete.

// UsagePeriod is the reporting granularity/window.
type UsagePeriod string

const (
	UsagePeriodDaily   UsagePeriod = "daily"
	UsagePeriodWeekly  UsagePeriod = "weekly"
	UsagePeriodMonthly UsagePeriod = "monthly"
)

// UsageTrendPoint is one bucket (an hour for daily, a day for weekly/monthly) of
// the trend chart.
type UsageTrendPoint struct {
	Label       string    `json:"label"`
	Start       time.Time `json:"start"`
	Requests    int64     `json:"requests"`
	Failures    int64     `json:"failures"`
	Tokens      int64     `json:"tokens"`
	SuccessRate float64   `json:"success_rate"`
}

// UsageEndpointRow is one endpoint's usage over the period.
type UsageEndpointRow struct {
	Endpoint     string  `json:"endpoint"`
	Provider     string  `json:"provider"`
	Model        string  `json:"model"`
	Requests     int64   `json:"requests"`
	Failures     int64   `json:"failures"`
	Tokens       int64   `json:"tokens"`
	SuccessRate  float64 `json:"success_rate"`
	AvgLatencyMS float64 `json:"avg_latency_ms"`
}

// UsageSummary is the headline totals for the period.
type UsageSummary struct {
	Requests        int64   `json:"requests"`
	Failures        int64   `json:"failures"`
	Tokens          int64   `json:"tokens"`
	SuccessRate     float64 `json:"success_rate"`
	AvgLatencyMS    float64 `json:"avg_latency_ms"`
	ActiveEndpoints int     `json:"active_endpoints"`
}

// UsageAnalytics is the complete payload for /admin/dashboard/usage.
type UsageAnalytics struct {
	Period        UsagePeriod        `json:"period"`
	Provider      string             `json:"provider"`
	Providers     []string           `json:"providers"`
	Generated     time.Time          `json:"generated"`
	RangeStart    time.Time          `json:"range_start"`
	RangeEnd      time.Time          `json:"range_end"`
	Summary       UsageSummary       `json:"summary"`
	Trend         []UsageTrendPoint  `json:"trend"`
	Endpoints     []UsageEndpointRow `json:"endpoints"`
	RollupEnabled bool               `json:"rollup_enabled"`
	// Validation carries data-quality and coverage notes for the operator:
	// whether rollups are enabled, the retention in effect, and any clamping
	// applied to inconsistent data. It is never empty for a weekly/monthly
	// report so the UI can show WHY an older range may be sparse.
	Validation []string `json:"validation"`
}

// UsagePeriodFor parses and validates a period query parameter. An empty value
// defaults to daily (the dashboard's initial view); an unrecognised non-empty
// value is an error rather than a silent substitution, matching
// dashboardWindowFor's contract.
func UsagePeriodFor(raw string) (UsagePeriod, error) {
	p := UsagePeriod(strings.ToLower(strings.TrimSpace(raw)))
	switch p {
	case "":
		return UsagePeriodDaily, nil
	case UsagePeriodDaily, UsagePeriodWeekly, UsagePeriodMonthly:
		return p, nil
	default:
		return "", fmt.Errorf("invalid period %q: want daily, weekly, or monthly", raw)
	}
}

// validateUsageProvider sanitises the provider filter. "" or "all" means no
// filter (every provider). Otherwise only a short lowercase provider slug is
// accepted; anything else is rejected so the parameter cannot be used as an
// injection vector or an unbounded substring scan. The filter is a prefix
// match, so "commandcode" also selects the key-group siblings commandcode2,
// commandcode3, ...
func validateUsageProvider(raw string) (string, error) {
	p := strings.ToLower(strings.TrimSpace(raw))
	if p == "" || p == "all" {
		return "", nil
	}
	if len(p) > 32 {
		return "", fmt.Errorf("provider filter too long (max 32 chars)")
	}
	for _, r := range p {
		switch {
		case r >= 'a' && r <= 'z':
		case r >= '0' && r <= '9':
		case r == '_' || r == '-':
		default:
			return "", fmt.Errorf("invalid provider filter %q: only letters, digits, '_' and '-' are allowed", raw)
		}
	}
	return p, nil
}

// usageProviderMatches reports whether an endpoint key belongs to the filter.
// An empty filter matches every provider. The match is exact-or-prefix so the
// multi-key group (commandcode, commandcode2, ...) is selected by its base name.
func usageProviderMatches(endpoint, filter string) bool {
	if filter == "" {
		return true
	}
	prov, _ := splitModelKey(endpoint)
	prov = strings.ToLower(prov)
	return prov == filter || strings.HasPrefix(prov, filter)
}

// usageWindowTicks returns how many minute ticks the ring snapshot should
// cover for a period. The ring itself is capped at dashboardRingLen; the
// returned value is the desired count before that cap.
func usageWindowTicks(p UsagePeriod) int {
	switch p {
	case UsagePeriodWeekly:
		return 7 * 24 * 60
	case UsagePeriodMonthly:
		return 30 * 24 * 60
	default:
		return 24 * 60
	}
}

// snapshotUsageTicks copies up to n ticks from the ring, cloning the still-filling
// current tick and sharing the immutable completed ticks. It mirrors
// DashboardQuery's locking discipline: the lock is held only for the pointer
// capture and the current-tick clone; aggregation runs after release.
func (m *Metrics) snapshotUsageTicks(n int) []*attemptTick {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.usageAnalyticsDisabled || m.attemptRing == nil {
		return nil
	}
	now := m.attemptRingNow
	if n > dashboardRingLen {
		n = dashboardRingLen
	}
	if n <= 0 {
		n = 1
	}
	out := make([]*attemptTick, 0, n)
	for i := 0; i < n; i++ {
		idx := (now - i + dashboardRingLen) % dashboardRingLen
		t := m.attemptRing[idx]
		if t == nil {
			continue
		}
		if i == 0 {
			t = t.clone()
		}
		out = append(out, t)
	}
	return out
}

// tickEndpointKeys returns the union of endpoint label keys present in any of
// a tick's metric maps. Iterating only attempts would miss a tokens-only key
// if a token count were ever recorded without a matching attempt.
func tickEndpointKeys(t *attemptTick) []labelKey {
	seen := make(map[labelKey]struct{})
	for _, row := range t.rows {
		seen[row.key] = struct{}{}
	}
	keys := make([]labelKey, 0, len(seen))
	for k := range seen {
		keys = append(keys, k)
	}
	return keys
}

func tickCounters(t *attemptTick, k labelKey) usageCounters {
	return usageCounters{
		Attempts:    t.rowAttempts(k),
		Failures:    t.rowFailures(k),
		Tokens:      t.rowTokens(k),
		LatencyNS:   t.rowLatencyNS(k),
		ActiveTicks: t.rowActiveTicks(k),
	}
}

// rowAttempts returns the attempts count for the given key from the tick's rows.
func (t *attemptTick) rowAttempts(k labelKey) int64 {
	for _, row := range t.rows {
		if row.key == k {
			return int64(row.attempts)
		}
	}
	return 0
}

// rowFailures returns the failures count for the given key from the tick's rows.
func (t *attemptTick) rowFailures(k labelKey) int64 {
	for _, row := range t.rows {
		if row.key == k {
			return int64(row.failures)
		}
	}
	return 0
}

// rowTokens returns the tokens count for the given key from the tick's rows.
func (t *attemptTick) rowTokens(k labelKey) int64 {
	for _, row := range t.rows {
		if row.key == k {
			return row.tokens
		}
	}
	return 0
}

// rowLatencyNS returns the latencyNS count for the given key from the tick's rows.
func (t *attemptTick) rowLatencyNS(k labelKey) int64 {
	for _, row := range t.rows {
		if row.key == k {
			return row.latencyNS
		}
	}
	return 0
}

// rowActiveTicks returns the activeTicks count for the given key from the tick's rows.
func (t *attemptTick) rowActiveTicks(k labelKey) int64 {
	for _, row := range t.rows {
		if row.key == k {
			return 1
		}
	}
	return 0
}

// UsageAnalytics computes the usage report for a period and provider filter.
// now is injected so tests can pin the clock; production passes time.Now().
func (m *Metrics) UsageAnalytics(periodRaw, providerRaw string, now time.Time) (*UsageAnalytics, error) {
	period, err := UsagePeriodFor(periodRaw)
	if err != nil {
		return nil, err
	}
	filter, err := validateUsageProvider(providerRaw)
	if err != nil {
		return nil, err
	}
	if now.IsZero() {
		now = time.Now()
	}
	now = now.UTC()

	m.mu.RLock()
	disabled := m.usageAnalyticsDisabled
	m.mu.RUnlock()

	res := &UsageAnalytics{
		Period:        period,
		Provider:      filter,
		Providers:     []string{},
		Generated:     now,
		Trend:         []UsageTrendPoint{},
		Endpoints:     []UsageEndpointRow{},
		Validation:    []string{},
		RollupEnabled: m.usageRollup != nil && !disabled,
	}
	if disabled {
		res.Validation = append(res.Validation, "Usage analytics are disabled (-disable-usage-analytics); no ring/rollup data is recorded.")
		return res, nil
	}
	providerSet := make(map[string]struct{})
	noteProvider := func(ep string) {
		prov, _ := splitModelKey(ep)
		prov = strings.ToLower(strings.TrimSpace(prov))
		if prov != "" {
			providerSet[prov] = struct{}{}
		}
	}

	// endpoints aggregates per-endpoint counters across every source, so the
	// summary, trend and table are all derived from the same additions and
	// cannot disagree.
	endpoints := make(map[string]*usageCounters)
	summary := usageCounters{}

	// add folds one endpoint's counters for one trend bucket into the trend
	// point, the endpoint map and the summary, after provider filtering and
	// defensive sanitisation.
	add := func(bucketIdx int, ep string, c usageCounters) {
		if !usageProviderMatches(ep, filter) {
			return
		}
		c = *sanitizeUsageCounters(c)

		e := endpoints[ep]
		if e == nil {
			e = &usageCounters{}
			endpoints[ep] = e
		}
		e.Attempts += c.Attempts
		e.Failures += c.Failures
		e.Tokens += c.Tokens
		e.LatencyNS += c.LatencyNS
		e.ActiveTicks += c.ActiveTicks

		summary.Attempts += c.Attempts
		summary.Failures += c.Failures
		summary.Tokens += c.Tokens
		summary.LatencyNS += c.LatencyNS
		summary.ActiveTicks += c.ActiveTicks

		if bucketIdx >= 0 && bucketIdx < len(res.Trend) {
			tr := &res.Trend[bucketIdx]
			tr.Requests += c.Attempts
			tr.Failures += c.Failures
			tr.Tokens += c.Tokens
		}
	}

	ringTicks := m.snapshotUsageTicks(usageWindowTicks(period))

	if period == UsagePeriodDaily {
		// Hourly buckets over the last 24 hours, ring only.
		currentHour := now.Truncate(time.Hour)
		start := currentHour.Add(-23 * time.Hour)
		const bucketCount = 24

		res.RangeStart = start
		res.RangeEnd = now
		res.Trend = make([]UsageTrendPoint, bucketCount)
		indexByStart := make(map[int64]int, bucketCount)
		for i := 0; i < bucketCount; i++ {
			bs := start.Add(time.Duration(i) * time.Hour)
			res.Trend[i] = UsageTrendPoint{Label: bs.Format("15:04"), Start: bs}
			indexByStart[bs.Unix()] = i
		}

		for _, t := range ringTicks {
			if t == nil {
				continue
			}
			hour := t.start.UTC().Truncate(time.Hour)
			if hour.Before(start) || hour.After(currentHour) {
				continue
			}
			idx, ok := indexByStart[hour.Unix()]
			if !ok {
				continue
			}
			for _, k := range tickEndpointKeys(t) {
				ep := t.endpointForKey(k)
				if ep == "" {
					ep = string(k)
				}
				noteProvider(ep)
				add(idx, ep, tickCounters(t, k))
			}
		}

		res.Validation = append(res.Validation, "Last 24 hours, live from the minute ring.")
	} else {
		days := 7
		if period == UsagePeriodMonthly {
			days = 30
		}
		todayMidnight := now.Truncate(24 * time.Hour)
		periodStart := todayMidnight.AddDate(0, 0, -(days - 1))

		res.RangeStart = periodStart
		res.RangeEnd = now
		res.Trend = make([]UsageTrendPoint, days)
		indexByDay := make(map[int64]int, days)
		for i := 0; i < days; i++ {
			ds := periodStart.AddDate(0, 0, i)
			res.Trend[i] = UsageTrendPoint{Label: ds.Format("Jan 2"), Start: ds}
			indexByDay[ds.Unix()] = i
		}
		todayIdx := indexByDay[todayMidnight.Unix()]

		rollup := m.usageRollup
		if rollup != nil {
			// Completed days (before today) come from the durable rollup. The
			// range is [periodStart, todayMidnight), so today is excluded and
			// the live ring owns it — no double count.
			completed := rollup.dayRange(periodStart, todayMidnight)
			for dayStr, byEp := range completed {
				dayStart, perr := time.Parse("2006-01-02", dayStr)
				if perr != nil {
					continue
				}
				idx, ok := indexByDay[dayStart.Unix()]
				if !ok {
					continue
				}
				for ep, c := range byEp {
					noteProvider(ep)
					add(idx, ep, c)
				}
			}

			// Today, live from the ring.
			for _, t := range ringTicks {
				if t == nil || t.start.UTC().Before(todayMidnight) {
					continue
				}
				for _, k := range tickEndpointKeys(t) {
					ep := t.endpointForKey(k)
					if ep == "" {
						ep = string(k)
					}
					noteProvider(ep)
					add(todayIdx, ep, tickCounters(t, k))
				}
			}

			res.Validation = append(res.Validation,
				"Completed days are served from durable daily rollups; today is live from the minute ring.",
				fmt.Sprintf("Daily rollup retention is %d days; the minute ring retains %d days.",
					usageRollupRetentionDays, dashboardRingLen/(24*60)))
		} else {
			// Rollups disabled: fall back to the ring for everything it still
			// holds. Today and any completed day within ring retention are
			// aggregated from ticks; older monthly buckets stay empty and the
			// note says why.
			for _, t := range ringTicks {
				if t == nil {
					continue
				}
				dayStart := t.start.UTC().Truncate(24 * time.Hour)
				idx, ok := indexByDay[dayStart.Unix()]
				if !ok {
					continue
				}
				for _, k := range tickEndpointKeys(t) {
					ep := t.endpointForKey(k)
					if ep == "" {
						ep = string(k)
					}
					noteProvider(ep)
					add(idx, ep, tickCounters(t, k))
				}
			}

			res.Validation = append(res.Validation,
				"Daily rollups are disabled; completed-day history is limited to the "+
					fmt.Sprintf("%d-day in-memory ring.", dashboardRingLen/(24*60)),
				"Enable durable usage rollups for complete weekly/monthly reporting.")
		}
	}

	// Finalise trend success rates.
	for i := range res.Trend {
		tr := &res.Trend[i]
		if tr.Requests > 0 {
			tr.SuccessRate = clampUsageRate(float64(tr.Requests-tr.Failures) / float64(tr.Requests))
		}
	}

	// Build and sort the endpoint breakdown.
	rows := make([]UsageEndpointRow, 0, len(endpoints))
	for ep, c := range endpoints {
		prov, model := splitModelKey(ep)
		row := UsageEndpointRow{
			Endpoint: ep,
			Provider: prov,
			Model:    model,
			Requests: c.Attempts,
			Failures: c.Failures,
			Tokens:   c.Tokens,
		}
		if c.Attempts > 0 {
			row.SuccessRate = clampUsageRate(float64(c.Attempts-c.Failures) / float64(c.Attempts))
			row.AvgLatencyMS = float64(c.LatencyNS) / float64(c.Attempts) / 1e6
		}
		rows = append(rows, row)
	}
	sort.Slice(rows, func(i, j int) bool {
		if rows[i].Requests != rows[j].Requests {
			return rows[i].Requests > rows[j].Requests
		}
		if rows[i].Tokens != rows[j].Tokens {
			return rows[i].Tokens > rows[j].Tokens
		}
		return rows[i].Endpoint < rows[j].Endpoint
	})
	res.Endpoints = rows

	providers := make([]string, 0, len(providerSet))
	for p := range providerSet {
		providers = append(providers, p)
	}
	sort.Strings(providers)
	res.Providers = providers

	res.Summary = UsageSummary{
		Requests:        summary.Attempts,
		Failures:        summary.Failures,
		Tokens:          summary.Tokens,
		ActiveEndpoints: len(endpoints),
	}
	if summary.Attempts > 0 {
		res.Summary.SuccessRate = clampUsageRate(float64(summary.Attempts-summary.Failures) / float64(summary.Attempts))
		res.Summary.AvgLatencyMS = float64(summary.LatencyNS) / float64(summary.Attempts) / 1e6
	}

	return res, nil
}

// clampUsageRate keeps a derived ratio in [0,1]. Sanitisation upstream should
// make this a no-op, but a rate outside that range would render as a nonsense
// percentage, so the boundary is enforced at the presentation edge too.
func clampUsageRate(r float64) float64 {
	if r < 0 {
		return 0
	}
	if r > 1 {
		return 1
	}
	return r
}
