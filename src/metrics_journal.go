package main

import (
	"bufio"
	"encoding/json"
	"os"
	"time"
)

// journalLine is the on-disk form of one attemptTick: a single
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
type journalLine struct {
	Start     time.Time            `json:"start"`
	Attempts  map[labelKey]int64   `json:"attempts,omitempty"`
	Failures  map[labelKey]int64   `json:"failures,omitempty"`
	LatencyNS map[labelKey]int64   `json:"latency_ns,omitempty"`
	Tokens    map[labelKey]int64   `json:"tokens,omitempty"`
	Active    map[labelKey]int64   `json:"active_ticks,omitempty"`
	Hist      map[labelKey][]int64 `json:"hist,omitempty"`
	Endpoints map[labelKey]string  `json:"endpoints,omitempty"`
}

// journalMinute returns a tick's position on the minute grid the ring
// is built on. The ticker advances the ring exactly on minute
// boundaries, so a tick's identity is its minute, not its slot: the
// slot is derived, which is what makes a journal written by one
// process loadable by another (or by the same process after a
// restart) without any handshake about ring positions.
func journalMinute(t time.Time) int64 {
	return t.Unix() / 60
}

// journalSlot maps a minute onto the ring slot that holds it. The
// ring advances +1 modulo dashboardRingLen per minute, so consecutive
// minutes occupy consecutive slots and a minute's slot is a pure
// function of the minute itself.
func journalSlot(minute int64) int {
	return int(minute % dashboardRingLen)
}

func (l journalLine) attemptTick() *attemptTick {
	return attemptTickForJSON(l)
}

// appendDashboardJournal appends one completed tick to the journal.
//
// The file is opened, written and closed on every append rather than
// held open: the daily prune rewrites the journal by writing a
// filtered copy and renaming it over the original, and a long-lived
// handle would keep appending to the old inode after that rename,
// silently discarding every subsequent minute. Reopening per append
// makes the prune's rename safe, at the cost of one open per minute.
//
// A crash between open and write loses at most the line being
// written; a crash mid-write leaves a torn final line, which the
// replay skips. Neither loses data the ring had already acknowledged.
func appendDashboardJournal(path string, t *attemptTick) error {
	if t == nil {
		return nil
	}
	line, err := json.Marshal(t.journalLine())
	if err != nil {
		return err
	}
	line = append(line, '\n')
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0644)
	if err != nil {
		return err
	}
	defer f.Close()
	_, err = f.Write(line)
	return err
}

// replayDashboardJournal reads the journal and returns one line per
// minute, dropping lines the current ring cannot hold: minutes older
// than the retention window (their slots have been reused by newer
// ticks, so restoring them would corrupt the window sums) and minutes
// in the future (a clock jump, not data). A line that fails to parse
// is skipped rather than fatal: a torn final line is the expected
// crash artifact, and one bad minute must not cost the other 43,200.
//
// Duplicate minutes (two processes writing, or a restart that
// re-appended a minute) resolve last-wins, matching the ring's own
// semantics: the later observation of the same minute is the more
// complete one.
// scanDashboardJournalLines streams the journal one line at a time and calls
// fn for each parseable line whose minute falls inside the retention window.
// A torn final line is skipped rather than fatal: it is the expected crash
// artifact, and one bad minute must not cost the other 43,200. The file is
// opened, scanned and closed here; the callback must not retain the
// journalLine maps beyond the call unless it copies them.
//
// Streaming (instead of first decoding every line into a map) keeps journal
// restore's peak heap proportional to one line plus the retained ring, not to
// the whole on-disk journal: a 14 MB journal no longer materializes a second
// full copy of itself as journalLine maps during startup.
func scanDashboardJournalLines(path string, nowMinute int64, fn func(minute int64, line journalLine)) (int, error) {
	scanned := 0
	err := scanDashboardJournalLinesRaw(path, nowMinute, func(minute int64, raw []byte) {
		var line journalLine
		if err := json.Unmarshal(raw, &line); err != nil {
			return
		}
		scanned++
		fn(minute, line)
	})
	return scanned, err
}

// scanDashboardJournalLinesRaw streams the journal one line at a time and
// calls fn for each parseable, in-window line, passing the raw JSON bytes
// (without the trailing newline). It exists so prune can retain original line
// bytes without decoding the whole journal into journalLine maps.
func scanDashboardJournalLinesRaw(path string, nowMinute int64, fn func(minute int64, raw []byte)) error {
	return scanDashboardJournalLinesRawRange(path, nowMinute, nowMinute-dashboardRingLen, fn)
}

// scanDashboardJournalLinesRawRange is scanDashboardJournalLinesRaw restricted
// to minutes in (startMinute, nowMinute]. Prune uses it to stop feeding lines
// older than the retention window: the journal is append-only, so a line is
// either inside the window or permanently stale, and once the scanner passes
// the oldest retained minute there is nothing new to emit.
func scanDashboardJournalLinesRawRange(path string, nowMinute, startMinute int64, fn func(minute int64, raw []byte)) error {
	f, err := os.Open(path)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	sc := bufio.NewScanner(f)
	// A line is one tick: a few KB at the most, but a hist with many
	// endpoints can exceed the 64KB default scanner limit, so raise the
	// cap rather than fail a journal that grew a busy minute.
	sc.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	for sc.Scan() {
		raw := sc.Bytes()
		var probe struct {
			Start time.Time `json:"start"`
		}
		if err := json.Unmarshal(raw, &probe); err != nil {
			continue
		}
		minute := journalMinute(probe.Start)
		if minute > nowMinute {
			continue
		}
		if minute <= startMinute {
			// The journal is append-only and lines are chronological, so
			// everything left is outside the retention window; there is no
			// need to keep scanning.
			return nil
		}
		fn(minute, raw)
	}
	return sc.Err()
}

func replayDashboardJournal(path string, nowMinute int64) (map[int64]journalLine, error) {
	if _, err := os.Stat(path); os.IsNotExist(err) {
		return nil, nil
	}
	out := make(map[int64]journalLine)
	_, err := scanDashboardJournalLines(path, nowMinute, func(minute int64, line journalLine) {
		out[minute] = line
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// pruneDashboardJournal rewrites the journal keeping only the minutes
// the retention window covers, and returns how many ticks were kept.
// It writes a filtered copy next to the original and renames it into
// place, so a crash mid-prune leaves either the old or the new file,
// never a half-written one. The daemon appends by reopening the file
// each minute, so the rename is safe: its next append lands in the
// pruned file.
func pruneDashboardJournal(path string) (int, error) {
	nowMinute := journalMinute(time.Now())
	startMinute := nowMinute - dashboardRingLen
	// One pass over the window, writing each retained line straight to the
	// output as it is scanned: no map of lines, no second copy of the journal
	// in the heap. The journal is a chronology (append-only, oldest first), so
	// the scan order IS the output order; the buffer is just the tmp file.
	//
	// The scanner still must read the whole file once (lines are append-only
	// and older lines precede the window), but it decodes only the start field
	// of each line and holds one line at a time, so peak heap is one line plus
	// the OS page cache, not a full in-memory copy of the journal.
	tmp := path + ".tmp"
	out, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return 0, err
	}
	kept := 0
	scanErr := scanDashboardJournalLinesRawRange(path, nowMinute, startMinute, func(minute int64, raw []byte) {
		if _, werr := out.Write(raw); werr != nil {
			return
		}
		if _, werr := out.Write([]byte{'\n'}); werr != nil {
			return
		}
		kept++
	})
	closeErr := out.Close()
	if scanErr != nil {
		os.Remove(tmp)
		return 0, scanErr
	}
	if closeErr != nil {
		os.Remove(tmp)
		return 0, closeErr
	}
	if kept == 0 {
		// Nothing within the window: remove the file so a gateway that
		// has never served a request (or has been down longer than the
		// window) leaves no stale journal behind.
		os.Remove(tmp)
		if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
			return 0, err
		}
		return 0, nil
	}
	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return 0, err
	}
	return kept, nil
}
