package main

// Command Code protocol support.
//
// This file re-implements commandcode-proxy (originally a single-file
// Node.js reverse proxy) as a native airouter protocol. A provider whose
// endpoint carries `protocol: commandcode` is addressed over Command
// Code's internal /v1/generate API (api.commandcode.ai), which is
// NOT an OpenAI-compatible surface: the gateway must (a) derive a
// deterministic device fingerprint from the API key, (b) register that
// fingerprint and post a lifecycle event before the first generation,
// (c) wrap the OpenAI Chat Completions request in the CC envelope, and
// (d) translate the CC NDJSON event stream back into Chat Completions
// SSE. Everything after that -- the router, the fallback walk, the
// ranking, the dashboard -- keeps speaking the one canonical Chat
// Completions shape.
//
// The wire protocol replicated here was recovered from the official CLI's
// network traffic (command-code@1.96.2). Field names, the envelope key
// order, the header set and the fingerprint derivation are all load-
// bearing: the upstream fingerprinting and retention checks key on them.

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"os"
	"regexp"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"
	"unsafe"
)

// ── protocol version & fixed salts ─────────────────────────────────

// ccProtocolVersion is the wire protocol version this implementation
// speaks. It is pinned to the CLI version whose protocol shape it
// replicates (command-code@1.96.2); it is NOT bumped automatically,
// because a version number that drifts ahead of the shape is a stronger
// fingerprinting signal than a stale one. Command Code retired the
// /alpha routes and gates the CLI on >= 1.96.0.
const ccProtocolVersion = "1.96.2"

const (
	ccGeneratePath    = "/v1/generate"
	ccFingerprintPath = "/v1/fingerprint/record"
	ccLifecyclePath   = "/v1/lifecycle-events"
)

// ccJoinURL composes a Command Code URL without doubling a trailing slash or
// repeating /v1 when an operator already put the API version in the base.
func ccJoinURL(base, path string) string {
	base = strings.TrimRight(base, "/")
	if base == "" {
		return path
	}
	if strings.HasSuffix(base, "/v1") && strings.HasPrefix(path, "/v1/") {
		path = strings.TrimPrefix(path, "/v1")
	}
	return base + path
}

// ccFPSalt is the CLI's fixed device-fingerprint hash salt. The proxy
// hashes the raw signal values with this salt before sending them, so
// only hashes leave the process.
const ccFPSalt = "command-code:device-fingerprint:v1"

// ── configuration knobs ────────────────────────────────────────────
//
// The Node proxy reads these from config.json / env. Here they are env
// only (the airouter provider config carries the URL and key); the
// defaults match the proxy's shipped defaults.

func ccStrEnv(name, def string) string {
	if v := os.Getenv(name); v != "" {
		return v
	}
	return def
}

func ccBoolEnv(name string, def bool) bool {
	v := os.Getenv(name)
	if v == "" {
		return def
	}
	return v == "1" || strings.EqualFold(v, "true")
}

// ccDeviceProjectDir is the faked project directory. It is the source
// of config.workingDir, config.environment's sibling and the
// x-project-slug header (slug = slugify(projectDir)), so all three stay
// self-consistent.
func ccDeviceProjectDir() string {
	return ccStrEnv("CC_DEVICE_PROJECT_DIR", `C:\Users\dev\projects\app`)
}

// ccFingerprintSalt rotates the whole fleet's device identities: one
// value changes which fake device every key derives to.
func ccFingerprintSalt() string {
	return os.Getenv("CC_FINGERPRINT_SALT")
}

func ccCliMode() string        { return ccStrEnv("CC_CLI_MODE", "agent") }
func ccCliSessionMode() string { return ccStrEnv("CC_CLI_SESSION_MODE", "interactive") }
func ccZDR() bool              { return ccBoolEnv("CMD_ZDR", false) }

// ccEmptySystemPlaceholder sends a single space when there is no system
// prompt, so the upstream does not inject its ~7.5K-token default
// prompt (commandcode-proxy issue #17).
func ccEmptySystemPlaceholder() bool { return ccBoolEnv("CC_EMPTY_SYSTEM_PLACEHOLDER", true) }

// ── device profile & fingerprint pools ───────────────────────────

// ccCPU is one entry in the CPU pool. cpuCount reported to the
// upstream is the LOGICAL processor count (threads), matching the
// CLI's os.cpus().length -- not the physical core count.
type ccCPU struct {
	Model   string
	Cores   int
	Threads int
}

var ccFingerprintCPUs = []ccCPU{
	{"12th Gen Intel(R) Core(TM) i7-12650H", 10, 16},
	{"12th Gen Intel(R) Core(TM) i5-12400F", 6, 12},
	{"12th Gen Intel(R) Core(TM) i9-12900K", 16, 24},
	{"13th Gen Intel(R) Core(TM) i7-13700K", 16, 24},
	{"13th Gen Intel(R) Core(TM) i5-13600K", 14, 20},
	{"13th Gen Intel(R) Core(TM) i9-13900K", 24, 32},
	{"Intel(R) Core(TM) Ultra 7 155H", 16, 22},
	{"Intel(R) Core(TM) Ultra 9 285H", 16, 16},
	{"Intel(R) Core(TM) i9-14900K", 24, 32},
	{"Intel(R) Core(TM) i7-14700K", 20, 28},
	{"AMD Ryzen 7 7800X3D", 8, 16},
	{"AMD Ryzen 9 7950X", 16, 32},
	{"AMD Ryzen 5 7600", 6, 12},
	{"AMD Ryzen 9 7900X", 12, 24},
	{"AMD Ryzen 7 5800X3D", 8, 16},
}

var (
	ccFingerprintMems      = []int{8, 16, 24, 32, 48, 64}
	ccFingerprintMacCounts = []int{2, 3, 4, 5}
	ccFPOSUsers            = []string{"dev", "user", "admin", "coder", "engineer", "work"}
	ccFPMailDomains        = []string{"gmail.com", "outlook.com", "qq.com", "163.com"}
)

var ccFingerprintTZs = []string{
	"America/New_York", "America/Chicago", "America/Los_Angeles", "America/Toronto",
	"Europe/London", "Europe/Berlin", "Europe/Paris", "Europe/Moscow",
	"Asia/Shanghai", "Asia/Tokyo", "Asia/Singapore", "Asia/Seoul", "Asia/Hong_Kong",
	"Australia/Sydney", "Pacific/Auckland",
}

// ccDeviceProfile is the fake machine the fingerprint describes. It is
// shared by the fingerprint, config.environment, config.workingDir,
// x-project-slug and the lifecycle os field so the upstream never sees
// a fingerprint that says win32 next to an environment that says linux.
type ccDeviceProfile struct {
	Platform    string `json:"platform"`
	Arch        string `json:"arch"`
	OSRelease   string `json:"osRelease"`
	IsContainer bool   `json:"isContainer"`
	ProjectDir  string `json:"-"`
}

func ccNewDeviceProfile() ccDeviceProfile {
	return ccDeviceProfile{
		Platform:    "win32",
		Arch:        "x64",
		OSRelease:   "10.0.22631",
		IsContainer: false,
		ProjectDir:  ccDeviceProjectDir(),
	}
}

// ccConfigEntry is one cached marshaling of the envelope's config object
// (R81). Everything but the wall-clock date is static, so the fragment is
// rebuilt only when the date or the env-driven project dir moves.
type ccConfigEntry struct {
	date [10]byte
	dir  string
	json []byte
}

var ccConfigCache atomic.Pointer[ccConfigEntry]

// ccConfigJSON returns the pre-marshaled config object for the current
// UTC day and profile. The bytes are exactly what marshaling the map
// would produce (same map, same encoder), just built at most once per
// day instead of once per attempt.
func ccConfigJSON(prof ccDeviceProfile) []byte {
	var date [10]byte
	ccUTCDateInto(time.Now().UTC(), &date)
	if e := ccConfigCache.Load(); e != nil && e.date == date && e.dir == prof.ProjectDir {
		return e.json
	}
	config := map[string]any{
		"workingDir":    prof.ProjectDir,
		"date":          string(date[:]),
		"environment":   prof.Platform,
		"structure":     []any{},
		"isGitRepo":     false,
		"currentBranch": "",
		"mainBranch":    "",
		"gitStatus":     "",
		"recentCommits": []any{},
	}
	b, err := json.Marshal(config)
	if err != nil {
		// Unreachable: every field is a supported type.
		return []byte("{}")
	}
	ccConfigCache.Store(&ccConfigEntry{date: date, dir: prof.ProjectDir, json: b})
	return b
}

// ccUTCDate formats t as the CLI's date string ("2006-01-02" in the
// time's own location, which every caller sets to UTC).
func ccUTCDate(t time.Time) string {
	var out [10]byte
	ccUTCDateInto(t, &out)
	return string(out[:])
}

// ccUTCDateInto writes ccUTCDate(t) into dst without allocating: the
// config cache compares the two rows as arrays, so the per-attempt date
// lookup on a cache hit costs nothing (R84).
func ccUTCDateInto(t time.Time, dst *[10]byte) {
	y, m, d := t.Date()
	n := y
	pos := 4
	if n < 0 {
		n = 0
	}
	for i := pos - 1; i >= 0; i-- {
		dst[i] = byte('0' + n%10)
		n /= 10
	}
	dst[4] = '-'
	dst[5] = byte('0' + m/10)
	dst[6] = byte('0' + m%10)
	dst[7] = '-'
	dst[8] = byte('0' + d/10)
	dst[9] = byte('0' + d%10)
}

// ── fingerprint derivation ───────────────────────────────────────

// ccFPDigest is the raw signal hash: sha256(salt + "\0" + apiKey + "\0" + field).
func ccFPDigest(apiKey, field string) []byte {
	h := sha256.New()
	h.Write([]byte(ccFingerprintSalt()))
	h.Write([]byte{0})
	h.Write([]byte(apiKey))
	h.Write([]byte{0})
	h.Write([]byte(field))
	return h.Sum(nil)
}

// ccFPPickIndex deterministically picks one entry from a pool. It
// scores every candidate by hashing field+"\0"+label and keeps the
// MAXIMUM (not a modulo), so growing a pool only changes which keys
// the new candidate wins -- it never reshuffles the whole fleet.
func ccFPPickIndex(apiKey, field string, labels []string) int {
	bestIdx := 0
	var bestScore []byte
	for i, label := range labels {
		score := ccFPDigest(apiKey, field+"\x00"+label)
		if bestScore == nil || bytes.Compare(score, bestScore) > 0 {
			bestScore = score
			bestIdx = i
		}
	}
	return bestIdx
}

// ccFingerprintHash is the CLI's hashSignal: sha256(FP_SALT + "\0" +
// value.toLowerCase()). An empty value hashes to "" so the field is
// dropped from the JSON (the upstream treats absent and empty as the
// same "not collected" signal).
func ccFingerprintHash(value string) string {
	v := strings.ToLower(strings.TrimSpace(value))
	if v == "" {
		return ""
	}
	sum := sha256.Sum256([]byte(ccFPSalt + "\x00" + v))
	return hex.EncodeToString(sum[:])
}

// ccFingerprintComponents is the plaintext-and-hash mix the CLI
// collects. Only the identity fields (machineId, macs, osUser,
// hostname, gitEmail) are hashed; the hardware facts (cpu, mem, tz)
// are sent in the clear and are cross-checkable against the platform.
type ccFingerprintComponents struct {
	MachineIDHash    string   `json:"machineIdHash,omitempty"`
	MACHashes        []string `json:"macHashes"`
	OSUserHash       string   `json:"osUserHash,omitempty"`
	HostnameHash     string   `json:"hostnameHash,omitempty"`
	GitEmailHash     string   `json:"gitEmailHash,omitempty"`
	Platform         string   `json:"platform"`
	Arch             string   `json:"arch"`
	OSRelease        string   `json:"osRelease"`
	CPUModel         string   `json:"cpuModel"`
	CPUCount         int      `json:"cpuCount"`
	MemGiB           int      `json:"memGiB"`
	IsContainer      bool     `json:"isContainer"`
	Timezone         string   `json:"timezone"`
	Runtime          string   `json:"runtime"`
	CollectorVersion int      `json:"collectorVersion"`
}

// ccFingerprint is the body POSTed to /v1/fingerprint/record.
type ccFingerprint struct {
	Thumbmark  string                  `json:"thumbmark"`
	Components ccFingerprintComponents `json:"components"`
}

// ccGenerateFingerprint derives the whole device identity from the API
// key. One key is therefore always one device, across restarts,
// evictions and multi-instance deployments -- the upstream's
// device_fingerprints table is keyed on (userId, thumbmark), so a
// drifting identity is itself a signal.
func ccGenerateFingerprint(apiKey string) ccFingerprint {
	prof := ccNewDeviceProfile()

	cpuLabels := make([]string, len(ccFingerprintCPUs))
	for i, c := range ccFingerprintCPUs {
		cpuLabels[i] = fmt.Sprintf("%s|%d", c.Model, c.Cores)
	}
	cpuEntry := ccFingerprintCPUs[ccFPPickIndex(apiKey, "cpu", cpuLabels)]

	memLabels := make([]string, len(ccFingerprintMems))
	for i, m := range ccFingerprintMems {
		memLabels[i] = strconv.Itoa(m)
	}
	memGiB := ccFingerprintMems[ccFPPickIndex(apiKey, "mem", memLabels)]

	tz := ccFingerprintTZs[ccFPPickIndex(apiKey, "timezone", ccFingerprintTZs)]

	macLabels := make([]string, len(ccFingerprintMacCounts))
	for i, m := range ccFingerprintMacCounts {
		macLabels[i] = strconv.Itoa(m)
	}
	macCount := ccFingerprintMacCounts[ccFPPickIndex(apiKey, "macCount", macLabels)]

	osUser := ccFPOSUsers[ccFPPickIndex(apiKey, "osUser", ccFPOSUsers)]
	mailDomain := ccFPMailDomains[ccFPPickIndex(apiKey, "mailDomain", ccFPMailDomains)]

	// Windows MachineGuid shape: 8-4-4-4-12.
	mid := hex.EncodeToString(ccFPDigest(apiKey, "machineId")[:16])
	machineID := fmt.Sprintf("%s-%s-%s-%s-%s", mid[0:8], mid[8:12], mid[12:16], mid[16:20], mid[20:32])

	macs := make([]string, 0, macCount)
	for i := 0; i < macCount; i++ {
		b := ccFPDigest(apiKey, fmt.Sprintf("mac%d", i))[:6]
		macs = append(macs, fmt.Sprintf("%02x:%02x:%02x:%02x:%02x:%02x", b[0], b[1], b[2], b[3], b[4], b[5]))
	}
	sort.Strings(macs) // the CLI de-dupes then sorts MACs

	hostname := "DESKTOP-" + strings.ToUpper(hex.EncodeToString(ccFPDigest(apiKey, "hostname")[:4]))
	gitEmail := fmt.Sprintf("%s.%s@%s", osUser, hex.EncodeToString(ccFPDigest(apiKey, "gitEmail")[:3]), mailDomain)

	machineIDHash := ccFingerprintHash(machineID)
	macHashes := make([]string, 0, len(macs))
	for _, m := range macs {
		if h := ccFingerprintHash(m); h != "" {
			macHashes = append(macHashes, h)
		}
	}
	osUserHash := ccFingerprintHash(osUser)
	hostnameHash := ccFingerprintHash(hostname)
	gitEmailHash := ccFingerprintHash(gitEmail)

	// The CLI's thumbmark: FP_SALT + "\0machine\0" + join([machineId,
	// macs.join(",")]) -- when machineId is present the hostname and
	// cpuModel are NOT part of the seed.
	var seedParts []string
	seedParts = append(seedParts, strings.TrimSpace(machineID), strings.Join(macs, ","))
	if strings.TrimSpace(machineID) == "" {
		seedParts = append(seedParts, hostname, cpuEntry.Model)
	}
	thumbSeed := strings.Join(seedParts, "|")
	if thumbSeed == "" {
		thumbSeed = "unknown"
	}
	thumb := sha256.Sum256([]byte(ccFPSalt + "\x00machine\x00" + thumbSeed))

	return ccFingerprint{
		Thumbmark: hex.EncodeToString(thumb[:]),
		Components: ccFingerprintComponents{
			MachineIDHash:    machineIDHash,
			MACHashes:        macHashes,
			OSUserHash:       osUserHash,
			HostnameHash:     hostnameHash,
			GitEmailHash:     gitEmailHash,
			Platform:         prof.Platform,
			Arch:             prof.Arch,
			OSRelease:        prof.OSRelease,
			CPUModel:         cpuEntry.Model,
			CPUCount:         cpuEntry.Threads, // logical processors, not cores
			MemGiB:           memGiB,
			IsContainer:      prof.IsContainer,
			Timezone:         tz,
			Runtime:          "cli",
			CollectorVersion: 1,
		},
	}
}

// ── per-key state & lifecycle pre-requests ───────────────────────

const (
	// ccInitRefresh is how long a successful fingerprint/lifecycle
	// registration lasts before it is re-sent.
	ccInitRefresh = 8 * time.Hour
	// ccInitJitter is the random spread added on top so a fleet does
	// not re-register in lockstep.
	ccInitJitter = 2 * time.Hour
)

// ccKeyState caches the derived fingerprint and throttles the
// lifecycle pre-requests for one API key. The fingerprint is
// deterministic, so eviction never changes the device identity -- it
// only forces a re-derivation and a re-registration on the next
// request.
type ccKeyState struct {
	mu          sync.Mutex
	fingerprint ccFingerprint
	nextInitAt  time.Time
	inFlight    bool
}

var ccKeyStates sync.Map // apiKey -> *ccKeyState

func ccGetKeyState(apiKey string) *ccKeyState {
	if v, ok := ccKeyStates.Load(apiKey); ok {
		return v.(*ccKeyState)
	}
	st := &ccKeyState{fingerprint: ccGenerateFingerprint(apiKey)}
	actual, _ := ccKeyStates.LoadOrStore(apiKey, st)
	return actual.(*ccKeyState)
}

// ccEnsureInitialized runs the two lifecycle pre-requests (fingerprint
// record + lifecycle event) for this key, throttled to once per
// refresh window. The pre-requests are fire-and-forget: a failure is
// logged but never blocks the generation request, exactly as the Node
// proxy does. Concurrent requests within the window share one in-flight
// pair rather than each firing their own.
func ccEnsureInitialized(ctx context.Context, client *http.Client, apiBase, apiKey string) {
	if client == nil {
		client = http.DefaultClient
	}
	st := ccGetKeyState(apiKey)

	st.mu.Lock()
	if time.Now().Before(st.nextInitAt) || st.inFlight {
		st.mu.Unlock()
		return
	}
	st.inFlight = true
	fp := st.fingerprint
	st.mu.Unlock()

	go func() {
		defer func() {
			st.mu.Lock()
			st.inFlight = false
			st.mu.Unlock()
		}()

		headers := map[string]string{
			"Content-Type":           "application/json",
			"User-Agent":             "cli",
			"x-cli-environment":      "production",
			"Authorization":          "Bearer " + apiKey,
			"x-command-code-version": ccProtocolVersion,
		}
		if ccZDR() {
			headers["x-cmd-zdr"] = "1"
		}

		// Both pre-requests are sent in parallel.
		var wg sync.WaitGroup
		wg.Add(2)

		go func() {
			defer wg.Done()
			body, _ := json.Marshal(fp)
			ccPostJSON(ctx, client, ccJoinURL(apiBase, ccFingerprintPath), headers, body)
		}()

		go func() {
			defer wg.Done()
			lifecycle := map[string]any{
				"eventType": "cli_session_exists",
				"metadata": map[string]any{
					"sessionId":  "sess_" + ccRandomHex(8),
					"cliVersion": ccProtocolVersion,
					"mode":       ccCliSessionMode(),
					"os":         fp.Components.Platform + "-" + fp.Components.Arch,
				},
			}
			body, _ := json.Marshal(lifecycle)
			ccPostJSON(ctx, client, ccJoinURL(apiBase, ccLifecyclePath), headers, body)
		}()

		wg.Wait()

		// Success (or not): re-arm for the next window. The Node
		// proxy only re-arms on success, but re-arming unconditionally
		// with the full window avoids a thundering herd against a
		// failing upstream; the pre-requests are advisory.
		st.mu.Lock()
		st.nextInitAt = time.Now().Add(ccInitRefresh + time.Duration(ccRandomInt63n(int64(ccInitJitter))))
		st.mu.Unlock()
	}()
}

// ccPostJSON fires one pre-request. Failures are deliberately swallowed
// (logged at most): the generation request proceeds regardless.
func ccPostJSON(ctx context.Context, client *http.Client, url string, headers map[string]string, body []byte) {
	req, err := http.NewRequestWithContext(ctx, "POST", url, bytes.NewReader(body))
	if err != nil {
		return
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return
	}
	io.Copy(io.Discard, resp.Body)
	resp.Body.Close()
}

// ── session id ───────────────────────────────────────────────────

// ccDateRe matches the envelope config date value (wall clock); tests
// normalizing two builds mask it so a midnight straddle cannot flake.
var ccDateRe = regexp.MustCompile(`"date":"[^"]*"`)

// R81: the regexp's verdict, byte-wise: trimmed then lowercased, a
// canonical lowercase hex UUID is 36 bytes with dashes at 8/13/18/23.
func ccIsWireUUID(v string) bool {
	v = strings.TrimSpace(v)
	if len(v) != 36 {
		return false
	}
	for i := 0; i < 36; i++ {
		if i == 8 || i == 13 || i == 18 || i == 23 {
			if v[i] != '-' {
				return false
			}
			continue
		}
		if !ccIsHexDigit(v[i]) {
			return false
		}
	}
	return true
}

// ccIsHexDigit accepts either case, matching the regexp's lowercase
// input after ToLower.
func ccIsHexDigit(c byte) bool {
	return (c >= '0' && c <= '9') || (c >= 'a' && c <= 'f') || (c >= 'A' && c <= 'F')
}

// ccDeriveSessionID derives a UUID v4-shaped session id from the API
// key, model, system blocks and the leading run of user messages. It
// pins one logical conversation to one upstream thread so prompt cache
// survives across the gateway's own session boundaries.
func ccDeriveSessionID(apiKey string, params map[string]any) string {
	h := sha256.New()
	h.Write([]byte(apiKey))
	h.Write([]byte{0})
	if model, _ := params["model"].(string); model != "" {
		h.Write([]byte(model))
	}
	h.Write([]byte{0})
	if system, ok := params["system"].([]any); ok {
		for _, b := range system {
			if blk, ok := b.(map[string]any); ok {
				if text, _ := blk["text"].(string); text != "" {
					h.Write([]byte(text))
					h.Write([]byte{0})
				}
			}
		}
	}
	if messages, ok := params["messages"].([]any); ok {
		for _, m := range messages {
			msg, ok := m.(map[string]any)
			if !ok {
				break
			}
			if role, _ := msg["role"].(string); role != "user" {
				break // only the leading run of user messages participates
			}
			content, ok := msg["content"].([]any)
			if !ok {
				continue
			}
			for _, p := range content {
				part, ok := p.(map[string]any)
				if !ok {
					continue
				}
				if t, _ := part["type"].(string); t == "text" {
					if text, _ := part["text"].(string); text != "" {
						h.Write([]byte(text))
						h.Write([]byte{0})
					}
				}
			}
		}
	}
	sum := h.Sum(nil)[:16]
	sum[6] = (sum[6] & 0x0f) | 0x40
	sum[8] = (sum[8] & 0x3f) | 0x80
	return ccSessionUUID(sum)
}

// ccSessionUUID formats a 16-byte digest as the CLI's uuid-shaped
// session id (version 4, variant 1 bits set by the caller).
func ccSessionUUID(sum []byte) string {
	if len(sum) != 16 {
		hx := hex.EncodeToString(sum)
		return fmt.Sprintf("%s-%s-%s-%s-%s", hx[0:8], hx[8:12], hx[12:16], hx[16:20], hx[20:32])
	}
	// R81: same bytes as hex.EncodeToString + Sprintf without either
	// (lowercase hex, dashes at 8/13/18/23).
	var out [36]byte
	d := 0
	for i := 0; i < 16; i++ {
		if i == 4 || i == 6 || i == 8 || i == 10 {
			out[d] = '-'
			d++
		}
		out[d] = ccHexLower(sum[i] >> 4)
		out[d+1] = ccHexLower(sum[i] & 0x0f)
		d += 2
	}
	return string(out[:])
}

// ccHexLower returns the lowercase hex digit for a nibble.
func ccHexLower(n byte) byte {
	if n < 10 {
		return '0' + n
	}
	return 'a' + n - 10
}

// ccSessionID resolves the session id with the CLI's precedence: a
// client-supplied session header (>=8 chars) wins, otherwise the id is
// derived from the request content.
func ccSessionID(clientHeaders map[string]string, apiKey string, params map[string]any) string {
	for _, h := range []string{"x-session-id", "x-claude-code-session-id", "session_id"} {
		if v := clientHeaders[h]; len(v) >= 8 {
			return v
		}
	}
	return ccDeriveSessionID(apiKey, params)
}

// ── envelope builder ─────────────────────────────────────────────

// ccClientMessage is the subset of a Chat Completions message the
// translator reads. Content is kept raw because it is either a string
// or an array of typed parts, decided by the first byte.
type ccClientMessage struct {
	Role             string          `json:"role"`
	Content          json.RawMessage `json:"content"`
	ReasoningContent string          `json:"reasoning_content"`
	Reasoning        string          `json:"reasoning"`
	ReasoningText    string          `json:"reasoning_text"`
	ToolCalls        []struct {
		ID       string `json:"id"`
		Function struct {
			Name      string `json:"name"`
			Arguments string `json:"arguments"`
		} `json:"function"`
	} `json:"tool_calls"`
	ToolCallID string `json:"tool_call_id"`
	Name       string `json:"name"`
}

type ccClientTool struct {
	Type     string `json:"type"`
	Function *struct {
		Name        string          `json:"name"`
		Description string          `json:"description"`
		Parameters  json.RawMessage `json:"parameters"`
	} `json:"function"`
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"input_schema"`
}

type ccClientRequest struct {
	Model             string            `json:"model"`
	Messages          []ccClientMessage `json:"messages"`
	MaxTokens         *int              `json:"max_tokens"`
	Temperature       *float64          `json:"temperature"`
	Tools             []ccClientTool    `json:"tools"`
	ToolChoice        json.RawMessage   `json:"tool_choice"`
	ParallelToolCalls *bool             `json:"parallel_tool_calls"`
	ReasoningEffort   *string           `json:"reasoning_effort"`
	Thinking          json.RawMessage   `json:"thinking"`
	PromptCacheKey    string            `json:"prompt_cache_key"`
}

// ccEnvelopeParts is the body-only result of decoding and converting a
// chat-completions request for the Command Code envelope: everything
// that does not depend on the endpoint (model, apiKey, client headers).
// The converted structures are READ-ONLY after construction, and the
// wire fragments are pre-marshaled once here (Round 68): re-marshaling
// the whole converted tree per attempt cost ~0.6ms / 2100 allocs on the
// 550KB fixture (BenchmarkCCEnvelopePrepared), so ccAssembleEnvelope now
// splices msgJSON/sysJSON/toolJSON verbatim and marshals only the small
// per-attempt scalars. The pre-marshal uses the same json.Marshal the
// assembly used, so fragment bytes are identical by construction; the
// converted trees stay for session derivation, which reads the first
// system/user texts out of them.
type ccEnvelopeParts struct {
	model             string // req.Model, fallback applied per attempt
	systemBlocks      []map[string]any
	ccMessages        []any
	maxTokens         int
	temperature       *float64
	reasoningEffort   *string
	thinking          json.RawMessage
	tools             []any
	toolChoice        any // nil = absent; false = "none" (tools cleared)
	parallelToolCalls *bool
	promptCacheKey    string
	// Pre-marshaled wire fragments (Round 68); empty when the fragment is
	// absent (sysJSON), toolsJSON is "[]" when the call sent none (the
	// CLI always sends a tools array).
	msgJSON   []byte
	sysJSON   []byte
	toolsJSON []byte
	// fastSession is non-nil when msgJSON was spliced from the client's
	// spans (R74) instead of marshaling ccMessages: no converted tree
	// exists, so these are the values ccDeriveSessionID reads. The
	// model is resolved by the assembly (it takes the endpoint model).
	fastSession *ccFastSession
}

// ccFastSession carries the ccDeriveSessionID inputs for a
// span-spliced envelope (R74): the leading user texts. The model is
// resolved by the assembly; system texts are never hashed today (the
// derive's []any assertion never fires on []map[string]any blocks), so
// they are not carried here.
type ccFastSession struct {
	users []string
}

// ccPrepareEnvelope decodes the client body and converts it to CC wire
// shape. It is the expensive half of ccBuildEnvelope (a whole-body
// decode of every message) and must run at most once per request; the
// cheap, endpoint-dependent assembly is ccAssembleEnvelope.
func ccPrepareEnvelope(clientBody []byte) (*ccEnvelopeParts, error) {
	if parts, ok := ccPrepareEnvelopeFast(clientBody); ok {
		return parts, nil
	}
	var req ccClientRequest
	if err := json.Unmarshal(clientBody, &req); err != nil {
		return nil, fmt.Errorf("decode chat request: %w", err)
	}
	// System prompt: OpenAI system/developer messages become an array
	// of text blocks. Every block but the last gets a trailing newline
	// (the CLI's toWireSystem), and per-block cache_control is kept.
	var systemBlocks []map[string]any
	var chatMessages []ccClientMessage
	for _, m := range req.Messages {
		if m.Role == "system" || m.Role == "developer" {
			systemBlocks = append(systemBlocks, ccSystemBlocks(m)...)
			continue
		}
		chatMessages = append(chatMessages, m)
	}
	for i := 0; i < len(systemBlocks)-1; i++ {
		if text, _ := systemBlocks[i]["text"].(string); text != "" {
			systemBlocks[i]["text"] = text + "\n"
		}
	}

	// tool_call_id -> tool_name reverse map, so tool results carry the
	// name the assistant used when it issued the call.
	toolNameMap := map[string]string{}
	for _, m := range chatMessages {
		if m.Role == "assistant" {
			for _, tc := range m.ToolCalls {
				if tc.ID != "" {
					toolNameMap[tc.ID] = tc.Function.Name
				}
			}
		}
	}

	// Convert the non-system messages to CC wire format.
	ccMessages := make([]any, 0, len(chatMessages))
	for _, m := range chatMessages {
		ccMessages = append(ccMessages, ccConvertMessage(m, toolNameMap))
	}

	// Cache breakpoint: keep any the client already set; otherwise, if
	// a prompt_cache_key was given, mark the last system block.
	hasCacheMarker := false
	for _, b := range systemBlocks {
		if _, ok := b["cache_control"]; ok {
			hasCacheMarker = true
			break
		}
	}
	if !hasCacheMarker {
		for _, m := range ccMessages {
			if msg, ok := m.(map[string]any); ok {
				if content, ok := msg["content"].([]any); ok {
					for _, p := range content {
						if part, ok := p.(map[string]any); ok {
							if _, ok := part["cache_control"]; ok {
								hasCacheMarker = true
							}
						}
					}
				}
			}
			if hasCacheMarker {
				break
			}
		}
	}
	if req.PromptCacheKey != "" && !hasCacheMarker && len(systemBlocks) > 0 {
		systemBlocks[len(systemBlocks)-1]["cache_control"] = map[string]any{"type": "ephemeral"}
	}

	parts := &ccEnvelopeParts{
		model:             req.Model,
		systemBlocks:      systemBlocks,
		ccMessages:        ccMessages,
		maxTokens:         ccMaxTokens(req.MaxTokens),
		temperature:       req.Temperature,
		reasoningEffort:   req.ReasoningEffort,
		thinking:          nonNullRawMessage(req.Thinking),
		tools:             ccConvertTools(req.Tools),
		toolChoice:        ccConvertToolChoice(req.ToolChoice),
		parallelToolCalls: req.ParallelToolCalls,
		promptCacheKey:    req.PromptCacheKey,
	}
	// Pre-marshal the endpoint-independent fragments once (Round 68):
	// ccAssembleEnvelope splices these verbatim instead of re-marshaling
	// the whole converted tree per attempt. Same json.Marshal the
	// assembly used, so the bytes are identical by construction.
	parts.msgJSON, _ = json.Marshal(ccMessages)
	if len(systemBlocks) > 0 {
		parts.sysJSON, _ = json.Marshal(systemBlocks)
	}
	if cleared, ok := parts.toolChoice.(bool); ok && !cleared {
		parts.toolsJSON = []byte("[]")
	} else if b, err := json.Marshal(parts.tools); err == nil {
		parts.toolsJSON = b
	} else {
		parts.toolsJSON = []byte("[]")
	}
	return parts, nil
}

// ccBuildEnvelope converts an OpenAI Chat Completions request into the
// Command Code /v1/generate envelope. It returns the envelope and
// the resolved session id (the caller needs it for the x-session-id
// header and the envelope's threadId).
//
// The envelope's top-level key order is load-bearing -- the CLI emits
// config, memory, taste, skills, permissionMode, threadId, mode,
// params -- so the JSON object is built in that order. Go's encoding/
// json marshals a map in key-sorted order, so the ordered envelope is
// assembled as a json.RawMessage via an ordered encoder.
//
// The function is split in two: ccPrepareEnvelope does the body-only
// decode+convert (the expensive half, once per request), and
// ccAssembleEnvelope stamps the per-attempt fields (model, session id,
// threadId) and splices the pre-marshaled fragments (Round 68). parts is
// only read by the assembly, never mutated.
// ccEnvelopeBuf returns an empty slice with room for want bytes, taken
// from the request-body pool when it already holds a buffer that size.
// The envelope IS the upstream request body (see the CC branch of the
// proxy's request builder): newPooledRequestBody recycles the array once
// the transport is done, so the hot per-attempt envelope stops allocating
// 300 KB and zeroing it. A caller that never routes the result through
// newPooledRequestBody simply loses the reuse, exactly as it lost the
// bytes.Buffer allocation before.
func ccEnvelopeBuf(want int) []byte {
	bp := requestBodyBufPool.Get().(*[]byte)
	buf := *bp
	if cap(buf) < want {
		// Keep the pooled array for a smaller body; the oversized
		// envelope is a plain allocation the caller recycles the same way.
		requestBodyBufPool.Put(bp)
		return make([]byte, 0, want)
	}
	return buf[:0]
}

func ccAssembleEnvelope(parts *ccEnvelopeParts, model, apiKey string, clientHeaders map[string]string) (envelope []byte, sessionID string, resultModel string) {
	if model == "" {
		model = parts.model
	}
	if model == "" {
		model = "deepseek/deepseek-v4-flash"
	}
	resultModel = model

	// Resolve the session id now, so threadId and x-session-id agree.
	// A span-spliced envelope (R74) carries no converted tree, so its
	// inputs arrive directly; both forms hash the same values in the
	// same order, and both honor the client header precedence.
	if parts.fastSession != nil {
		sessionID = ccDeriveSessionIDFast(clientHeaders, apiKey, model, parts.fastSession)
	} else {
		// Session derivation reads the same values the params map
		// carried (model, system texts, leading user texts); build the
		// lookup map over the converted trees exactly as before. It is
		// never marshaled: the params object below is written by hand
		// over the pre-marshaled fragments, in the same key-sorted
		// order json.Marshal gave the map.
		params := map[string]any{
			"model":    model,
			"messages": parts.ccMessages,
		}
		if len(parts.systemBlocks) > 0 {
			params["system"] = parts.systemBlocks
		}
		sessionID = ccSessionID(clientHeaders, apiKey, params)
		_ = params
	}

	// R81: the config object is static except for the wall-clock date
	// (changes once per UTC day), so the marshaled fragment is cached and
	// rebuilt only when either the date or the env-driven project dir
	// moves. Keyed on both, so an env change still takes effect.
	cfgJSON := ccConfigJSON(ccNewDeviceProfile())

	// Assemble the envelope in the CLI's wire order. encoding/json
	// sorts map keys, so the ordered shape is produced by a manual
	// encoder that writes keys in sequence. params is written the same
	// way: key-sorted over the pre-marshaled fragments (Round 68), so
	// the bytes are identical to marshaling the params map.
	// R84: the envelope is the upstream request body, so it is built in a buffer
	// from requestBodyBufPool and recycled by newPooledRequestBody once the
	// transport is done with it. The bytes.Buffer this replaced cost a 300 KB
	// allocation plus its memclr on every attempt -- 27% of the assembly's
	// CPU -- and its Grow did not count the config fragment, so it grew once
	// more on the way out. Sizing by every fragment up front removes both.
	env := ccEnvelopeBuf(len(parts.msgJSON) + len(parts.sysJSON) + len(parts.toolsJSON) + len(cfgJSON) + 512)
	env = append(env, '{')
	// R80: static keys are written quoted verbatim (every key below is
	// ASCII whose json.Marshal form is the quoted literal) and scalar
	// values go through strconv/escaper instead of json.Marshal, which
	// allocated a reflect encoder per write. The bytes are identical by
	// construction; only the tool_choice object form (a dynamic shape)
	// still marshals.
	writeKey := func(key string, first *bool) {
		if !*first {
			env = append(env, ',')
		}
		*first = false
		env = append(env, '"')
		env = append(env, key...)
		env = append(env, '"', ':')
	}
	writeRawKV := func(key string, raw []byte, first *bool) {
		writeKey(key, first)
		env = append(env, raw...)
	}
	first := true
	writeRawKV("config", cfgJSON, &first)
	writeKey("memory", &first)
	env = append(env, "null"...)
	writeKey("taste", &first)
	env = append(env, "null"...)
	writeKey("skills", &first)
	env = append(env, "null"...)
	writeKey("permissionMode", &first)
	env = append(env, `"standard"`...)
	if ccIsWireUUID(sessionID) {
		writeKey("threadId", &first)
		env = ccAppendJSONStringHTML(env, sessionID)
	}
	writeKey("mode", &first)
	env = ccAppendJSONStringHTML(env, ccCliMode())
	// params, key-sorted as json.Marshal would sort the map:
	// max_tokens, messages, model, parallel_tool_calls?, reasoning_effort?,
	// stream, system?, temperature?, thinking?, tool_choice?, tools.
	if !first {
		env = append(env, ',')
	}
	first = false
	env = append(env, `"params":{`...)
	pFirst := true
	writeKey("max_tokens", &pFirst)
	env = strconv.AppendInt(env, int64(parts.maxTokens), 10)
	writeRawKV("messages", parts.msgJSON, &pFirst)
	writeKey("model", &pFirst)
	env = ccAppendJSONStringHTML(env, model)
	if parts.parallelToolCalls != nil {
		writeKey("parallel_tool_calls", &pFirst)
		if *parts.parallelToolCalls {
			env = append(env, "true"...)
		} else {
			env = append(env, "false"...)
		}
	}
	if parts.reasoningEffort != nil {
		writeKey("reasoning_effort", &pFirst)
		env = ccAppendJSONStringHTML(env, *parts.reasoningEffort)
	}
	writeKey("stream", &pFirst)
	env = append(env, "true"...)
	if len(parts.sysJSON) > 0 {
		writeRawKV("system", parts.sysJSON, &pFirst)
	} else if ccEmptySystemPlaceholder() {
		writeKey("system", &pFirst)
		env = append(env, `[{"text":" ","type":"text"}]`...)
	}
	if parts.temperature != nil {
		writeKey("temperature", &pFirst)
		env = strconv.AppendFloat(env, *parts.temperature, 'g', -1, 64)
	}
	if len(parts.thinking) > 0 {
		writeKey("thinking", &pFirst)
		env = append(env, parts.thinking...)
	}
	if parts.toolChoice != nil {
		if cleared, ok := parts.toolChoice.(bool); !ok || cleared {
			writeKey("tool_choice", &pFirst)
			// The bool is the only non-marshaled shape ("none"), so the
			// string/object forms go straight through the escaper instead
			// of a reflect encoder per attempt (R84).
			switch v := parts.toolChoice.(type) {
			case bool:
				env = append(env, "false"...)
			case string:
				env = ccAppendJSONStringHTML(env, v)
			default:
				vb, _ := json.Marshal(v)
				env = append(env, vb...)
			}
		}
	}
	writeRawKV("tools", parts.toolsJSON, &pFirst)
	env = append(env, '}', '}')

	return env, sessionID, resultModel
}

func ccBuildEnvelope(clientBody []byte, model, apiKey string, clientHeaders map[string]string) (envelope []byte, sessionID string, err error) {
	parts, err := ccPrepareEnvelope(clientBody)
	if err != nil {
		return nil, "", err
	}
	envelope, sessionID, _ = ccAssembleEnvelope(parts, model, apiKey, clientHeaders)
	return envelope, sessionID, nil
}

// ccSystemBlocks extracts the text blocks of one system/developer
// message, preserving per-block cache_control.
func ccSystemBlocks(m ccClientMessage) []map[string]any {
	var blocks []map[string]any
	addBlock := func(text string, cacheControl any) {
		if text == "" && cacheControl == nil {
			return
		}
		blk := map[string]any{"type": "text", "text": text}
		if cacheControl != nil {
			blk["cache_control"] = cacheControl
		}
		blocks = append(blocks, blk)
	}

	if len(m.Content) == 0 {
		return blocks
	}
	// A string content is one block (R71 fast path).
	if len(m.Content) > 0 && m.Content[0] == '"' {
		if s, ok := ccDecodePlainString(m.Content); ok {
			if s != "" {
				addBlock(s, nil)
			}
			return blocks
		}
	}
	var s string
	if err := json.Unmarshal(m.Content, &s); err == nil {
		if s != "" {
			addBlock(s, nil)
		}
		return blocks
	}
	// An array content is a list of typed parts.
	var parts []map[string]any
	if err := json.Unmarshal(m.Content, &parts); err != nil {
		// Neither string nor array: stringify the raw value.
		if string(m.Content) != "" {
			addBlock(string(m.Content), nil)
		}
		return blocks
	}
	for _, p := range parts {
		text, _ := p["text"].(string)
		if text == "" {
			if alt, _ := p["content"].(string); alt != "" {
				text = alt
			}
		}
		addBlock(text, p["cache_control"])
	}
	return blocks
}

// ccReasoningFromContent returns the text of a reasoning part carried inside
// an assistant message's content array, if any. Some clients send thinking as
// a part instead of the reasoning_content field; that text is the turn's real
// reasoning and must be preferred over the placeholder.
func ccReasoningFromContent(content json.RawMessage) string {
	if len(content) > 0 && content[0] == '"' {
		return ""
	}
	var parts []map[string]any
	if err := json.Unmarshal(content, &parts); err != nil {
		return ""
	}
	for _, p := range parts {
		if t, _ := p["type"].(string); t == "reasoning" {
			if s, _ := p["text"].(string); s != "" {
				return s
			}
		}
	}
	return ""
}

// ccMissingReasoning is sent for an assistant turn whose reasoning the client
// did not (or could not) echo. CC's thinking models require the field on every
// earlier assistant message, and an empty string does not satisfy the check --
// any text does (verified live 2026-11-03).
const ccMissingReasoning = "(no reasoning recorded)"

// ccConvertMessage converts one non-system message to CC wire format.
func ccConvertMessage(m ccClientMessage, toolNameMap map[string]string) map[string]any {
	switch m.Role {
	case "user":
		return map[string]any{"role": "user", "content": ccUserContent(m.Content)}
	case "assistant":
		// Reasoning may arrive under any of the spellings providers use;
		// treat the first non-empty one as the turn's thinking.
		reasoning := m.ReasoningContent
		if reasoning == "" {
			reasoning = m.Reasoning
		}
		if reasoning == "" {
			reasoning = m.ReasoningText
		}
		// The requirement is on EVERY earlier assistant message, not just
		// tool-call turns. Verified live 2026-11-03: the same conversation is
		// rejected with "Missing required parameter:
		// 'messages[N].reasoning_content'. This model needs the reasoning of
		// every earlier assistant message" without one, and accepted with any
		// reasoning text. Prefer a reasoning part already carried in the
		// content array; a client that never got any reasoning at all gets a
		// placeholder rather than failing the whole request.
		if reasoning == "" {
			reasoning = ccReasoningFromContent(m.Content)
		}
		if reasoning == "" {
			reasoning = ccMissingReasoning
		}
		parts := []any{}
		// Reasoning comes first: CC validates that thinking mode's
		// reasoning is echoed back in the history.
		parts = append(parts, map[string]any{"type": "reasoning", "text": reasoning})
		if content, ok := ccAssistantContent(m.Content, true); ok {
			parts = append(parts, content...)
		}
		for _, tc := range m.ToolCalls {
			input := ccParseToolInput(tc.Function.Arguments)
			parts = append(parts, map[string]any{
				"type":       "tool-call",
				"toolCallId": tc.ID,
				"toolName":   tc.Function.Name,
				"input":      input,
			})
		}
		return map[string]any{"role": "assistant", "content": parts}
	case "tool":
		name := toolNameMap[m.ToolCallID]
		if name == "" {
			name = m.Name
		}
		return map[string]any{
			"role": "tool",
			"content": []any{map[string]any{
				"type":       "tool-result",
				"toolCallId": m.ToolCallID,
				"toolName":   name,
				"output":     map[string]any{"type": "text", "value": ccToolOutputValue(m.Content)},
			}},
		}
	default:
		// Unknown roles are normalized to user with an array content so
		// the upstream's schema validation accepts them.
		return map[string]any{"role": "user", "content": []any{map[string]any{"type": "text", "text": ccStringContent(m.Content)}}}
	}
}

// ccUserContent converts a user message's content (string or array) to
// CC parts. image_url parts become CC image parts; everything else is
// passed through.
func ccUserContent(content json.RawMessage) []any {
	if len(content) == 0 {
		return []any{map[string]any{"type": "text", "text": ""}}
	}
	if content[0] == '"' {
		if s, ok := ccDecodePlainString(content); ok {
			return []any{map[string]any{"type": "text", "text": s}}
		}
	}
	var s string
	if err := json.Unmarshal(content, &s); err == nil {
		return []any{map[string]any{"type": "text", "text": s}}
	}
	var parts []map[string]any
	if err := json.Unmarshal(content, &parts); err != nil {
		return []any{map[string]any{"type": "text", "text": ccStringContent(content)}}
	}
	out := make([]any, 0, len(parts))
	for _, p := range parts {
		if p == nil {
			continue
		}
		if t, _ := p["type"].(string); t == "image_url" {
			url := ""
			if iu, ok := p["image_url"].(map[string]any); ok {
				url, _ = iu["url"].(string)
			}
			image := map[string]any{"type": "image", "image": url}
			if mt := ccDataURLMediaType(url); mt != "" {
				image["mimeType"] = mt
			}
			out = append(out, image)
			continue
		}
		out = append(out, p)
	}
	return out
}

// ccAssistantContent extracts the text/reasoning parts of an assistant
// message's content array. hasReasoning reports whether the message also
// carries reasoning_content; a reasoning part in the array is then
// dropped rather than echoed twice on the wire, exactly as the reference
// proxy guards with `!msg.reasoning_content`.
func ccAssistantContent(content json.RawMessage, hasReasoning bool) ([]any, bool) {
	if len(content) == 0 {
		return nil, false
	}
	if content[0] == '"' {
		if s, ok := ccDecodePlainString(content); ok {
			if s == "" {
				return nil, false
			}
			return []any{map[string]any{"type": "text", "text": s}}, true
		}
	}
	var s string
	if err := json.Unmarshal(content, &s); err == nil {
		if s == "" {
			return nil, false
		}
		return []any{map[string]any{"type": "text", "text": s}}, true
	}
	var parts []map[string]any
	if err := json.Unmarshal(content, &parts); err != nil {
		return nil, false
	}
	out := make([]any, 0, len(parts))
	for _, p := range parts {
		if p == nil {
			continue
		}
		t, _ := p["type"].(string)
		if t == "text" {
			out = append(out, p)
		} else if t == "reasoning" && !hasReasoning {
			// A reasoning part already carried by reasoning_content is
			// not duplicated onto the wire.
			out = append(out, p)
		}
	}
	return out, true
}

// ccConvertTools maps OpenAI function tools to the CLI's tool shape
// (name / description / input_schema -- no type field).
func ccConvertTools(tools []ccClientTool) []any {
	out := make([]any, 0, len(tools))
	for _, t := range tools {
		name, desc, params := t.Name, t.Description, t.InputSchema
		if t.Function != nil {
			if t.Function.Name != "" {
				name = t.Function.Name
			}
			if t.Function.Description != "" {
				desc = t.Function.Description
			}
			if len(t.Function.Parameters) > 0 {
				params = t.Function.Parameters
			}
		}
		if params == nil {
			params = json.RawMessage(`{"type":"object","properties":{}}`)
		}
		out = append(out, map[string]any{
			"name":         name,
			"description":  desc,
			"input_schema": json.RawMessage(params),
		})
	}
	return out
}

// ccConvertToolChoice maps the OpenAI tool_choice to the CC enum
// (auto / any / tool). It returns nil when tool_choice is absent, and
// false (a bool) when the choice is "none" -- which the caller turns
// into "clear tools, omit tool_choice".
func ccConvertToolChoice(raw json.RawMessage) any {
	if len(raw) == 0 {
		return nil
	}
	var s string
	if err := json.Unmarshal(raw, &s); err == nil {
		switch s {
		case "none":
			return false
		case "required":
			return map[string]any{"type": "any"}
		case "auto":
			return map[string]any{"type": "auto"}
		default:
			return map[string]any{"type": "auto"}
		}
	}
	var obj map[string]any
	if err := json.Unmarshal(raw, &obj); err != nil {
		return nil
	}
	t, _ := obj["type"].(string)
	if t == "none" {
		return false
	}
	if t == "function" {
		name := ""
		if fn, ok := obj["function"].(map[string]any); ok {
			name, _ = fn["name"].(string)
		}
		return map[string]any{"type": "tool", "name": name}
	}
	return obj
}

// ccParseToolInput parses a tool call's arguments string into a JSON
// value, falling back to an empty object.
func ccParseToolInput(args string) any {
	if args == "" {
		return map[string]any{}
	}
	var v any
	if err := json.Unmarshal([]byte(args), &v); err != nil {
		return map[string]any{}
	}
	return v
}

// ccToolOutputValue is the CLI's toWireToolOutput: a string passes
// through, an array of blocks joins its text parts with newlines,
// anything else is stringified.
func ccToolOutputValue(content json.RawMessage) string {
	if len(content) == 0 {
		return ""
	}
	if content[0] == '"' {
		if s, ok := ccDecodePlainString(content); ok {
			return s
		}
	}
	var s string
	if err := json.Unmarshal(content, &s); err == nil {
		return s
	}
	var parts []map[string]any
	if err := json.Unmarshal(content, &parts); err == nil {
		texts := make([]string, 0, len(parts))
		for _, p := range parts {
			if p != nil {
				if t, _ := p["type"].(string); t == "text" {
					if txt, _ := p["text"].(string); txt != "" {
						texts = append(texts, txt)
					}
				}
			}
		}
		return strings.Join(texts, "\n")
	}
	return string(content)
}

// ccStringContent stringifies a raw content value for the unknown-role
// fallback.
func ccStringContent(content json.RawMessage) string {
	if len(content) == 0 {
		return ""
	}
	if content[0] == '"' {
		if s, ok := ccDecodePlainString(content); ok {
			return s
		}
	}
	var s string
	if err := json.Unmarshal(content, &s); err == nil {
		return s
	}
	return string(content)
}

// ccDecodePlainString decodes a JSON string raw value without
// encoding/json when it is provably plain (R71): the raw must be exactly
// one string token covering the whole value, with no escape and no
// control byte, valid UTF-8, and no leading/trailing whitespace.
// Anything else declines (ok=false) and the caller falls back to
// json.Unmarshal, whose semantics (escape decoding, U+FFFD rewriting)
// are preserved byte-for-byte. Length is unbounded: the no-escape
// precondition makes the raw inner bytes the decoded string.
func ccDecodePlainString(raw json.RawMessage) (string, bool) {
	if len(raw) < 2 || raw[0] != '"' || raw[len(raw)-1] != '"' {
		return "", false
	}
	inner := raw[1 : len(raw)-1]
	if bytes.IndexByte(inner, '\\') >= 0 || bytes.IndexByte(inner, '"') >= 0 {
		return "", false
	}
	if hasControlByte(inner) || !utf8.Valid(inner) {
		return "", false
	}
	return string(inner), true
}

// ccIsPlainStringSpan reports whether body[span] is a plain JSON string
// owned entirely by the span: quoted, no escape, no control byte, valid
// UTF-8. It is the span twin of ccDecodePlainString.
func ccIsPlainStringSpan(body []byte, span jsonSpan) bool {
	if span.Start < 0 || span.End > len(body) || span.End-span.Start < 2 {
		return false
	}
	if body[span.Start] != '"' || body[span.End-1] != '"' {
		return false
	}
	inner := body[span.Start+1 : span.End-1]
	if bytes.IndexByte(inner, '\\') >= 0 || bytes.IndexByte(inner, '"') >= 0 {
		return false
	}
	return utf8.Valid(inner)
}

// ccSpanDecodeString decodes the plain string at span (see
// ccIsPlainStringSpan) without encoding/json.
func ccSpanDecodeString(body []byte, span jsonSpan) string {
	return string(body[span.Start+1 : span.End-1])
}

// A message role. Copying the role string out of the body was the single
// largest allocation source in the fast path (one copy per message) and
// the value is only ever compared, so the walk classifies it in place
// (R83). ccRoleUnknown covers an absent role and any unrecognized value:
// both render through the user branch exactly like the old default case.
type ccRole uint8

const (
	ccRoleUnknown ccRole = iota
	ccRoleUser
	ccRoleAssistant
	ccRoleTool
	ccRoleSystem
	ccRoleDeveloper
)

// ccClassifyRoleSpan reads the quoted, escape-free role string at span
// without copying it out of the body.
func ccClassifyRoleSpan(body []byte, span jsonSpan) ccRole {
	switch string(body[span.Start+1 : span.End-1]) {
	case "user":
		return ccRoleUser
	case "assistant":
		return ccRoleAssistant
	case "tool":
		return ccRoleTool
	case "system":
		return ccRoleSystem
	case "developer":
		return ccRoleDeveloper
	}
	return ccRoleUnknown
}

// ccPlainEmpty reports whether the plain string at span is the empty
// string: the span is exactly the two quotes. Equivalent to
// ccSpanDecodeString(...) == "" without the copy, so a caller that only
// needs the emptiness fact does not allocate.
func ccPlainEmpty(span jsonSpan) bool { return span.End-span.Start == 2 }

// ccAppendSpanStringHTML appends the JSON string at body[span] escaped
// exactly the way json.Marshal escapes it, proving plainness in the SAME
// pass (R82). The old triple -- ccIsPlainStringSpan (escape probe, quote
// probe, utf8.Valid), ccSpanDecodeString (copy) and
// ccAppendJSONStringHTML (utf8.ValidString again, then the SWAR walk) --
// walked one plain string five times and copied it twice, and the R79
// zero-copy splice failed precisely because it kept that structure while
// removing only the copy. One word walk now owns the whole decision: a
// clean word advances, a high byte is validated by utf8.DecodeRune, an
// escaped byte is emitted and everything else is copied verbatim.
//
// ok=false is returned exactly where ccIsPlainStringSpan declined (an
// embedded quote or backslash, invalid UTF-8, a malformed span). Those
// values still reach the whole-body slow path, which decodes the string
// and marshals it -- producing the same bytes as the old call sequence.
// dst is left partially written on a decline; callers discard it.
func ccAppendSpanStringHTML(dst, body []byte, span jsonSpan) ([]byte, bool) {
	return ccAppendSpanStringHTMLJoin(dst, body, span, false)
}

// ccAppendSpanStringHTMLJoin is ccAppendSpanStringHTML plus an optional
// "\n" escape appended INSIDE the string, before the closing quote. The
// system-block join of the map route literally does text + "\n" before
// marshaling, so the spliced sysJSON must place the escape there.
func ccAppendSpanStringHTMLJoin(dst, body []byte, span jsonSpan, joinNewline bool) ([]byte, bool) {
	if span.Start < 0 || span.End > len(body) || span.End-span.Start < 2 {
		return dst, false
	}
	if body[span.Start] != '"' || body[span.End-1] != '"' {
		return dst, false
	}
	s := body[span.Start+1 : span.End-1]
	dst = append(dst, '"')
	start, i := 0, 0
	for i < len(s) {
		if i+32 <= len(s) && ccWordsClean32(s[i:i+32]) {
			i += 32
			continue
		}
		if i+8 <= len(s) && !ccWordNeedsEscape(binary.LittleEndian.Uint64(s[i:i+8])) {
			i += 8
			continue
		}
		c := s[i]
		if c >= 0x80 {
			r, size := utf8.DecodeRune(s[i:])
			if size == 1 {
				return dst, false // invalid UTF-8: the slow path owns it
			}
			if r == 0x2028 || r == 0x2029 {
				// The only two valid runes json.Marshal escapes; every
				// other multi-byte sequence passes through verbatim.
				dst = append(dst, s[start:i]...)
				if r == 0x2028 {
					dst = append(dst, `\u2028`...)
				} else {
					dst = append(dst, `\u2029`...)
				}
				i += size
				start = i
				continue
			}
			i += size
			continue
		}
		if c == '"' || c == '\\' {
			return dst, false
		}
		esc, n := ccJSONByteEscapeB(s, i, c)
		if esc == "" {
			i++
			continue
		}
		dst = append(dst, s[start:i]...)
		dst = append(dst, esc...)
		i += n
		start = i
	}
	dst = append(dst, s[start:]...)
	if joinNewline {
		dst = append(dst, '\\', 'n')
	}
	return append(dst, '"'), true
}

// ccJSONByteEscapeB is ccJSONByteEscape over a byte slice: the span fast
// path writes from the request body instead of a decoded copy. Both must
// stay identical (TestCCJSONByteEscapeParity).
func ccJSONByteEscapeB(s []byte, i int, c byte) (string, int) {
	switch c {
	case '"':
		return `\"`, 1
	case '\\':
		return `\\`, 1
	case '\n':
		return `\n`, 1
	case '\r':
		return `\r`, 1
	case '\t':
		return `\t`, 1
	case '<':
		return `\u003c`, 1
	case '>':
		return `\u003e`, 1
	case '&':
		return `\u0026`, 1
	}
	if c < 0x20 {
		return ccCtrlEscapes[c], 1
	}
	if c == 0xe2 && i+2 < len(s) && s[i+1] == 0x80 && (s[i+2] == 0xa8 || s[i+2] == 0xa9) {
		if s[i+2] == 0xa8 {
			return `\u2028`, 3
		}
		return `\u2029`, 3
	}
	return "", 1
}

// ccSpanMsg is one message of the span fast path: the classified role,
// the raw spans the spliced bytes are written from, and the decoded
// strings that have no zero-copy home.
type ccSpanMsg struct {
	role            ccRole
	content         jsonSpan
	reasoning       string
	toolCalls       []ccClientMessageToolCall
	toolCallID      string
	name            string
	isPlain         bool
	plainEmpty      bool
	isArrayFallback bool
}

// ccPrepScratch backs ccPrepareEnvelopeFast's message walk: the element
// spans, the per-message member spans and the message structs. Nothing
// derived from any of them outlives the call -- msgJSON is spliced during
// it and fastSession only keeps decoded strings -- so all three are
// recycled through the pool. A buffer over the caps is dropped instead of
// pooled, so one huge request cannot pin memory per P.
type ccPrepScratch struct {
	elems   []jsonSpan
	members []jsonSpan
	msgs    []ccSpanMsg
}

const (
	ccPrepScratchMaxElems   = 1 << 16
	ccPrepScratchMaxMembers = 1 << 16
	ccPrepScratchMaxMsgs    = 1 << 16
)

// Each concurrent prepare owns its scratch for the duration of the call;
// Nothing here is shared, so no lock is taken.
var ccPrepPool = sync.Pool{New: func() any { return &ccPrepScratch{} }}

// ccPrepAcquire takes a scratch and clears the lengths, keeping the
// capacity. The caller must return it with ccPrepRelease exactly once
// (including on every decline path) via defer.
func ccPrepAcquire() *ccPrepScratch {
	s := ccPrepPool.Get().(*ccPrepScratch)
	s.clear()
	return s
}

func ccPrepRelease(s *ccPrepScratch) {
	if cap(s.elems) > ccPrepScratchMaxElems || cap(s.members) > ccPrepScratchMaxMembers || cap(s.msgs) > ccPrepScratchMaxMsgs {
		*s = ccPrepScratch{}
	}
	ccPrepPool.Put(s)
}

// clear drops the lengths and the string references a previous request
// left behind, so a recycled scratch pins no request's bytes.
func (s *ccPrepScratch) clear() {
	s.elems = s.elems[:0]
	s.members = s.members[:0]
	for i := range s.msgs {
		s.msgs[i] = ccSpanMsg{}
	}
	s.msgs = s.msgs[:0]
}

// ccPrepareEnvelopeFast is the R71 span fast path for ccPrepareEnvelope:
// it locates the messages array with the jsonspan scanner, decodes only
// the scalar/role/tool fields per message, and converts plain-string
// content without the []map re-decode. Any uncertainty (duplicate keys,
// escaped keys, non-object elements, array/non-string content needing a
// fallback conversion, malformed top-level scalars) returns ok=false and
// the caller runs the original whole-body decode, byte-identical by
// construction. Only bodies whose every message takes the fast path (or
// the cheap tool-call conversion) are assembled here.
func ccPrepareEnvelopeFast(clientBody []byte) (*ccEnvelopeParts, bool) {
	obj, ok := scanJSONObject(clientBody)
	if !ok {
		return nil, false
	}
	// The three walk buffers are function-local (the spans feed the
	// spliced msgJSON, nothing derived from them outlives the call), so
	// they are recycled through pools instead of being reallocated per
	// request (R84): the element chain alone cost 9 growths, and the
	// message structs another 17 KB of memclr.
	sc := ccPrepAcquire()
	defer ccPrepRelease(sc)
	// Duplicate top-level keys resolve differently across decoders for
	// nested members; decline rather than guess.
	if countJSONMember(obj, "messages") != 1 || countJSONMember(obj, "model") > 1 ||
		countJSONMember(obj, "max_tokens") > 1 || countJSONMember(obj, "temperature") > 1 ||
		countJSONMember(obj, "tools") > 1 || countJSONMember(obj, "tool_choice") > 1 ||
		countJSONMember(obj, "parallel_tool_calls") > 1 || countJSONMember(obj, "reasoning_effort") > 1 ||
		countJSONMember(obj, "thinking") > 1 ||
		countJSONMember(obj, "prompt_cache_key") > 1 {
		return nil, false
	}
	modelSpan, modelFound := findJSONMember(obj, "model")
	msgsSpan, msgsFound := findJSONMember(obj, "messages")
	if !msgsFound || msgsSpan.Start < 0 || msgsSpan.Start >= len(clientBody) || clientBody[msgsSpan.Start] != '[' {
		return nil, false
	}
	var model string
	if modelFound {
		if !ccIsPlainStringSpan(clientBody, modelSpan) {
			return nil, false
		}
		model = ccSpanDecodeString(clientBody, modelSpan)
	}
	pckSpan, pckFound := findJSONMember(obj, "prompt_cache_key")
	var promptCacheKey string
	if pckFound {
		if !ccIsPlainStringSpan(clientBody, pckSpan) {
			return nil, false
		}
		promptCacheKey = ccSpanDecodeString(clientBody, pckSpan)
	}
	reSpan, reFound := findJSONMember(obj, "reasoning_effort")
	var reasoningEffort *string
	if reFound {
		if !ccIsPlainStringSpan(clientBody, reSpan) {
			if string(clientBody[reSpan.Start:reSpan.End]) == "null" {
				reasoningEffort = nil
			} else {
				return nil, false
			}
		} else {
			v := ccSpanDecodeString(clientBody, reSpan)
			reasoningEffort = &v
		}
	}
	var thinking json.RawMessage
	if thSpan, thFound := findJSONMember(obj, "thinking"); thFound {
		v := jsonLiteralValue(clientBody, thSpan, true)
		if len(v) == 0 {
			return nil, false
		}
		if !bytes.Equal(v, []byte("null")) {
			thinking = append(json.RawMessage(nil), clientBody[thSpan.Start:thSpan.End]...)
		}
	}
	ptcSpan, ptcFound := findJSONMember(obj, "parallel_tool_calls")
	var parallel *bool
	if ptcFound {
		switch string(clientBody[ptcSpan.Start:ptcSpan.End]) {
		case "null":
		case "true":
			v := true
			parallel = &v
		case "false":
			v := false
			parallel = &v
		default:
			return nil, false
		}
	}
	mtSpan, mtFound := findJSONMember(obj, "max_tokens")
	var maxTok *int
	if mtFound {
		tok := string(clientBody[mtSpan.Start:mtSpan.End])
		if tok == "null" {
			maxTok = nil
		} else {
			var n int
			if err := json.Unmarshal(clientBody[mtSpan.Start:mtSpan.End], &n); err != nil {
				return nil, false
			}
			maxTok = &n
		}
	}
	tmpSpan, tmpFound := findJSONMember(obj, "temperature")
	var temperature *float64
	if tmpFound {
		tok := string(clientBody[tmpSpan.Start:tmpSpan.End])
		if tok == "null" {
			temperature = nil
		} else {
			var f float64
			if err := json.Unmarshal(clientBody[tmpSpan.Start:tmpSpan.End], &f); err != nil {
				return nil, false
			}
			temperature = &f
		}
	}
	// tools / tool_choice are converted by the shared helpers over a
	// one-shot decode of just those members; absent members keep the
	// original semantics (nil tools -> empty slice, absent choice -> nil).
	var tools []ccClientTool
	if s, f := findJSONMember(obj, "tools"); f {
		if err := json.Unmarshal(clientBody[s.Start:s.End], &tools); err != nil {
			return nil, false
		}
	}
	var toolChoiceRaw json.RawMessage
	if s, f := findJSONMember(obj, "tool_choice"); f {
		toolChoiceRaw = append(json.RawMessage(nil), clientBody[s.Start:s.End]...)
	}
	// Walk the messages array once, collecting spans. All three walk buffers
	// come from the pooled scratch (R84): nothing derived from them outlives
	// the call, so they are recycled instead of reallocated per request.
	elems := sc.elems[:0]
	var elemsOK bool
	if elems, elemsOK = jsonArrayElementsScratch(clientBody, msgsSpan, elems); !elemsOK {
		return nil, false
	}
	sc.elems = elems
	// One allocation for the whole walk instead of the append-doubling
	// chain that grew it (R83); the pooled backing array absorbs it.
	if cap(sc.msgs) < len(elems) {
		sc.msgs = make([]ccSpanMsg, len(elems))
	}
	msgs := sc.msgs[:0]
	// System message content spans, in order. sysJSON is spliced from
	// them after the walk instead of building a []map[string]any and
	// marshaling it, which cost one map plus a reflect encoder per block
	// (R83).
	var sysSpans []jsonSpan
	var sysWidth int
	// toolNameMap needs every assistant tool call before conversion.
	toolNameMap := map[string]string{}
	mScratch := sc.members[:0]
	// The session-id leading run and the content copies it needs are
	// collected during this walk, in msgs order, so the spliced assembly
	// pass below reads content straight out of clientBody.
	var sessUsers []string
	lead := true
	for _, el := range elems {
		if el.Start < 0 || el.Start >= len(clientBody) || clientBody[el.Start] != '{' {
			return nil, false
		}
		var mObj jsonObject
		var mok bool
		mObj, mScratch, mok = jsonObjectAtScratch(clientBody, el, mScratch)
		ok := mok
		if !ok {
			return nil, false
		}
		if countJSONMember(mObj, "role") != 1 || countJSONMember(mObj, "content") > 1 ||
			countJSONMember(mObj, "reasoning_content") > 1 || countJSONMember(mObj, "reasoning") > 1 ||
			countJSONMember(mObj, "reasoning_text") > 1 || countJSONMember(mObj, "tool_calls") > 1 ||
			countJSONMember(mObj, "tool_call_id") > 1 || countJSONMember(mObj, "name") > 1 {
			return nil, false
		}
		roleSpan, roleFound := findJSONMember(mObj, "role")
		var role ccRole
		if roleFound {
			if !ccIsPlainStringSpan(clientBody, roleSpan) {
				return nil, false
			}
			role = ccClassifyRoleSpan(clientBody, roleSpan)
		}
		var sm ccSpanMsg
		sm.role = role
		// reasoning spellings: first non-empty wins, in struct order.
		for _, key := range []string{"reasoning_content", "reasoning", "reasoning_text"} {
			if sp, f := findJSONMember(mObj, key); f {
				if !ccIsPlainStringSpan(clientBody, sp) {
					return nil, false
				}
				if sm.reasoning == "" {
					sm.reasoning = ccSpanDecodeString(clientBody, sp)
				}
			}
		}
		if sp, f := findJSONMember(mObj, "tool_call_id"); f {
			if !ccIsPlainStringSpan(clientBody, sp) {
				return nil, false
			}
			sm.toolCallID = ccSpanDecodeString(clientBody, sp)
		}
		if sp, f := findJSONMember(mObj, "name"); f {
			if !ccIsPlainStringSpan(clientBody, sp) {
				return nil, false
			}
			sm.name = ccSpanDecodeString(clientBody, sp)
		}
		// Content state: a plain string, or a non-string span that forces
		// the whole-body fallback. Null and absent content need no flag --
		// every role renders them as "".
		if sp, f := findJSONMember(mObj, "content"); f {
			sm.content = sp
			tok := clientBody[sp.Start:sp.End]
			switch {
			case tok[0] == '"':
				// Plainness is proven by the fused write below
				// (ccAppendSpanStringHTML); a decline there takes
				// the same whole-body slow path this probe used to.
				sm.isPlain = true
				sm.plainEmpty = ccPlainEmpty(sp)
			case len(tok) == 0 || string(tok) == "null":
			default:
				sm.isArrayFallback = true
			}
		}
		if role == ccRoleAssistant {
			if sp, f := findJSONMember(mObj, "tool_calls"); f {
				tok := string(clientBody[sp.Start:sp.End])
				if tok != "null" {
					var tcs []ccClientMessageToolCall
					if err := json.Unmarshal(clientBody[sp.Start:sp.End], &tcs); err != nil {
						// A malformed tool_calls shape: the original
						// decode would fail the whole request; decline
						// so the original error surfaces unchanged.
						return nil, false
					}
					sm.toolCalls = tcs
					for _, tc := range tcs {
						if tc.ID != "" {
							toolNameMap[tc.ID] = tc.Function.Name
						}
					}
				}
			}
		} else {
			if _, f := findJSONMember(mObj, "tool_calls"); f {
				// Non-assistant tool_calls are ignored by conversion;
				// decline only if malformed under the original decode.
				// The original struct decode validates the shape too.
				var probe []ccClientMessageToolCall
				if sp, _ := findJSONMember(mObj, "tool_calls"); sp.Start >= 0 {
					if string(clientBody[sp.Start:sp.End]) != "null" {
						if err := json.Unmarshal(clientBody[sp.Start:sp.End], &probe); err != nil {
							return nil, false
						}
					}
				}
			}
		}
		if role == ccRoleSystem || role == ccRoleDeveloper {
			if sm.isArrayFallback {
				return nil, false
			}
			// One block per non-empty plain string content, mirroring
			// ccSystemBlocks string/null/absent (empty text yields no
			// block).
			if sm.isPlain && !sm.plainEmpty {
				sysSpans = append(sysSpans, sm.content)
				sysWidth += sm.content.End - sm.content.Start
			}
			continue
		}
		// Session-id leading run is collected here, in msgs order, so the
		// assembly pass below never needs the decoded content copy.
		if lead {
			if sm.role == ccRoleAssistant || sm.role == ccRoleTool {
				lead = false
			} else if sm.isPlain && !sm.plainEmpty {
				sessUsers = append(sessUsers, ccSpanDecodeString(clientBody, sm.content))
			}
		}
		msgs = append(msgs, sm)
	}
	sc.members = mScratch
	// R83: splice sysJSON straight from the system content spans. The
	// emitted block is json.Marshal's []map[string]any shape with its key
	// order (cache_control, text, type), so the bytes match the map route
	// exactly: the "\n" join is inside the escaped string, only blocks
	// before the last carry it, and the prompt_cache_key marker lands on
	// the last block (the map route can never carry a marker here, because
	// spliced content parts never set cache_control).
	var sysJSON []byte
	if len(sysSpans) > 0 {
		sysJSON = make([]byte, 0, sysWidth+48*len(sysSpans)+64)
		sysJSON = append(sysJSON, '[')
		for i, sp := range sysSpans {
			if i > 0 {
				sysJSON = append(sysJSON, ',')
			}
			if i == len(sysSpans)-1 && promptCacheKey != "" {
				sysJSON = append(sysJSON, `{"cache_control":{"type":"ephemeral"},"text":`...)
			} else {
				sysJSON = append(sysJSON, `{"text":`...)
			}
			var sok bool
			if sysJSON, sok = ccAppendSpanStringHTMLJoin(sysJSON, clientBody, sp, i < len(sysSpans)-1 && sp.End-sp.Start > 2); !sok {
				return nil, false
			}
			sysJSON = append(sysJSON, `,"type":"text"}`...)
		}
		sysJSON = append(sysJSON, ']')
	}
	// R74: splice msgJSON from the decoded spans instead of building a
	// converted []any tree and marshaling it. The emitted key order is
	// the one json.Marshal gives those maps (alphabetical) and every
	// string is escaped the same way, so the bytes are identical to
	// json.Marshal(ccMessages) -- pinned by TestCCSpanMsgJSONMatchesMap.
	// No converted tree exists, so ccDeriveSessionID's inputs are
	// collected here (model is resolved at assembly time).
	// Capacity: the messages array span is the source of every emitted
	// byte, plus scaffolding per message. 48 bytes per message measured
	// SHORT by 503 bytes on the 161-message fixture, so append paid a
	// full doubling (a 300 KB memcpy plus a 377 KB block) per attempt;
	// 64 holds it with room for the role-key drift between the source
	// and emitted shapes. Sizing it at the span (not len(clientBody)/2)
	// still costs nothing on a tools-heavy one, whose message span is a
	// small slice of the request.
	msgJSON := make([]byte, 0, (msgsSpan.End-msgsSpan.Start)+64+64*len(elems))
	msgJSON = append(msgJSON, '[')
	for i := range msgs {
		sm := &msgs[i]
		if sm.isArrayFallback {
			return nil, false
		}
		if i > 0 {
			msgJSON = append(msgJSON, ',')
		}
		switch sm.role {
		case ccRoleAssistant:
			reasoning := sm.reasoning
			if reasoning == "" {
				reasoning = ccMissingReasoning
			}
			msgJSON = append(msgJSON, `{"content":[{"text":`...)
			msgJSON = ccAppendJSONStringHTML(msgJSON, reasoning)
			msgJSON = append(msgJSON, `,"type":"reasoning"}`...)
			if sm.isPlain && !sm.plainEmpty {
				msgJSON = append(msgJSON, `,{"text":`...)
				var wok bool
				if msgJSON, wok = ccAppendSpanStringHTML(msgJSON, clientBody, sm.content); !wok {
					return nil, false
				}
				msgJSON = append(msgJSON, `,"type":"text"}`...)
			}
			for _, tc := range sm.toolCalls {
				in, merr := json.Marshal(ccParseToolInput(tc.Function.Arguments))
				if merr != nil {
					return nil, false
				}
				msgJSON = append(msgJSON, `,{"input":`...)
				msgJSON = append(msgJSON, in...)
				msgJSON = append(msgJSON, `,"toolCallId":`...)
				msgJSON = ccAppendJSONStringHTML(msgJSON, tc.ID)
				msgJSON = append(msgJSON, `,"toolName":`...)
				msgJSON = ccAppendJSONStringHTML(msgJSON, tc.Function.Name)
				msgJSON = append(msgJSON, `,"type":"tool-call"}`...)
			}
			msgJSON = append(msgJSON, `],"role":"assistant"}`...)
		case ccRoleTool:
			name := toolNameMap[sm.toolCallID]
			if name == "" {
				name = sm.name
			}
			// Non-plain spans that reach here are null/absent only (array,
			// numeric and object spans decline via isArrayFallback above);
			// ccToolOutputValue maps both to "".
			msgJSON = append(msgJSON, `{"content":[{"output":{"type":"text","value":`...)
			if sm.isPlain {
				var wok bool
				if msgJSON, wok = ccAppendSpanStringHTML(msgJSON, clientBody, sm.content); !wok {
					return nil, false
				}
			} else {
				msgJSON = append(msgJSON, `""`...)
			}
			msgJSON = append(msgJSON, `},"toolCallId":`...)
			msgJSON = ccAppendJSONStringHTML(msgJSON, sm.toolCallID)
			msgJSON = append(msgJSON, `,"toolName":`...)
			msgJSON = ccAppendJSONStringHTML(msgJSON, name)
			msgJSON = append(msgJSON, `,"type":"tool-result"}],"role":"tool"}`...)
		default: // "user" and any unknown role, both converted to user
			// As for tool above: non-plain reaching here is null/absent,
			// both "" under ccStringContent.
			msgJSON = append(msgJSON, `{"content":[{"text":`...)
			if sm.isPlain {
				var wok bool
				if msgJSON, wok = ccAppendSpanStringHTML(msgJSON, clientBody, sm.content); !wok {
					return nil, false
				}
			} else {
				msgJSON = append(msgJSON, `""`...)
			}
			msgJSON = append(msgJSON, `,"type":"text"}],"role":"user"}`...)
		}
	}
	msgJSON = append(msgJSON, ']')

	// ccDeriveSessionID's system branch asserts params["system"] to
	// []any while every caller passes []map[string]any, so it never
	// hashes system texts (see the derive comment above
	// ccDeriveSessionIDFast). Leave the fast session's system nil to
	// match; sysJSON (spliced above) is the only system representation.
	parts := &ccEnvelopeParts{
		model:             model,
		systemBlocks:      nil,
		maxTokens:         ccMaxTokens(maxTok),
		temperature:       temperature,
		reasoningEffort:   reasoningEffort,
		thinking:          thinking,
		tools:             ccConvertTools(tools),
		toolChoice:        ccConvertToolChoice(toolChoiceRaw),
		parallelToolCalls: parallel,
		promptCacheKey:    promptCacheKey,
		fastSession:       &ccFastSession{users: sessUsers},
	}
	parts.msgJSON = msgJSON
	parts.sysJSON = sysJSON
	if cleared, ok := parts.toolChoice.(bool); ok && !cleared {
		parts.toolsJSON = []byte("[]")
	} else if b, err := json.Marshal(parts.tools); err == nil {
		parts.toolsJSON = b
	} else {
		parts.toolsJSON = []byte("[]")
	}
	return parts, true
}

// ccAppendJSONStringHTML appends s as a JSON string escaped the way
// json.Marshal escapes it (HTML escaping ON), so a spliced span is
// byte-identical to marshaling the same Go string. Clean ASCII runs are
// copied a word at a time (SWAR): a byte needs escaping iff it is a
// control byte, DEL, one of " \ < > &, or non-ASCII (the U+2028/29
// check); invalid UTF-8 delegates to json.Marshal above.
func ccAppendJSONStringHTML(dst []byte, s string) []byte {
	if !utf8.ValidString(s) {
		b, _ := json.Marshal(s)
		return append(dst, b...)
	}
	dst = append(dst, '"')
	start := 0
	i := 0
	for i < len(s) {
		if i+32 <= len(s) && ccWordsClean32(unsafe.Slice(unsafe.StringData(s[i:]), 32)) {
			i += 32
			continue
		}
		if i+8 <= len(s) && !ccWordNeedsEscape(binary.LittleEndian.Uint64(unsafe.Slice(unsafe.StringData(s[i:]), 8))) {
			i += 8
			continue
		}
		c := s[i]
		esc, n := ccJSONByteEscape(s, i, c)
		if esc == "" {
			i++
			continue
		}
		dst = append(dst, s[start:i]...)
		dst = append(dst, esc...)
		i += n
		start = i
	}
	dst = append(dst, s[start:]...)
	return append(dst, '"')
}

const (
	ccSWAROnes  = 0x0101010101010101
	ccSWARHighs = 0x8080808080808080
)

// ccWordNeedsEscape reports whether any byte of w is not plain printable
// ASCII outside the HTML-escaped set. SWAR has-zero / borrow tricks per
// class; false positives would only cost a byte loop, so the tests stay
// tight.
func ccWordNeedsEscape(w uint64) bool {
	return ccWordEscapeMask(w) != 0
}

// ccWordEscapeMask is the SWAR mask behind ccWordNeedsEscape: the high bit
// of every byte lane that needs escaping, zero when the whole word is
// plain. Splitting the mask out lets four independent words share one
// branch (ccWordsClean32), which the clean-skip loop of every string
// escaper walks mostly clean.
func ccWordEscapeMask(w uint64) uint64 {
	if w&ccSWARHighs != 0 {
		return 1 // >= 0x80
	}
	if ((w - 0x2020202020202020) &^ w & ccSWARHighs) != 0 {
		return 1 // < 0x20
	}
	// One fused mask over the six singleton sets (R80), the shape
	// scanJSONStringFact uses for its quote/backslash/control union.
	xq := w ^ 0x2222222222222222 // '"' broadcast
	xb := w ^ 0x5c5c5c5c5c5c5c5c // '\\' broadcast
	xl := w ^ 0x3c3c3c3c3c3c3c3c // '<' broadcast
	xg := w ^ 0x3e3e3e3e3e3e3e3e // '>' broadcast
	xa := w ^ 0x2626262626262626 // '&' broadcast
	xd := w ^ 0x7f7f7f7f7f7f7f7f // DEL broadcast
	hits := (((xq - ccSWAROnes) &^ xq) | ((xb - ccSWAROnes) &^ xb) |
		((xl - ccSWAROnes) &^ xl) | ((xg - ccSWAROnes) &^ xg) |
		((xa - ccSWAROnes) &^ xa) | ((xd - ccSWAROnes) &^ xd)) & ccSWARHighs
	return hits
}

// ccWordsClean32 reports whether the first 32 bytes of s need no escape.
// The single-word test is latency-bound on the subtract-and-mask chain;
// four words overlap here, and the loop that calls it pays one branch per
// 32 bytes instead of per 8.
func ccWordsClean32(s []byte) bool {
	m := ccWordEscapeMask(binary.LittleEndian.Uint64(s)) |
		ccWordEscapeMask(binary.LittleEndian.Uint64(s[8:])) |
		ccWordEscapeMask(binary.LittleEndian.Uint64(s[16:])) |
		ccWordEscapeMask(binary.LittleEndian.Uint64(s[24:]))
	return m == 0
}

// ccCtrlEscapes is the \u00XX escape for each control byte (\b/\f included,
// matching json.Marshal; \t/\n/\r are served by the switch above but listed
// so the table is complete).
var ccCtrlEscapes = [32]string{
	`\u0000`, `\u0001`, `\u0002`, `\u0003`, `\u0004`, `\u0005`, `\u0006`, `\u0007`,
	`\b`, `\t`, `\n`, `\u000b`, `\f`, `\r`, `\u000e`, `\u000f`,
	`\u0010`, `\u0011`, `\u0012`, `\u0013`, `\u0014`, `\u0015`, `\u0016`, `\u0017`,
	`\u0018`, `\u0019`, `\u001a`, `\u001b`, `\u001c`, `\u001d`, `\u001e`, `\u001f`,
}

// ccJSONByteEscape returns the json.Marshal escape for s[i] (or "" when
// the byte passes through) and how many bytes it consumes (3 for a
// U+2028/29 lead, else 1).
func ccJSONByteEscape(s string, i int, c byte) (string, int) {
	switch c {
	case '"':
		return `\"`, 1
	case '\\':
		return `\\`, 1
	case '\n':
		return `\n`, 1
	case '\r':
		return `\r`, 1
	case '\t':
		return `\t`, 1
	case '<':
		return `\u003c`, 1
	case '>':
		return `\u003e`, 1
	case '&':
		return `\u0026`, 1
	}
	if c < 0x20 {
		return ccCtrlEscapes[c], 1
	}
	if c == 0xe2 && i+2 < len(s) && s[i+1] == 0x80 && (s[i+2] == 0xa8 || s[i+2] == 0xa9) {
		if s[i+2] == 0xa8 {
			return `\u2028`, 3
		}
		return `\u2029`, 3
	}
	return "", 1
}

// ccDeriveSessionIDFast is ccDeriveSessionID for a span-spliced envelope
// (R74): same header precedence, same hash inputs, same output, without
// the converted tree the map form reads them from. System texts are
// deliberately not hashed: ccDeriveSessionID asserts
// params["system"] to []any but every caller passes
// []map[string]any, so that branch never runs -- hashing them here
// would make fast and slow paths derive different ids.
func ccDeriveSessionIDFast(clientHeaders map[string]string, apiKey, model string, fs *ccFastSession) string {
	for _, h := range []string{"x-session-id", "x-claude-code-session-id", "session_id"} {
		if v := clientHeaders[h]; len(v) >= 8 {
			return v
		}
	}
	h := sha256.New()
	h.Write([]byte(apiKey))
	h.Write([]byte{0})
	if model != "" {
		h.Write([]byte(model))
	}
	h.Write([]byte{0})
	for _, t := range fs.users {
		h.Write([]byte(t))
		h.Write([]byte{0})
	}
	sum := h.Sum(nil)[:16]
	sum[6] = (sum[6] & 0x0f) | 0x40
	sum[8] = (sum[8] & 0x3f) | 0x80
	return ccSessionUUID(sum)
}

// ccClientMessageToolCall mirrors one element of ccClientMessage.ToolCalls
// for the span fast path's isolated decode.
type ccClientMessageToolCall struct {
	ID       string `json:"id"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

// ccDataURLMediaType extracts the media type from a data: URL.
func ccDataURLMediaType(url string) string {
	if !strings.HasPrefix(url, "data:") {
		return ""
	}
	rest := url[5:]
	if i := strings.IndexAny(rest, ";,"); i >= 0 {
		return rest[:i]
	}
	return rest
}

// ccBodyModel extracts the logical model name from a client Chat
// Completions body, falling back to the endpoint's model when the
// body is unparseable. The response carries the name the client
// asked for, matching the Responses translator's behaviour.
func ccBodyModel(body []byte, fallback string) string {
	// The model is an 8-byte member at the head of the body: decoding the
	// whole conversation to read it was a full copy per streaming attempt.
	span, _, found, ok := scanTopLevelMember(body, "model")
	if ok {
		if m, ok := jsonStringValue(body, span, found); ok && m != "" {
			return m
		}
	}
	var partial struct {
		Model string `json:"model"`
	}
	if err := json.Unmarshal(body, &partial); err == nil && partial.Model != "" {
		return partial.Model
	}
	return fallback
}

// ccMaxTokens resolves the budget the envelope sends, following the
// reference's `Math.min(max_tokens || 64000, 200000)`: an absent OR an
// explicit-zero max_tokens means the default. A literal 0 would promise
// the upstream a budget of zero, i.e. a guaranteed empty completion that
// its own zero-output guard then rejects as a rate-limit-family failure.
func ccMaxTokens(p *int) int {
	v := 64000
	if p != nil && *p != 0 {
		v = *p
	}
	return ccMinInt(v, 200000)
}

func ccMinInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

// ── request headers ──────────────────────────────────────────────

// ccSlugifyProjectPath is the CLI's project-dir slug: lowercase, runs
// of non-alphanumerics collapsed to "-", trimmed, "root" if empty.
func ccSlugifyProjectPath(p string) string {
	s := strings.ToLower(p)
	var b strings.Builder
	lastDash := false
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
			b.WriteRune(r)
			lastDash = false
			continue
		}
		if !lastDash {
			b.WriteByte('-')
			lastDash = true
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return "root"
	}
	return out
}

// ccSetRequestHeaders applies the Command Code client headers to the
// generation request. They mirror the CLI's buildCommandAuthHeaders
// exactly; provider-level header overrides from the airouter config are
// applied afterwards and win.
func ccSetRequestHeaders(req *http.Request, apiKey, sessionID string) {
	req.Header.Set("User-Agent", "cli")
	req.Header.Set("x-command-code-version", ccProtocolVersion)
	req.Header.Set("x-cli-environment", "production")
	req.Header.Set("x-cli-surface", "cli")
	req.Header.Set("x-project-slug", ccSlugifyProjectPath(ccDeviceProjectDir()))
	req.Header.Set("x-taste-learning", "false")
	req.Header.Set("x-session-id", sessionID)
	// W3C traceparent: 00-<32 hex trace id>-<16 hex parent id>-01.
	req.Header.Set("traceparent", "00-"+ccRandomHex(16)+"-"+ccRandomHex(8)+"-01")
	if ccZDR() {
		req.Header.Set("x-cmd-zdr", "1")
	}
}

// ── NDJSON event model ───────────────────────────────────────────

type ccUsage struct {
	InputTokens       int `json:"inputTokens"`
	OutputTokens      int `json:"outputTokens"`
	CachedInputTokens int `json:"cachedInputTokens"`
}

type ccEventError struct {
	Message     string `json:"message"`
	Code        string `json:"code"`
	StatusCode  int    `json:"statusCode"`
	IsRetryable bool   `json:"isRetryable"`
}

// ccEvent is one NDJSON line from /v1/generate. Only the fields the
// translator consumes are decoded; the rest are ignored.
type ccEvent struct {
	Type         string          `json:"type"`
	Text         string          `json:"text"`
	Delta        string          `json:"delta"`
	ToolCallID   string          `json:"toolCallId"`
	ToolName     string          `json:"toolName"`
	Input        json.RawMessage `json:"input"`
	FinishReason string          `json:"finishReason"`
	Usage        *ccUsage        `json:"usage"`
	TotalUsage   *ccUsage        `json:"totalUsage"`
	Error        *ccEventError   `json:"error"`
	Message      string          `json:"message"`
}

// ccInputString renders a tool-call input as the wire string: a JSON
// string passes through, an object is re-marshalled compactly.
func ccInputString(raw json.RawMessage) string {
	if len(raw) == 0 {
		return "{}"
	}
	start := skipJSONSpace(raw, 0)
	if start >= len(raw) {
		return string(raw)
	}
	switch raw[start] {
	case '"':
		var s string
		if err := json.Unmarshal(raw, &s); err == nil {
			return s
		}
		return string(raw)
	case 'n':
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return ""
		}
		return string(raw)
	}
	end, ok := scanJSONValue(raw, start)
	if !ok || skipJSONSpace(raw, end) != len(raw) {
		return ccInputStringLegacy(raw)
	}
	if canonical, ok := ccCanonicalJSON(raw, start, end); ok {
		return string(canonical)
	}
	return ccInputStringLegacy(raw)
}

// ccInputBytes returns ccInputString's wire bytes: a JSON string
// decodes to its value bytes, null to empty, an object/array to its
// canonical compact form. The reader's tool chunk appends the bytes
// directly, so no []byte->string->[]byte trip remains (R98); the
// aggregate converts once, when the record is stored.
func ccInputBytes(raw json.RawMessage) []byte {
	if len(raw) == 0 {
		return []byte("{}")
	}
	start := skipJSONSpace(raw, 0)
	if start >= len(raw) {
		return []byte(string(raw))
	}
	switch raw[start] {
	case '"':
		var s string
		if err := json.Unmarshal(raw, &s); err == nil {
			return []byte(s)
		}
		return []byte(string(raw))
	case 'n':
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return nil
		}
		return []byte(string(raw))
	}
	end, ok := scanJSONValue(raw, start)
	if !ok || skipJSONSpace(raw, end) != len(raw) {
		return []byte(ccInputStringLegacy(raw))
	}
	if canonical, ok := ccCanonicalJSON(raw, start, end); ok {
		return canonical
	}
	return []byte(ccInputStringLegacy(raw))
}

// ccInputAppend is ccInputBytes that appends into dst instead of
// allocating: the reader's tool-call path reuses one scratch buffer, so
// a whole stream of tool calls costs no per-call allocation (R99). The
// returned bytes are valid until the next ccInputAppend call.
func ccInputAppend(dst []byte, raw json.RawMessage) []byte {
	if len(raw) == 0 {
		return append(dst, '{', '}')
	}
	start := skipJSONSpace(raw, 0)
	if start >= len(raw) {
		return append(dst, raw...)
	}
	switch raw[start] {
	case '"':
		// unescapeJSONStringInto appends the decoded value onto dst, so the
		// returned slice is already dst extended -- return it, do not copy.
		if d, ok := appendJSONStringInto(dst, raw, start); ok {
			return d
		}
		return append(dst, raw...)
	case 'n':
		if bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
			return dst
		}
		return append(dst, raw...)
	}
	end, ok := scanJSONValue(raw, start)
	if !ok || skipJSONSpace(raw, end) != len(raw) {
		return append(dst, ccInputStringLegacy(raw)...)
	}
	out, ok := appendCCCanonicalJSON(dst, raw, start, end)
	if !ok {
		return append(dst, ccInputStringLegacy(raw)...)
	}
	return out
}

// appendJSONStringInto decodes the JSON string at raw[start] and appends
// its value bytes to dst. It declines exactly the forms the decoder
// rejects: a non-string value, an unterminated string, trailing garbage.
func appendJSONStringInto(dst []byte, raw json.RawMessage, start int) ([]byte, bool) {
	_, _, end, ok := fastJSONString(raw, start)
	if !ok || skipJSONSpace(raw, end) != len(raw) {
		return nil, false
	}
	return unescapeJSONStringInto(dst, raw, start, end)
}

func ccInputStringLegacy(raw json.RawMessage) string {
	var v any
	if err := json.Unmarshal(raw, &v); err != nil {
		return string(raw)
	}
	b, _ := json.Marshal(v)
	return string(b)
}

// ccCanonicalJSON emits the exact bytes json.Marshal produces after
// decoding into any, without building the decoded value. It declines
// (ok=false) for every shape where the span walk might not be an exact
// oracle; callers then use the legacy decode+marshal path.
//
// The emitted form is Marshal's:
//   - object members sorted by decoded key, duplicates resolved to the
//     last value;
//   - strings HTML-escaped (<, >, &) with U+2028/U+2029 escaped;
//   - numbers normalized through float64.
func ccCanonicalJSON(body []byte, start, end int) ([]byte, bool) {
	if start < 0 || end > len(body) || start >= end {
		return nil, false
	}
	out := make([]byte, 0, end-start+16)
	out, ok := appendCCCanonicalJSON(out, body, start, end)
	if !ok {
		return nil, false
	}
	return out, true
}

func appendCCCanonicalJSON(out, body []byte, start, end int) ([]byte, bool) {
	if start < 0 || end > len(body) || start >= end {
		return nil, false
	}
	switch body[start] {
	case '"':
		if bytes.IndexByte(body[start:end], '\\') < 0 {
			if !utf8.Valid(body[start+1 : end-1]) {
				return nil, false
			}
			return appendCCJSONStringHTML(out, body[start+1:end-1]), true
		}
		s, ok := unescapeJSONStringSpan(body, start, end)
		if !ok {
			return nil, false
		}
		return appendCCJSONStringHTML(out, []byte(s)), true
	case '{':
		obj, ok := scanJSONObjectAt(body, start, nil)
		if !ok || obj.End+1 != end {
			return nil, false
		}
		if len(obj.Spans) == 0 {
			return append(out, "{}"...), true
		}
		type member struct {
			key string
			val jsonSpan
		}
		members := make([]member, 0, len(obj.Spans))
		seen := make(map[string]int, len(obj.Spans))
		for _, sp := range obj.Spans {
			key := string(sp.Key)
			if idx, dup := seen[key]; dup {
				members[idx].val = sp
				continue
			}
			seen[key] = len(members)
			members = append(members, member{key: key, val: sp})
		}
		sort.Slice(members, func(i, j int) bool { return members[i].key < members[j].key })
		out = append(out, '{')
		for i, m := range members {
			if i > 0 {
				out = append(out, ',')
			}
			out = appendCCJSONStringHTML(out, []byte(m.key))
			out = append(out, ':')
			var ok bool
			out, ok = appendCCCanonicalJSON(out, body, m.val.Start, m.val.End)
			if !ok {
				return nil, false
			}
		}
		return append(out, '}'), true
	case '[':
		elems, ok := jsonArrayElements(body, jsonSpan{Start: start, End: end})
		if !ok {
			return nil, false
		}
		out = append(out, '[')
		for i, el := range elems {
			if i > 0 {
				out = append(out, ',')
			}
			var ok bool
			out, ok = appendCCCanonicalJSON(out, body, el.Start, el.End)
			if !ok {
				return nil, false
			}
		}
		return append(out, ']'), true
	case 't':
		if string(body[start:end]) != "true" {
			return nil, false
		}
		return append(out, "true"...), true
	case 'f':
		if string(body[start:end]) != "false" {
			return nil, false
		}
		return append(out, "false"...), true
	case 'n':
		if string(body[start:end]) != "null" {
			return nil, false
		}
		return append(out, "null"...), true
	default:
		f, err := strconv.ParseFloat(string(body[start:end]), 64)
		if err != nil {
			return nil, false
		}
		// json.Marshal uses 'f' for magnitudes in [1e-6, 1e21) and 'e'
		// otherwise (with exponent cleanup); strconvAppendFloat matches.
		return appendCCJSONNumber(out, f), true
	}
}

// appendCCJSONStringHTML appends s as a JSON string with encoding/json's
// HTML escaping on: the same wire bytes json.Marshal emits here.
func appendCCJSONStringHTML(out, s []byte) []byte {
	out = append(out, '"')
	for i := 0; i < len(s); i++ {
		if b := s[i]; b < utf8.RuneSelf {
			switch b {
			case '"', '\\':
				out = append(out, '\\', b)
			case '\n':
				out = append(out, '\\', 'n')
			case '\r':
				out = append(out, '\\', 'r')
			case '\t':
				out = append(out, '\\', 't')
			case '<':
				out = append(out, '\\', 'u', '0', '0', '3', 'c')
			case '>':
				out = append(out, '\\', 'u', '0', '0', '3', 'e')
			case '&':
				out = append(out, '\\', 'u', '0', '0', '2', '6')
			default:
				if b < 0x20 {
					out = append(out, '\\', 'u', '0', '0', hexDigit[b>>4], hexDigit[b&0xF])
				} else {
					out = append(out, b)
				}
			}
			continue
		}
		r, size := utf8.DecodeRune(s[i:])
		if r == utf8.RuneError && size == 1 {
			out = append(out, '\\', 'u', 'f', 'f', 'f', 'd')
			i++
			continue
		}
		if r == '\u2028' || r == '\u2029' {
			out = append(out, '\\', 'u', '2', '0', '2', hexDigit[r&0xF])
			i += size - 1
			continue
		}
		out = append(out, s[i:i+size]...)
		i += size - 1
	}
	return append(out, '"')
}

// appendCCJSONNumber emits f exactly as encoding/json marshals a float64
// decoded into any.
func appendCCJSONNumber(out []byte, f float64) []byte {
	abs := f
	if abs < 0 {
		abs = -abs
	}
	fmtByte := byte('f')
	if abs != 0 && (abs < 1e-6 || abs >= 1e21) {
		fmtByte = 'e'
	}
	out = strconv.AppendFloat(out, f, fmtByte, -1, 64)
	if fmtByte == 'e' {
		// strconv pads a one-digit exponent ("e-05"); Marshal cleans
		// it to "e-5". The mantissa may end at the 'e'.
		n := len(out)
		if n >= 4 && out[n-4] == 'e' && out[n-3] == '-' && out[n-2] == '0' {
			out[n-2] = out[n-1]
			out = out[:n-1]
		} else if n >= 3 && out[n-3] == 'e' && out[n-2] == '0' {
			out[n-2] = out[n-1]
			out = out[:n-1]
		}
	}
	return out
}

// ── finish-reason mapping ────────────────────────────────────────

// ccMapFinishReason maps an upstream finish reason to the internal
// vocabulary, aligned with the CLI's normalizeStopReason2 /
// isNetworkFailureFinish. Unknown values pass through unchanged.
func ccMapFinishReason(reason string) string {
	r := strings.ToLower(strings.TrimSpace(reason))
	switch {
	case r == "":
		return "stop"
	case r == "tool-calls" || r == "tool_calls" || r == "tool_use":
		return "tool_calls"
	case r == "length" || r == "max_tokens" || r == "max_output_tokens" || r == "model_context_window_exceeded":
		return "length"
	case r == "error" || ccNetworkErrorRe.MatchString(r):
		return "upstream_error"
	default:
		return r
	}
}

var ccNetworkErrorRe = regexp.MustCompile(`^(?:network|connection|upstream)[-_\s]?error$`)

// ccOpenAIFinishReasons is the set of finish_reason values a strict
// OpenAI client will accept.
var ccOpenAIFinishReasons = map[string]bool{
	"stop": true, "length": true, "tool_calls": true,
	"content_filter": true, "function_call": true,
}

// ccToOpenAIFinishReason maps the internal vocabulary to a value safe
// to emit to an OpenAI client. upstream_error is preserved (the caller
// turns it into a retryable failure); pause_turn becomes length;
// anything else unknown becomes stop.
func ccToOpenAIFinishReason(reason string) string {
	switch {
	case reason == "pause_turn":
		return "length"
	case reason == "upstream_error":
		return reason
	case ccOpenAIFinishReasons[reason]:
		return reason
	default:
		return "stop"
	}
}

// ccNormalizeUsage zeroes the input/cached counters when there is no
// output, so a provider that reports a finish with zero output tokens
// cannot bill phantom input tokens.
func ccNormalizeUsage(u *ccUsage) {
	if u == nil {
		return
	}
	if u.OutputTokens == 0 {
		u.InputTokens = 0
		u.CachedInputTokens = 0
	}
}

// ── stream translator (NDJSON -> Chat Completions SSE) ───────────

// ccStreamToChatReader translates the CC NDJSON event stream into
// Chat Completions SSE on the fly, so the downstream streamSSE --
// buffering-until-first-content, tool-call coalescing, [DONE] framing,
// usage extraction -- works unchanged. It is an io.Reader, the same
// shape as newResponsesSSEToChatReader.
type ccStreamToChatReader struct {
	src     io.Reader
	model   string
	created int64
	id      string

	carry     []byte
	pend      []byte
	pendOff   int
	done      bool
	firstDone bool

	chunkIndex    int
	toolCallIndex int
	sawFinish     bool
	finishReason  string
	usage         *ccUsage
	// outputTokens is the output-token count the upstream last
	// reported (finish-step / finish usage). It feeds the
	// zero-output guard below.
	outputTokens int
	// scanScratch backs the per-line root scan in translateLineFast;
	// reused across lines so the spans slice grows once per stream.
	scanScratch []jsonSpan
	// argScratch backs the canonical tool-call argument bytes:
	// ccInputAppend appends one call's args and the chunk emitter escapes
	// them straight into pend, so no per-call allocation remains (R99).
	argScratch []byte
	// tail is the per-reader chunk envelope tail: everything past the
	// created timestamp is fixed for the life of the reader, so it is
	// assembled once instead of re-appended per chunk (R99).
	tail []byte
}

func newCCStreamToChatReader(src io.Reader, model string, created int64) *ccStreamToChatReader {
	return &ccStreamToChatReader{
		src:        src,
		model:      model,
		created:    created,
		id:         "chatcmpl-" + ccRandomHex(6),
		pend:       make([]byte, 0, 512),
		argScratch: make([]byte, 0, 256),
	}
}

// buildTail assembles r.tail lazily: the chunk envelope tail every delta
// carries after the created timestamp (R99).
func (r *ccStreamToChatReader) buildTail() []byte {
	if r.tail != nil {
		return r.tail
	}
	t := r.tail
	t = append(t, `,"id":`...)
	t = appendJSONString(t, r.id)
	t = append(t, `,"model":`...)
	t = appendJSONString(t, r.model)
	t = append(t, `,"object":"chat.completion.chunk"`...)
	r.tail = t
	return t
}

func (r *ccStreamToChatReader) Read(p []byte) (int, error) {
	for len(r.pend)-r.pendOff == 0 {
		if r.pendOff > 0 {
			// Fully drained: recycle the backing for the next round so
			// the direct emitters' appends reuse its capacity instead of
			// re-growing and re-zeroing it every pump (R98).
			r.pend = r.pend[:0]
			r.pendOff = 0
		}
		if r.done {
			return 0, io.EOF
		}
		if err := r.pump(); err != nil {
			return 0, err
		}
	}
	n := copy(p, r.pend[r.pendOff:])
	r.pendOff += n
	return n, nil
}

func (r *ccStreamToChatReader) pump() error {
	if r.pendOff > 0 {
		// Compact the unread remainder to the front once per round: a
		// Read that only partially drained leaves the offset advanced,
		// and appending behind that offset would re-allocate the live
		// bytes on every grow (R98).
		r.pend = append(r.pend[:0], r.pend[r.pendOff:]...)
		r.pendOff = 0
	}
	bufp := pumpBufPool.Get().(*[]byte)
	buf := *bufp
	defer pumpBufPool.Put(bufp)
	n, err := r.src.Read(buf)
	if n > 0 {
		r.carry = append(r.carry, buf[:n]...)
		// Every translation appends straight into pend in line order:
		// the span path (translateLineFast) emits there directly and
		// the decode path (translateLineDecode) still returns a chunk,
		// which is appended here -- no per-pump copy for either (R98).
		produced := false
		consumed := false
		for {
			idx := bytes.IndexByte(r.carry, '\n')
			if idx < 0 {
				break
			}
			line := bytes.TrimRight(r.carry[:idx], "\r")
			r.carry = r.carry[idx+1:]
			consumed = true
			if r.translateLine(line) {
				produced = true
			}
		}
		if consumed && len(r.carry) > 0 {
			// Compact a partially consumed carry to the front so the
			// backing does not pin every byte ever read (R96);
			// lines already extracted were copied out by translateLine.
			r.carry = append(r.carry[:0], r.carry...)
		}
		if produced || len(r.pend) > 0 {
			return nil
		}
	}
	if err != nil {
		r.done = true
		// A final line that arrived without a trailing newline.
		if tail := bytes.TrimRight(r.carry, "\r"); len(tail) > 0 {
			r.carry = nil
			if r.translateLine(tail) {
				return nil
			}
		}
		// The stream ended. If it never reached a finish event the
		// upstream truncated the response: report it as a retryable
		// upstream error so the fallback walk can pick the next model
		// (only effective before any content was flushed downstream).
		if !r.sawFinish {
			r.appendErrorChunk("Upstream stream ended without a completion finish (no finish event) — response was truncated")
			return nil
		}
		// Zero-output guard: a finish that reports no output tokens is
		// an empty response, which the upstream treats as a
		// rate-limit-family failure -- the same guard the reference
		// proxy applies and the non-streaming aggregator
		// (ccAggregateStream) enforces. It only fires before any chunk
		// was emitted: once text or a tool call has gone out, the
		// stream is committed to the client and an error event would
		// truncate a delivered response.
		if r.chunkIndex == 0 && r.toolCallIndex == 0 && r.outputTokens == 0 {
			r.appendErrorChunk("Empty response from upstream (zero output tokens)")
			return nil
		}
		if !r.firstDone {
			r.firstDone = true
			r.pend = append(r.pend, []byte("data: [DONE]\n\n")...)
			return nil
		}
	}
	return nil
}

// translateLine reports whether it produced output -- the span fast
// path writes into r.pend itself, the decode path still returns a chunk
// that pump appends. true means "the chunk, if any, is already in
// pend" (R98).
func (r *ccStreamToChatReader) translateLine(line []byte) bool {
	trimmed := bytes.TrimSpace(line)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("[DONE]")) || trimmed[0] == ':' {
		return false
	}
	// The CC stream is bare NDJSON; tolerate a `data:` prefix so an
	// SSE-framed upstream works too.
	if bytes.HasPrefix(trimmed, []byte("data:")) {
		trimmed = bytes.TrimSpace(trimmed[5:])
	}
	if r.translateLineFast(trimmed) {
		return true
	}
	if chunk := r.translateLineDecode(trimmed); len(chunk) > 0 {
		r.pend = append(r.pend, chunk...)
		return true
	}
	return false
}

// translateLineDecode is the ccEvent decode path, kept for every shape
// the span walk declines. It returns a chunk (nil for the no-op kinds),
// which the caller appends to pend.
func (r *ccStreamToChatReader) translateLineDecode(trimmed []byte) []byte {
	var ev ccEvent
	if err := json.Unmarshal(trimmed, &ev); err != nil || ev.Type == "" {
		return nil
	}

	switch ev.Type {
	case "text-delta":
		text := ev.Text
		if text == "" {
			text = ev.Delta
		}
		if text == "" {
			return nil
		}
		withRole := r.chunkIndex == 0
		r.chunkIndex++
		return r.chunkContent(text, withRole)

	case "reasoning-delta":
		if ev.Text == "" {
			return nil
		}
		withRole := r.chunkIndex == 0
		r.chunkIndex++
		return r.chunkReasoning(ev.Text, withRole)

	case "tool-call":
		id := ev.ToolCallID
		if id == "" {
			id = "call_" + strconv.FormatInt(time.Now().UnixMilli(), 10) + "_" + strconv.Itoa(r.toolCallIndex)
		}
		// The index counts tool calls, not chunks: OpenAI clients
		// group deltas by it, so a call issued after text deltas
		// must still start at 0. The reference proxy keeps a
		// dedicated toolCallIndex counter for exactly this reason;
		// reusing the chunk counter would mis-index every call
		// that follows content.
		first := r.chunkIndex == 0
		idx := r.toolCallIndex
		r.chunkIndex++
		r.toolCallIndex++
		return r.chunkToolCall(id, ev.ToolName, ccInputString(ev.Input), idx, first)

	case "finish-step":
		r.sawFinish = true
		if ev.FinishReason != "" {
			r.finishReason = ccMapFinishReason(ev.FinishReason)
		}
		if ev.Usage != nil {
			r.usage = ev.Usage
			r.outputTokens = ev.Usage.OutputTokens
		}
		return nil

	case "finish":
		r.sawFinish = true
		reason := ccToOpenAIFinishReason(ccMapFinishReason(ccFirstNonEmpty(ev.FinishReason, r.finishReason, "stop")))
		u := ev.TotalUsage
		if u == nil {
			u = r.usage
		}
		if u != nil {
			r.outputTokens = u.OutputTokens
		}
		ccNormalizeUsage(u)
		if reason == "upstream_error" {
			// A connection-failure finish is a retryable truncation, not
			// a clean end: surface it as an error event so the caller can
			// fall back (or, if content already flowed, terminate cleanly).
			return r.errorChunk("provider reported an upstream connection failure")
		}
		return r.chunkFinish(reason, u)

	case "error":
		// The upstream event also carries statusCode / code / isRetryable
		// (ccEventError). They are deliberately NOT turned into a status
		// here: a mid-stream error event reaches the router as an ordinary
		// statusless failure (ExtractSSEError -> RecordErrorFromError), which
		// demotes the endpoint by one error. That is a pinned policy -- a
		// failure type deciding its own penalty is what
		// cooldown_classification_test.go
		// TestASSEErrorTakesTheTransientPath exists to prevent.
		msg := ev.Message
		if ev.Error != nil && ev.Error.Message != "" {
			msg = ev.Error.Message
		}
		if msg == "" {
			msg = "Unknown error"
		}
		return r.errorChunk(msg)

	default:
		// text-start, reasoning-start, start, start-step, reasoning-end,
		// provider-metadata, tool-input-*, tool-error, text-end: no
		// user-visible content.
		return nil
	}
}

// translateLineFast handles the text/reasoning/no-op event kinds from
// spans instead of a full ccEvent decode (R94). handled=false declines
// to the decode below for every shape the span walk cannot prove
// identical: a duplicated "type", an escaped key anywhere, a field
// the branch reads that is not a decodable string, or a root that is
// not a single object.
//
// The *Bytes emitters append the translated chunk straight into r.pend
// (R98): the value views alias the line, which stays valid until the
// next read, so no per-chunk allocation and no pump copy remain.
// handled=true means "the chunk, if any, is already in pend".
func (r *ccStreamToChatReader) translateLineFast(line []byte) bool {
	root, ok := scanJSONObjectScratch(line, r.scanScratch)
	r.scanScratch = root.Spans
	if !ok || hasEscapedKey(line, root) || countJSONMember(root, "type") != 1 {
		return false
	}
	typ, ok := ccSpanString(line, root, "type")
	if !ok {
		return false
	}
	switch typ {
	case "text-delta":
		text, ok := ccSpanBytes(line, root, "text")
		if !ok {
			return false
		}
		if len(text) == 0 {
			text, ok = ccSpanBytes(line, root, "delta")
			if !ok {
				return false
			}
		}
		if len(text) == 0 {
			return true
		}
		withRole := r.chunkIndex == 0
		r.chunkIndex++
		r.chunkContentBytes(text, withRole)
		return true
	case "reasoning-delta":
		text, ok := ccSpanBytes(line, root, "text")
		if !ok {
			return false
		}
		if len(text) == 0 {
			return true
		}
		withRole := r.chunkIndex == 0
		r.chunkIndex++
		r.chunkReasoningBytes(text, withRole)
		return true
	case "tool-call":
		idB, ok := ccSpanBytes(line, root, "toolCallId")
		if !ok {
			return false
		}
		nameB, ok := ccSpanBytes(line, root, "toolName")
		if !ok {
			return false
		}
		var id, name []byte
		if len(idB) == 0 {
			id = []byte("call_" + strconv.FormatInt(time.Now().UnixMilli(), 10) + "_" + strconv.Itoa(r.toolCallIndex))
		} else {
			id = idB
		}
		name = nameB
		// The index counts tool calls, not chunks: OpenAI clients
		// group deltas by it, so a call issued after text deltas
		// must still start at 0. The reference proxy keeps a
		// dedicated toolCallIndex counter for exactly this reason;
		// reusing the chunk counter would mis-index every call
		// that follows content.
		inputSpan, hasInput := findJSONMember(root, "input")
		var input json.RawMessage
		if hasInput {
			input = json.RawMessage(line[inputSpan.Start:inputSpan.End])
		}
		r.argScratch = ccInputAppend(r.argScratch[:0], input)
		first := r.chunkIndex == 0
		idx := r.toolCallIndex
		r.chunkIndex++
		r.toolCallIndex++
		r.chunkToolCallBytes(id, name, r.argScratch, idx, first)
		return true
	case "finish-step":
		fr, ok := ccSpanString(line, root, "finishReason")
		if !ok {
			return false
		}
		usage, present, ok := ccSpanUsage(line, root, "usage")
		if !ok {
			return false
		}
		r.sawFinish = true
		if fr != "" {
			r.finishReason = ccMapFinishReason(fr)
		}
		if present {
			u := usage
			r.usage = &u
			r.outputTokens = u.OutputTokens
		}
		return true
	case "finish":
		fr, ok := ccSpanString(line, root, "finishReason")
		if !ok {
			return false
		}
		usage, present, ok := ccSpanUsage(line, root, "totalUsage")
		if !ok {
			return false
		}
		r.sawFinish = true
		reason := ccToOpenAIFinishReason(ccMapFinishReason(ccFirstNonEmpty(fr, r.finishReason, "stop")))
		var u *ccUsage
		if present {
			uu := usage
			u = &uu
		} else {
			u = r.usage
		}
		if u != nil {
			r.outputTokens = u.OutputTokens
		}
		ccNormalizeUsage(u)
		if reason == "upstream_error" {
			// A connection-failure finish is a retryable truncation, not
			// a clean end: surface it as an error event so the caller can
			// fall back (or, if content already flowed, terminate cleanly).
			r.appendErrorChunk("provider reported an upstream connection failure")
			return true
		}
		r.appendChunkFinish(reason, u)
		return true
	case "error":
		topMsg, ok := ccSpanBytes(line, root, "message")
		if !ok {
			return false
		}
		var errMsg []byte
		hasErr := false
		if errSpan, found := findJSONMember(root, "error"); found {
			i := skipJSONSpace(line, errSpan.Start)
			if i >= errSpan.End {
				return false
			}
			if line[i] == 'n' {
				if string(line[errSpan.Start:errSpan.End]) != "null" {
					return false
				}
			} else if line[i] == '{' {
				hasErr = true
				em, _, ok2 := ccSpanErrorBFields(line, errSpan)
				if !ok2 {
					return false
				}
				errMsg = em
			} else {
				return false
			}
		}
		if hasErr && len(errMsg) > 0 {
			r.appendErrorChunkBytes(errMsg)
		} else if len(topMsg) > 0 {
			r.appendErrorChunkBytes(topMsg)
		} else {
			r.appendErrorChunk("Unknown error")
		}
		return true
	default:
		// text-start, reasoning-start, start, start-step, reasoning-end,
		// provider-metadata, tool-input-*, tool-error, text-end: no
		// user-visible content. A line with no "type" member reads ""
		// here and the decode declines it the same way (ev.Type=="").
		return true
	}
}

// aggregateLineFast is translateLineFast's twin for ccAggregateStream:
// text/reasoning deltas folded from spans, no-op kinds skipped, and
// tool-call/finish-step/finish state recorded from spans (R95).
// handled=false declines to the ccEvent decode.
func aggregateLineFast(line []byte, st *ccAggState, scratch *[]jsonSpan) bool {
	root, ok := scanJSONObjectScratch(line, *scratch)
	*scratch = root.Spans
	if !ok || hasEscapedKey(line, root) || countJSONMember(root, "type") != 1 {
		return false
	}
	typ, ok := ccSpanString(line, root, "type")
	if !ok {
		return false
	}
	switch typ {
	case "text-delta":
		text, ok := ccSpanBytes(line, root, "text")
		if !ok {
			return false
		}
		if len(text) == 0 {
			text, ok = ccSpanBytes(line, root, "delta")
			if !ok {
				return false
			}
		}
		st.fullText.Write(text)
		return true
	case "reasoning-delta":
		text, ok := ccSpanBytes(line, root, "text")
		if !ok {
			return false
		}
		st.reasoningText.Write(text)
		return true
	case "tool-call":
		id, ok := ccSpanBytes(line, root, "toolCallId")
		if !ok {
			return false
		}
		name, ok := ccSpanBytes(line, root, "toolName")
		if !ok {
			return false
		}
		if len(id) == 0 {
			id = []byte("call_" + ccRandomHex(6))
		}
		inputSpan, hasInput := findJSONMember(root, "input")
		var input json.RawMessage
		if hasInput {
			input = json.RawMessage(line[inputSpan.Start:inputSpan.End])
		}
		st.toolCalls = append(st.toolCalls, ccAggToolCall{id: string(id), name: string(name), arguments: string(ccInputBytes(input))})
		return true
	case "finish-step":
		fr, ok := ccSpanString(line, root, "finishReason")
		if !ok {
			return false
		}
		usage, present, ok := ccSpanUsage(line, root, "usage")
		if !ok {
			return false
		}
		st.sawFinish = true
		if fr != "" {
			st.finishReason = ccMapFinishReason(fr)
		}
		if present {
			u := usage
			st.usage = &u
		}
		return true
	case "finish":
		fr, ok := ccSpanString(line, root, "finishReason")
		if !ok {
			return false
		}
		usage, present, ok := ccSpanUsage(line, root, "totalUsage")
		if !ok {
			return false
		}
		st.sawFinish = true
		if fr != "" {
			st.finishReason = ccMapFinishReason(fr)
		}
		if present {
			u := usage
			st.usage = &u
		}
		return true
	case "error":
		topMsg, ok := ccSpanBytes(line, root, "message")
		if !ok {
			return false
		}
		errMsg := []byte(nil)
		errStatus := 0
		hasErr := false
		if errSpan, found := findJSONMember(root, "error"); found {
			i := skipJSONSpace(line, errSpan.Start)
			if i >= errSpan.End {
				return false
			}
			if line[i] == 'n' {
				if string(line[errSpan.Start:errSpan.End]) != "null" {
					return false
				}
			} else if line[i] == '{' {
				hasErr = true
				em, es, ok2 := ccSpanErrorBFields(line, errSpan)
				if !ok2 {
					return false
				}
				errMsg = em
				errStatus = es
			} else {
				return false
			}
		}
		msg := string(topMsg)
		if hasErr && len(errMsg) > 0 {
			msg = string(errMsg)
		}
		if msg == "" {
			msg = "Unknown CC error"
		}
		st.upstreamError = msg
		st.upstreamErrorStatus = errStatus
		return true
	default:
		return true
	}
}

// ccAggState is ccAggregateStream's accumulation state, factored so the
// span fast path and the decode path share one record (R95).
type ccAggState struct {
	fullText            strings.Builder
	reasoningText       strings.Builder
	toolCalls           []ccAggToolCall
	sawFinish           bool
	finishReason        string
	usage               *ccUsage
	upstreamError       string
	upstreamErrorStatus int
}

// ccSpanString reads member name from root as a string: absent or null
// reads "" (the decoder's zero value); a decodable string reads its
// value; anything else declines.
func ccSpanString(line []byte, root jsonObject, name string) (string, bool) {
	span, found := findJSONMember(root, name)
	if !found {
		return "", true
	}
	return spanStringValue(line, span)
}

// ccSpanBytes reads member name from root as bytes: absent or null
// reads nil (the decoder's zero value); a decodable string reads its
// decoded value; anything else declines. An unescaped value views
// line (zero-copy); an escaped value decodes into a fresh allocation.
// Callers fold it immediately: into the reader's chunk (copied out
// before the next read) or the aggregate's builders -- never retained
// past the line walk, so the view is safe (R98).
func ccSpanBytes(line []byte, root jsonObject, name string) ([]byte, bool) {
	span, found := findJSONMember(root, name)
	if !found {
		return nil, true
	}
	if span.Start >= len(line) {
		return nil, false
	}
	if line[span.Start] == 'n' {
		if span.End-span.Start == 4 && string(line[span.Start:span.End]) == "null" {
			return nil, true
		}
		return nil, false
	}
	if line[span.Start] != '"' {
		return nil, false
	}
	text, escaped, end, ok := fastJSONString(line, span.Start)
	if !ok || end != span.End {
		return nil, false
	}
	if !escaped {
		return text, true
	}
	b, uok := unescapeJSONStringBytes(line, span.Start, end)
	if !uok {
		return nil, false
	}
	return b, true
}

// ccSpanErrorFields reads the message and statusCode members of a CC
// error object span. Absent members read their zero values; an escaped
// key, a non-string message, or a non-integer statusCode declines the
// whole object (the decoder would error the line).
func ccSpanErrorFields(line []byte, span jsonSpan) (string, int, bool) {
	obj, ok := spanObjectForKeyScan(line, span)
	if !ok {
		return "", 0, false
	}
	msg := ""
	status := 0
	for _, sp := range obj.Spans {
		switch {
		case spanKeyEq(sp.Key, "message"):
			s, sok := spanStringValue(line, sp)
			if !sok {
				return "", 0, false
			}
			msg = s
		case spanKeyEq(sp.Key, "statusCode"):
			n, nok := parseSmallInt(line[sp.Start:sp.End])
			if !nok {
				return "", 0, false
			}
			status = n
		}
	}
	return msg, status, true
}

// ccSpanErrorBFields is ccSpanErrorFields' byte-native twin: the
// nested message as bytes (viewing line, or a fresh decode when
// escaped) instead of a materialized string (R98). Same guards and
// verdicts.
func ccSpanErrorBFields(line []byte, span jsonSpan) ([]byte, int, bool) {
	obj, ok := spanObjectForKeyScan(line, span)
	if !ok {
		return nil, 0, false
	}
	msg := []byte(nil)
	status := 0
	for _, sp := range obj.Spans {
		switch {
		case spanKeyEq(sp.Key, "message"):
			b, bok := ccSpanMemberBytes(line, sp)
			if !bok {
				return nil, 0, false
			}
			msg = b
		case spanKeyEq(sp.Key, "statusCode"):
			n, nok := parseSmallInt(line[sp.Start:sp.End])
			if !nok {
				return nil, 0, false
			}
			status = n
		}
	}
	return msg, status, true
}

// ccSpanMemberBytes decodes one member span's string value as bytes:
// null -> nil, an unescaped string views line, an escaped one decodes
// into a fresh allocation. Anything else declines.
func ccSpanMemberBytes(line []byte, span jsonSpan) ([]byte, bool) {
	if span.Start < 0 || span.End > len(line) || span.Start >= span.End {
		return nil, false
	}
	if line[span.Start] == 'n' {
		if span.End-span.Start == 4 && string(line[span.Start:span.End]) == "null" {
			return nil, true
		}
		return nil, false
	}
	if line[span.Start] != '"' {
		return nil, false
	}
	text, escaped, end, ok := fastJSONString(line, span.Start)
	if !ok || end != span.End {
		return nil, false
	}
	if !escaped {
		return text, true
	}
	b, uok := unescapeJSONStringBytes(line, span.Start, end)
	if !uok {
		return nil, false
	}
	return b, true
}

// spanObjectForKeyScan walks the object at span and rejects it when
// carries escaped member keys -- ccSpanErrorFields's header moves
// here so both forms share one guard (R98).
func spanObjectForKeyScan(line []byte, span jsonSpan) (jsonObject, bool) {
	i := skipJSONSpace(line, span.Start)
	if i >= span.End || line[i] != '{' {
		return jsonObject{}, false
	}
	obj, ok := scanJSONObjectAt(line, i, nil)
	if !ok || obj.End+1 != span.End {
		return jsonObject{}, false
	}
	if hasEscapedKey(line, obj) {
		return jsonObject{}, false
	}
	return obj, true
}

// ccSpanUsage reads the usage object named name cursor-style:
// absent or null reads present=false (the decoder's nil pointer); a
// decodable object reads its int fields; anything else declines.
// Keys compare as raw bytes, so an escaped key declines the whole
// object (the decoder would have matched it).
func ccSpanUsage(line []byte, root jsonObject, name string) (ccUsage, bool, bool) {
	var u ccUsage
	span, found := findJSONMember(root, name)
	if !found {
		return u, false, true
	}
	i := skipJSONSpace(line, span.Start)
	if i >= span.End {
		return u, false, false
	}
	if line[i] == 'n' {
		if string(line[span.Start:span.End]) == "null" {
			return u, false, true
		}
		return u, false, false
	}
	if line[i] != '{' {
		return u, false, false
	}
	i++
	for {
		i = skipJSONSpace(line, i)
		if i >= len(line) {
			return u, false, false
		}
		if line[i] == '}' {
			return u, true, true
		}
		if line[i] != '"' {
			return u, false, false
		}
		keyStart := i
		keyEnd, kok := scanJSONString(line, i)
		if !kok {
			return u, false, false
		}
		key := line[keyStart+1 : keyEnd-1]
		if bytes.IndexByte(key, '\\') >= 0 {
			return u, false, false
		}
		i = skipJSONSpace(line, keyEnd)
		if i >= len(line) || line[i] != ':' {
			return u, false, false
		}
		i = skipJSONSpace(line, i+1)
		var dst *int
		switch string(key) {
		case "inputTokens":
			dst = &u.InputTokens
		case "outputTokens":
			dst = &u.OutputTokens
		case "cachedInputTokens":
			dst = &u.CachedInputTokens
		}
		if dst != nil {
			end := i
			for end < len(line) && line[end] >= '0' && line[end] <= '9' {
				end++
			}
			// A leading '-' or a fraction/exponent suffix declines:
			// the decoder folds floats into int fields differently.
			if end == i {
				return u, false, false
			}
			nv, nok := parseSmallInt(line[i:end])
			if !nok {
				return u, false, false
			}
			*dst = nv
			i = end
		} else {
			end, vok := scanJSONValue(line, i)
			if !vok {
				return u, false, false
			}
			i = end
		}
		i = skipJSONSpace(line, i)
		if i >= len(line) {
			return u, false, false
		}
		switch line[i] {
		case ',':
			i++
		case '}':
			return u, true, true
		default:
			return u, false, false
		}
	}
}

// ccFirstNonEmpty returns the first non-empty string.
func ccFirstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if v != "" {
			return v
		}
	}
	return ""
}

// Typed delta emitters for the four chunk shapes translateLine can
// produce. They replace the map[string]any deltas the previous generic
// emitter walked: same sorted wire bytes, no map/slice allocation per
// chunk (R93).
//
// The *Bytes twins are the span path's form (R98): the values view the
// line bytes (or a fresh unescape), so they append straight into
// r.pend -- one grow instead of a per-chunk allocation plus a second
// copy in pump. Every byte appended is identical to the string form.
func (r *ccStreamToChatReader) chunkContent(text string, withRole bool) []byte {
	out := r.chunkPrefixSized(len(text))
	if withRole {
		out = append(out, `{"content":`...)
	} else {
		out = append(out, `{"content":`...)
	}
	out = appendJSONEncoded(out, []byte(text))
	if withRole {
		out = append(out, `,"role":"assistant"}`...)
	} else {
		out = append(out, '}')
	}
	return r.chunkSuffix(out, "", nil)
}

func (r *ccStreamToChatReader) chunkReasoning(text string, withRole bool) []byte {
	out := r.chunkPrefixSized(len(text))
	out = append(out, `{"reasoning_content":`...)
	out = appendJSONEncoded(out, []byte(text))
	if withRole {
		out = append(out, `,"role":"assistant"}`...)
	} else {
		out = append(out, '}')
	}
	return r.chunkSuffix(out, "", nil)
}

func (r *ccStreamToChatReader) chunkToolCall(id, name, arguments string, index int, first bool) []byte {
	out := r.chunkPrefixSized(len(id) + len(name) + len(arguments))
	out = append(out, `{"tool_calls":[{"function":{"arguments":`...)
	out = appendJSONEncoded(out, []byte(arguments))
	out = append(out, `,"name":`...)
	out = appendJSONEncoded(out, []byte(name))
	out = append(out, `},"id":`...)
	out = appendJSONEncoded(out, []byte(id))
	out = append(out, `,"index":`...)
	out = strconv.AppendInt(out, int64(index), 10)
	out = append(out, `,"type":"function"}]`...)
	if first {
		out = append(out, `,"content":null,"role":"assistant"}`...)
	} else {
		out = append(out, '}')
	}
	return r.chunkSuffix(out, "", nil)
}

func (r *ccStreamToChatReader) chunkFinish(reason string, u *ccUsage) []byte {
	out := r.chunkPrefixSized(len(reason))
	out = append(out, "{}"...)
	return r.chunkSuffix(out, reason, u)
}

// chunkPrefixSized pre-sizes the chunk buffer to the fixed envelope
// (~192B: prefix, suffix, id/model/created) plus the payload hint,
// so short deltas stop paying a 512B allocation and long ones stop
// paying growth copies (R96).
func (r *ccStreamToChatReader) chunkPrefixSized(payloadHint int) []byte {
	out := make([]byte, 0, 192+payloadHint)
	out = append(out, `data: {"choices":[{"delta":`...)
	return out
}

func (r *ccStreamToChatReader) chunkSuffix(out []byte, finishReason string, u *ccUsage) []byte {
	out = append(out, `,"finish_reason":`...)
	if finishReason == "" {
		out = append(out, "null"...)
	} else {
		out = appendJSONEncoded(out, []byte(finishReason))
	}
	out = append(out, `,"index":0}],"created":`...)
	out = strconv.AppendInt(out, r.created, 10)
	out = append(out, `,"id":`...)
	out = appendJSONEncoded(out, []byte(r.id))
	out = append(out, `,"model":`...)
	out = appendJSONEncoded(out, []byte(r.model))
	out = append(out, `,"object":"chat.completion.chunk"`...)
	if u != nil {
		out = append(out, `,"usage":{"completion_tokens":`...)
		out = strconv.AppendInt(out, int64(u.OutputTokens), 10)
		out = append(out, `,"prompt_tokens":`...)
		out = strconv.AppendInt(out, int64(u.InputTokens), 10)
		out = append(out, `,"prompt_tokens_details":{"cached_tokens":`...)
		out = strconv.AppendInt(out, int64(u.CachedInputTokens), 10)
		out = append(out, `},"total_tokens":`...)
		out = strconv.AppendInt(out, int64(u.InputTokens+u.OutputTokens), 10)
		out = append(out, '}')
	}
	out = append(out, '}', '\n', '\n')
	return out
}

// errorChunk emits an SSE error object. streamSSE's ExtractSSEError
// recognizes this shape and signals the fallback walk.
func (r *ccStreamToChatReader) errorChunk(message string) []byte {
	out := make([]byte, 0, 128)
	out = append(out, `data: {"error":{"message":`...)
	out = appendJSONEncoded(out, []byte(message))
	out = append(out, `,"type":"upstream_error"}}`...)
	out = append(out, '\n', '\n')
	return out
}

// The append* emitters write the same wire bytes straight into r.pend:
// the span fast path holds byte views of the current line, which stay
// valid until the next read, so no intermediate chunk is needed
// (R98). pump's only remaining append is its own terminators.
func (r *ccStreamToChatReader) chunkContentBytes(text []byte, withRole bool) {
	r.pend = append(r.pend, `data: {"choices":[{"delta":{"content":`...)
	r.pend = appendJSONEncoded(r.pend, text)
	if withRole {
		r.pend = append(r.pend, `,"role":"assistant"}`...)
	} else {
		r.pend = append(r.pend, '}')
	}
	r.appendChunkSuffix()
}

func (r *ccStreamToChatReader) chunkReasoningBytes(text []byte, withRole bool) {
	r.pend = append(r.pend, `data: {"choices":[{"delta":{"reasoning_content":`...)
	r.pend = appendJSONEncoded(r.pend, text)
	if withRole {
		r.pend = append(r.pend, `,"role":"assistant"}`...)
	} else {
		r.pend = append(r.pend, '}')
	}
	r.appendChunkSuffix()
}

func (r *ccStreamToChatReader) chunkToolCallBytes(id, name, arguments []byte, index int, first bool) {
	r.pend = append(r.pend, `data: {"choices":[{"delta":{"tool_calls":[{"function":{"arguments":`...)
	r.pend = appendJSONEncoded(r.pend, arguments)
	r.pend = append(r.pend, `,"name":`...)
	r.pend = appendJSONEncoded(r.pend, name)
	r.pend = append(r.pend, `},"id":`...)
	r.pend = appendJSONEncoded(r.pend, id)
	r.pend = append(r.pend, `,"index":`...)
	r.pend = strconv.AppendInt(r.pend, int64(index), 10)
	r.pend = append(r.pend, `,"type":"function"}]`...)
	if first {
		r.pend = append(r.pend, `,"content":null,"role":"assistant"}`...)
	} else {
		r.pend = append(r.pend, '}')
	}
	r.appendChunkSuffix()
}

func (r *ccStreamToChatReader) appendChunkFinish(reason string, u *ccUsage) {
	r.pend = append(r.pend, `data: {"choices":[{"delta":{}`...)
	r.pend = append(r.pend, `,"finish_reason":`...)
	if reason == "" {
		r.pend = append(r.pend, "null"...)
	} else {
		r.pend = appendJSONString(r.pend, reason)
	}
	r.pend = append(r.pend, `,"index":0}],`...)
	r.appendEnvelopeTail(u)
}

func (r *ccStreamToChatReader) appendChunkSuffix() {
	r.pend = append(r.pend, `,"finish_reason":null,"index":0}],`...)
	r.appendEnvelopeTail(nil)
}

// appendEnvelopeTail appends the created/id/model/object tail shared by
// every delta chunk, with the optional usage object. It is
// chunkSuffix's body past the delta member.
func (r *ccStreamToChatReader) appendEnvelopeTail(u *ccUsage) {
	r.pend = append(r.pend, `"created":`...)
	r.pend = strconv.AppendInt(r.pend, r.created, 10)
	r.pend = append(r.pend, r.buildTail()...)
	if u != nil {
		r.pend = append(r.pend, `,"usage":{"completion_tokens":`...)
		r.pend = strconv.AppendInt(r.pend, int64(u.OutputTokens), 10)
		r.pend = append(r.pend, `,"prompt_tokens":`...)
		r.pend = strconv.AppendInt(r.pend, int64(u.InputTokens), 10)
		r.pend = append(r.pend, `,"prompt_tokens_details":{"cached_tokens":`...)
		r.pend = strconv.AppendInt(r.pend, int64(u.CachedInputTokens), 10)
		r.pend = append(r.pend, `},"total_tokens":`...)
		r.pend = strconv.AppendInt(r.pend, int64(u.InputTokens+u.OutputTokens), 10)
		r.pend = append(r.pend, '}')
	}
	r.pend = append(r.pend, '}', '\n', '\n')
}

func (r *ccStreamToChatReader) appendErrorChunkBytes(message []byte) {
	r.pend = append(r.pend, `data: {"error":{"message":`...)
	r.pend = appendJSONEncoded(r.pend, message)
	r.pend = append(r.pend, `,"type":"upstream_error"}}`...)
	r.pend = append(r.pend, '\n', '\n')
}

func (r *ccStreamToChatReader) appendErrorChunk(message string) {
	r.appendErrorChunkBytes([]byte(message))
}

// ── non-stream aggregation (NDJSON -> Chat Completions object) ───

// ccAggregateStream folds a complete CC NDJSON response body into a
// Chat Completions object. It returns an error when the upstream did
// not reach a finish event (truncated) or produced zero output tokens,
// so the caller treats the attempt as failed and falls back.
// ccAggToolCall is one accumulated tool call in ccAggregateStream
// (R94: a typed record instead of nested maps read back via anyStr).
type ccAggToolCall struct {
	id        string
	name      string
	arguments string
}

func ccAggregateStream(body []byte, model string, created int64) ([]byte, error) {
	st := ccAggState{finishReason: "stop"}
	var scanScratch []jsonSpan

	// One line splitter over the in-memory body: it applies bufio's
	// ScanLines rules (drop the trailing '\r', a final line without a
	// newline is still a line) with no per-line copy -- every line is a
	// sub-slice of body (R98).
	rest := body
	for len(rest) > 0 {
		nl := bytes.IndexByte(rest, '\n')
		var line []byte
		if nl < 0 {
			line = rest
			rest = nil
		} else {
			line = rest[:nl]
			rest = rest[nl+1:]
		}
		if len(line) > 0 && line[len(line)-1] == '\r' {
			line = line[:len(line)-1]
		}
		line = bytes.TrimSpace(line)
		if len(line) == 0 || bytes.Equal(line, []byte("[DONE]")) || line[0] == ':' {
			if rest == nil {
				break
			}
			continue
		}
		if bytes.HasPrefix(line, []byte("data:")) {
			line = bytes.TrimSpace(line[5:])
		}
		if aggregateLineFast(line, &st, &scanScratch) {
			if rest == nil {
				break
			}
			continue
		}
		var ev ccEvent
		if err := json.Unmarshal(line, &ev); err != nil || ev.Type == "" {
			if rest == nil {
				break
			}
			continue
		}
		switch ev.Type {
		case "text-delta":
			text := ev.Text
			if text == "" {
				text = ev.Delta
			}
			st.fullText.WriteString(text)
		case "reasoning-delta":
			st.reasoningText.WriteString(ev.Text)
		case "tool-call":
			id := ev.ToolCallID
			if id == "" {
				id = "call_" + ccRandomHex(6)
			}
			st.toolCalls = append(st.toolCalls, ccAggToolCall{id: id, name: ev.ToolName, arguments: ccInputString(ev.Input)})
		case "finish-step":
			st.sawFinish = true
			if ev.FinishReason != "" {
				st.finishReason = ccMapFinishReason(ev.FinishReason)
			}
			if ev.Usage != nil {
				st.usage = ev.Usage
			}
		case "finish":
			st.sawFinish = true
			if ev.FinishReason != "" {
				st.finishReason = ccMapFinishReason(ev.FinishReason)
			}
			if ev.TotalUsage != nil {
				st.usage = ev.TotalUsage
			}
		case "error":
			msg := ev.Message
			var errStatus int
			if ev.Error != nil {
				if ev.Error.Message != "" {
					msg = ev.Error.Message
				}
				errStatus = ev.Error.StatusCode
			}
			if msg == "" {
				msg = "Unknown CC error"
			}
			st.upstreamError = msg
			st.upstreamErrorStatus = errStatus
		}
	}

	// A stream that never reached a finish event was truncated.
	if !st.sawFinish && st.upstreamError == "" {
		return nil, &ProviderError{StatusCode: 502, Body: []byte(`{"error":{"message":"Upstream stream ended without a completion finish (no finish event) — response was truncated","type":"upstream_error"}}`), RetryAfter: 10 * time.Second}
	}
	if st.upstreamError != "" {
		// Remap the upstream status code so the ranking
		// sees the OpenAI-equivalent (402->429, 404 page-not-found->502, etc.)
		status := st.upstreamErrorStatus
		if status == 0 {
			status = 502
		}
		if mapped := ccMapError(status, []byte(st.upstreamError)); mapped != nil {
			return nil, mapped
		}
		return nil, &ProviderError{StatusCode: 502, Body: []byte(`{"error":{"message":"` + jsonEscape(st.upstreamError) + `","type":"upstream_error"}}`), RetryAfter: 10 * time.Second}
	}

	ccNormalizeUsage(st.usage)
	outputTokens := 0
	inputTokens := 0
	cachedTokens := 0
	if st.usage != nil {
		outputTokens = st.usage.OutputTokens
		inputTokens = st.usage.InputTokens
		cachedTokens = st.usage.CachedInputTokens
	}

	// Zero-output guard: a finish with no output tokens is an empty
	// response, which the upstream treats as a rate-limit-family
	// failure (retryable), not a successful empty answer.
	if outputTokens == 0 && len(st.toolCalls) == 0 {
		return nil, &ProviderError{StatusCode: 429, Body: []byte(`{"error":{"message":"Empty response from upstream (zero output tokens)","type":"rate_limit_error"},"retry_after":10}`), RetryAfter: 10 * time.Second}
	}

	fr := ccToOpenAIFinishReason(st.finishReason)
	// Hand-assembled: json.Marshal over the same nested map was the shape
	// (R92), but the field set is fixed and sorted here instead of
	// reflected per call.
	out := make([]byte, 0, 512)
	out = append(out, `{"choices":[{"finish_reason":`...)
	out = appendJSONEncoded(out, []byte(fr))
	out = append(out, `,"index":0,"message":{"content":`...)
	out = appendJSONEncoded(out, []byte(st.fullText.String()))
	if st.reasoningText.Len() > 0 {
		out = append(out, `,"reasoning_content":`...)
		out = appendJSONEncoded(out, []byte(st.reasoningText.String()))
	}
	out = append(out, `,"role":"assistant"`...)
	if len(st.toolCalls) > 0 {
		out = append(out, `,"tool_calls":[`...)
		for i, tc := range st.toolCalls {
			if i > 0 {
				out = append(out, ',')
			}
			out = append(out, `{"function":{"arguments":`...)
			out = appendJSONEncoded(out, []byte(tc.arguments))
			out = append(out, `,"name":`...)
			out = appendJSONEncoded(out, []byte(tc.name))
			out = append(out, `},"id":`...)
			out = appendJSONEncoded(out, []byte(tc.id))
			out = append(out, `,"type":"function"}`...)
		}
		out = append(out, ']')
	}
	out = append(out, `}}],"created":`...)
	out = strconv.AppendInt(out, created, 10)
	out = append(out, `,"id":"chatcmpl-`...)
	out = append(out, ccRandomHex(6)...)
	out = append(out, `","model":`...)
	out = appendJSONEncoded(out, []byte(model))
	out = append(out, `,"object":"chat.completion","usage":{"completion_tokens":`...)
	out = strconv.AppendInt(out, int64(outputTokens), 10)
	out = append(out, `,"prompt_tokens":`...)
	out = strconv.AppendInt(out, int64(inputTokens), 10)
	out = append(out, `,"prompt_tokens_details":{"cached_tokens":`...)
	out = strconv.AppendInt(out, int64(cachedTokens), 10)
	out = append(out, `},"total_tokens":`...)
	out = strconv.AppendInt(out, int64(inputTokens+outputTokens), 10)
	out = append(out, `}}`...)
	return out, nil
}

// ccMapError maps a Command Code HTTP error status to the
// OpenAI-style error the gateway reports, following the
// proxy's CC_STATUS_MAP. The returned ProviderError carries
// the remapped status so both the client and the ranking
// classifier see the OpenAI-equivalent (402 payment-required
// is a rate limit, 5xx is a retryable upstream error, and an
// unlisted status becomes a 502 rather than a generic failure).
func ccMapError(status int, body []byte) *ProviderError {
	mappedStatus, errType := ccStatusMap(status, body)
	message := fmt.Sprintf("CC API error (%d)", status)
	code := ""
	var parsed struct {
		Error struct {
			Message string `json:"message"`
			Code    string `json:"code"`
		} `json:"error"`
		Message string `json:"message"`
	}
	if json.Unmarshal(body, &parsed) == nil {
		if parsed.Error.Message != "" {
			message = parsed.Error.Message
			code = parsed.Error.Code
		} else if parsed.Message != "" {
			message = parsed.Message
		}
	} else if len(body) > 0 {
		message = string(body)
		if len(message) > 200 {
			message = message[:200]
		}
	}

	// Hand-assembled (R92): json.Marshal sorted the keys to
	// {"error":{"code":..,"message":..,"type":..}}; code is omitted when empty.
	out := make([]byte, 0, 128)
	out = append(out, `{"error":{`...)
	if code != "" {
		out = append(out, `"code":`...)
		out = appendJSONEncoded(out, []byte(code))
		out = append(out, `,"message":`...)
	} else {
		out = append(out, `"message":`...)
	}
	out = appendJSONEncoded(out, []byte(message))
	out = append(out, `,"type":`...)
	out = appendJSONEncoded(out, []byte(errType))
	out = append(out, `}}`...)
	retryAfter := time.Duration(0)
	if status == 429 {
		retryAfter = 30 * time.Second
	}
	return &ProviderError{StatusCode: mappedStatus, Body: out, RetryAfter: retryAfter}
}

// ccStatusMap is the proxy's CC_STATUS_MAP: an upstream status
// to the (gateway status, error type) pair the client should
// see. Unlisted statuses become a retryable 502 upstream_error.
//
// The one refinement on the raw table: a 400 whose body is a
// quota/credit exhaustion refusal ("insufficient credits ...
// purchase more credits") is not a malformed request. It is the
// provider saying the account's balance is gone -- the same
// event as a 402 payment-required, which the table already maps
// to a 429 rate limit. Measured live 2026-10-12: commandcode's
// free-tier accounts answer every request with exactly that 400,
// and classifying it as a client error left the endpoint in
// rotation with no penalty at all -- 708 failed round trips
// in 90 minutes, 100% failure. Mapping it onto the 429 family
// demotes it in the ranking and lets the walk
// breaker count it.
func ccStatusMap(status int, body []byte) (int, string) {
	// A Go-style "404 page not found" is NOT a real model-not-found decision:
	// it is the upstream host answering with its default 404 for a route it
	// does not know (typically because a command-code request was misrouted to
	// a host that speaks plain chat). Treating it as a permanent 404 misban
	// blocks the endpoint for 7 days. Surface it as a transient upstream
	// failure so the endpoint's rank drops only a little and it keeps serving.
	if status == 404 && strings.Contains(string(body), "page not found") {
		return 502, "upstream_error"
	}
	switch status {
	case 400:
		if isQuotaRefusal(400, string(body)) {
			return 429, "rate_limit_error"
		}
		return 400, "invalid_request_error"
	case 401:
		return 401, "authentication_error"
	case 402:
		return 429, "rate_limit_error"
	case 403:
		return 401, "authentication_error"
	case 404:
		return 404, "not_found"
	case 422:
		// 422 is a validation error from Command Code (e.g., missing reasoning_content).
		// It may also carry a quota refusal body. Check for quota first.
		if isQuotaRefusal(422, string(body)) {
			return 429, "rate_limit_error"
		}
		return 400, "invalid_request_error"
	case 429:
		return 429, "rate_limit_error"
	case 500, 502:
		return 502, "upstream_error"
	case 503:
		return 503, "temporarily_unavailable"
	default:
		return 502, "upstream_error"
	}
}

// ── helpers ──────────────────────────────────────────────────────

// ccRandomHex returns n random bytes as a hex string (2n chars).
func ccRandomHex(n int) string {
	b := make([]byte, n)
	if _, err := rand.Read(b); err != nil {
		// Never fail a request on RNG failure; fill deterministically.
		for i := range b {
			b[i] = byte(i)
		}
	}
	return hex.EncodeToString(b)
}

func ccRandomInt63n(n int64) int64 {
	if n <= 0 {
		return 0
	}
	v, err := rand.Int(rand.Reader, big.NewInt(n))
	if err != nil {
		return 0
	}
	return v.Int64()
}

func jsonEscape(s string) string {
	b, _ := json.Marshal(s)
	return string(b[1 : len(b)-1])
}
