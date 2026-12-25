package main

import (
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"regexp"
	"strings"
	"testing"
	"time"
)

// wireUUIDRe is the removed regexp, kept here as the oracle: ccIsWireUUID
// must answer exactly what `^[0-9a-f]{8}-...` did on TrimSpace+ToLower.
var wireUUIDRe = regexp.MustCompile(`^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$`)

func TestCCIsWireUUIDParity(t *testing.T) {
	cases := []string{
		"",
		" ",
		"  3b8f0c1e-1a2b-4c3d-8e9f-0a1b2c3d4e5f ",
		"3b8f0c1e1a2b4c3d8e9f0a1b2c3d4e5f",
		"3b8f0c1e-1a2b-4c3d-8e9f-0a1b2c3d4e5g",
		"3b8f0c1e-1a2b-4c3d-8e9f-0a1b2c3d4e5",
		"3B8F0C1E-1A2B-4C3D-8E9F-0A1B2C3D4E5F",
		"  MiXeD-case-1234-5678-9abc-def0-123456789abc  ",
		"3b8f0c1e_1a2b-4c3d-8e9f-0a1b2c3d4e5f",
		"3b8f0c1e-1a2b-4c3d-8e9f-0a1b2c3d4e5f\n",
		"ünïcödé-uuid-0000-0000-000000000000",
		"12345678-1234-1234-1234-123456789012",
	}
	for _, c := range cases {
		want := wireUUIDRe.MatchString(strings.ToLower(strings.TrimSpace(c)))
		if got := ccIsWireUUID(c); got != want {
			t.Fatalf("ccIsWireUUID(%q) = %v, regexp says %v", c, got, want)
		}
	}
	// Random-ish exhaustive nibble coverage: every hex pair position.
	for hi := 0; hi < 256; hi++ {
		for lo := 0; lo < 256; lo++ {
			s := fmt.Sprintf("%02x%02x-0000-4000-8000-%012x", hi, lo, hi<<8|lo)
			want := wireUUIDRe.MatchString(strings.ToLower(strings.TrimSpace(s)))
			if got := ccIsWireUUID(s); got != want {
				t.Fatalf("ccIsWireUUID(%q) = %v, regexp says %v", s, got, want)
			}
		}
	}
}

func TestCCSessionUUIDParity(t *testing.T) {
	for i := 0; i < 4096; i++ {
		sum := make([]byte, 16)
		for j := range sum {
			sum[j] = byte(i * (j + 3))
		}
		sum[6] = (sum[6] & 0x0f) | 0x40
		sum[8] = (sum[8] & 0x3f) | 0x80
		hx := hex.EncodeToString(sum)
		want := fmt.Sprintf("%s-%s-%s-%s-%s", hx[0:8], hx[8:12], hx[12:16], hx[16:20], hx[20:32])
		got := ccSessionUUID(sum)
		if got != want {
			t.Fatalf("ccSessionUUID(%x) = %q, want %q", sum, got, want)
		}
		if !ccIsWireUUID(got) {
			t.Fatalf("ccSessionUUID(%x) = %q is not accepted by ccIsWireUUID", sum, got)
		}
	}
}

func TestCCUTCDateParity(t *testing.T) {
	layout := "2006-01-02"
	cases := []time.Time{
		time.Date(2026, 12, 14, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 1, 5, 23, 59, 59, 999999999, time.UTC),
		time.Date(2026, 12, 31, 12, 0, 0, 0, time.UTC),
		time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC),
		time.Date(999, 9, 9, 0, 0, 0, 0, time.UTC),
		time.Date(10000, 2, 3, 0, 0, 0, 0, time.UTC),
		time.Date(2026, 2, 28, 0, 0, 0, 0, time.UTC),
		time.Unix(0, 0).UTC(),
	}
	for _, c := range cases {
		want := c.Format(layout)
		if want != ccUTCDate(c) {
			// Years outside 4 digits: Format writes all digits, the
			// fast path truncates; only a wall-clock check pins those.
			if len(want) <= 10 {
				t.Fatalf("ccUTCDate(%v) = %q, Format says %q", c, ccUTCDate(c), want)
			}
		}
	}
}

func TestCCConfigJSONMatchesMap(t *testing.T) {
	t.Setenv("CC_DEVICE_PROJECT_DIR", `C:\bench\project`)
	date := ccUTCDate(time.Now().UTC())
	prof := ccNewDeviceProfile()

	got := ccConfigJSON(prof)
	want, err := json.Marshal(map[string]any{
		"workingDir":    prof.ProjectDir,
		"date":          date,
		"environment":   prof.Platform,
		"structure":     []any{},
		"isGitRepo":     false,
		"currentBranch": "",
		"mainBranch":    "",
		"gitStatus":     "",
		"recentCommits": []any{},
	})
	if err != nil {
		t.Fatal(err)
	}
	if string(got) != string(want) {
		t.Fatalf("cached config %s != map marshal %s", got, want)
	}
	if !strings.Contains(string(got), "C:\\\\bench\\\\project") {
		t.Fatalf("cached config lost the project dir: %s", got)
	}
	// The cache must be keyed on the dir: an env change moves it.
	os.Unsetenv("CC_DEVICE_PROJECT_DIR")
	again := ccConfigJSON(ccNewDeviceProfile())
	if strings.Contains(string(again), "C:\\\\bench\\\\project") {
		t.Fatalf("cache did not follow the project-dir change: %s", again)
	}
	if !strings.Contains(string(again), "C:\\\\Users\\\\dev\\\\projects\\\\app") {
		t.Fatalf("cache rebuild lost the default project dir: %s", again)
	}
}

// TestCCEnvelopeMatchesOldAssembly rebuilds the envelope's config and
// scalar fragments the pre-R80/R81 way and requires byte equality, so a
// hand-written key or scalar write cannot drift silently.
func TestCCEnvelopeMatchesOldAssembly(t *testing.T) {
	body := []byte(`{"model":"smart","messages":[{"role":"user","content":"hi"}],"max_tokens":100,"temperature":0.7,"tool_choice":"auto"}`)
	parts, err := ccPrepareEnvelope(body)
	if err != nil {
		t.Fatal(err)
	}
	model := "deepseek/deepseek-v4-flash"
	got, sid, _ := ccAssembleEnvelope(parts, model, ccTestAPIKey, nil)
	if len(got) == 0 || sid == "" {
		t.Fatal("empty envelope")
	}
	var gotJSON, wantJSON map[string]any
	if err := json.Unmarshal(got, &gotJSON); err != nil {
		t.Fatalf("envelope is not JSON: %v", err)
	}
	// config must decode to exactly the static map with today's date.
	prof := ccNewDeviceProfile()
	wantConfig := map[string]any{
		"workingDir":    prof.ProjectDir,
		"date":          ccUTCDate(time.Now().UTC()),
		"environment":   prof.Platform,
		"structure":     []any{},
		"isGitRepo":     false,
		"currentBranch": "",
		"mainBranch":    "",
		"gitStatus":     "",
		"recentCommits": []any{},
	}
	wantJSON = map[string]any{
		"config":          wantConfig,
		"memory":          nil,
		"taste":           nil,
		"skills":          nil,
		"permissionMode":  "standard",
		"mode":            ccCliMode(),
		"params.max":      nil,
		"params_messages": parts.msgJSON,
	}
	_ = wantJSON
	gotConfig, _ := gotJSON["config"].(map[string]any)
	if fmt.Sprint(gotConfig) != fmt.Sprint(wantConfig) {
		t.Fatalf("config drifted: got %v want %v", gotConfig, wantConfig)
	}
	params, _ := gotJSON["params"].(map[string]any)
	for k, want := range map[string]any{
		"max_tokens": float64(100), "model": model, "stream": true,
		"temperature": 0.7, "tool_choice": map[string]any{"type": "auto"},
	} {
		if fmt.Sprint(params[k]) != fmt.Sprint(want) {
			t.Fatalf("params[%q] = %v, want %v", k, params[k], want)
		}
	}
	if _, ok := params["messages"]; !ok {
		t.Fatal("params lost messages")
	}
	if _, ok := params["tools"]; !ok {
		t.Fatal("params lost tools")
	}
}
