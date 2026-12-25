//go:build opencode_serve

package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestCORSMiddlewareEchoesOnlyAllowedOrigin pins that the CORS middleware
// validates the REQUEST's Origin against the configured allowlist.
//
// It used to echo the whole configured string into
// Access-Control-Allow-Origin, which is an invalid header value when more
// than one origin is configured and grants every site access when the
// operator wrote "*".
func TestCORSMiddlewareEchoesOnlyAllowedOrigin(t *testing.T) {
	cases := []struct {
		name      string
		origins   string
		origin    string
		wantAllow string
	}{
		{"empty allowlist disables cors", "", "https://evil.example", ""},
		{"allowed origin is echoed", "https://a.example", "https://a.example", "https://a.example"},
		{"other origin gets no header", "https://a.example", "https://evil.example", ""},
		{"one of several allowed origins is echoed", "https://a.example,https://b.example", "https://b.example", "https://b.example"},
		{"list is not echoed wholesale", "https://a.example,https://b.example", "https://b.example", "https://b.example"},
		{"wildcard echoes the request origin", "*", "https://any.example", "https://any.example"},
		{"missing origin gets no header", "https://a.example", "", ""},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			h := corsMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.WriteHeader(http.StatusOK)
			}), tc.origins)

			req := httptest.NewRequest(http.MethodGet, "/global/health", nil)
			if tc.origin != "" {
				req.Header.Set("Origin", tc.origin)
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)

			if got := rec.Header().Get("Access-Control-Allow-Origin"); got != tc.wantAllow {
				t.Errorf("Access-Control-Allow-Origin = %q, want %q", got, tc.wantAllow)
			}
			if rec.Code != http.StatusOK {
				t.Errorf("status = %d, want 200", rec.Code)
			}
		})
	}
}

// TestCORSMiddlewareRejectsRawListValue proves the invalid-header shape is
// gone: a multi-origin allowlist must never be echoed as one header value.
func TestCORSMiddlewareRejectsRawListValue(t *testing.T) {
	h := corsMiddleware(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}), "https://a.example,https://b.example")

	req := httptest.NewRequest(http.MethodGet, "/global/health", nil)
	req.Header.Set("Origin", "https://b.example")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)

	if got := rec.Header().Get("Access-Control-Allow-Origin"); strings.Contains(got, ",") {
		t.Fatalf("Access-Control-Allow-Origin = %q, want a single origin", got)
	}
}
