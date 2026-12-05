package main

import (
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// TestUnwiredEditorHandlersDoNotRegrow pins the dead-handler removal. The
// config editor once shipped five alias wrappers (HandleAdminConfigPage,
// HandleAdminConfigEditorPage, HandleAdminConfigEdit, HandleConfigEditor,
// HandleConfigEditorPage) that no mux registered and no test called — dead
// code an unwired-handler audit had to find by hand. This enumerates every
// Handle* method on GatewayContext and requires each to be referenced
// somewhere other than its own definition line.
func TestUnwiredEditorHandlersDoNotRegrow(t *testing.T) {
	entries, err := filepath.Glob("*.go")
	if err != nil || len(entries) == 0 {
		t.Fatalf("cannot enumerate package sources: %v", err)
	}
	src := map[string]string{}
	for _, name := range entries {
		if strings.HasSuffix(name, "_test.go") {
			continue
		}
		b, err := os.ReadFile(name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		src[name] = string(b)
	}

	// Pass 1: every HandleX method declared on GatewayContext.
	decl := regexp.MustCompile(`func \(\w+ \*GatewayContext\) (Handle[A-Z]\w*)\(`)
	defined := map[string]string{}
	for name, body := range src {
		for _, m := range decl.FindAllStringSubmatch(body, -1) {
			if _, dup := defined[m[1]]; dup {
				t.Fatalf("handler %s defined twice (%s, %s)", m[1], defined[m[1]], name)
			}
			defined[m[1]] = name
		}
	}
	if len(defined) == 0 {
		t.Fatal("no Handle* methods found: the scan is broken")
	}

	// Pass 2: each must appear somewhere outside its own definition.
	for h, where := range defined {
		refs := regexp.MustCompile(`\b` + h + `\b`)
		uses := 0
		for name, body := range src {
			if n := len(refs.FindAllString(body, -1)); n > 0 {
				if name == where {
					// The definition itself is one occurrence.
					uses += n - 1
				} else {
					uses += n
				}
			}
		}
		if uses <= 0 {
			t.Errorf("handler %s is declared in %s but referenced nowhere else; either wire it into a mux or delete it", h, where)
		}
	}
}

func TestConfigEditorPageServedWithAuth(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{}}
	g := dashboardTestGateway(t, cfg)

	req := httptest.NewRequest(http.MethodGet, "/admin/config/editor?api_key=secret", nil)
	w := httptest.NewRecorder()
	g.HandleAdminConfigEditor(w, req)

	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200", w.Code)
	}
	if ct := w.Header().Get("Content-Type"); ct != "text/html; charset=utf-8" {
		t.Fatalf("Content-Type = %q", ct)
	}
	for _, h := range []string{"X-Content-Type-Options", "X-Frame-Options", "Content-Security-Policy"} {
		if w.Header().Get(h) == "" {
			t.Errorf("missing %s", h)
		}
	}
	body := w.Body.String()
	for _, want := range []string{"AI Router Config Editor", "highlightJson", "renderTree", "Load Config", "Save Config"} {
		if !contains(body, want) {
			t.Errorf("config editor page missing %q", want)
		}
	}
}

func TestConfigEditorPageRequiresAuth(t *testing.T) {
	cfg := &Config{Models: map[string]ModelConfig{}}
	g := dashboardTestGateway(t, cfg)

	req := httptest.NewRequest(http.MethodGet, "/admin/config/editor", nil)
	w := httptest.NewRecorder()
	g.HandleAdminConfigEditor(w, req)

	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", w.Code)
	}
}
