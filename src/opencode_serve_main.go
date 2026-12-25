//go:build opencode_serve

package main

import (
	"context"
	"crypto/subtle"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"strings"
	"syscall"
	"time"
)

func main() {
	port := flag.String("port", "4096", "Port to listen on")
	hostname := flag.String("hostname", "127.0.0.1", "Hostname to bind")
	username := flag.String("username", "opencode", "Basic auth username")
	password := flag.String("password", "", "Basic auth password (env OPENCODE_SERVER_PASSWORD if unset)")
	cors := flag.String("cors", "", "Additional CORS origins (comma-separated)")
	upstream := flag.String("upstream", "", "Upstream OpenAI-compatible base URL (env OPENCODE_UPSTREAM_URL)")
	configPath := flag.String("config", "config.yaml", "Path to config.yaml (providers). If present, serves provider/model ids (e.g. opencode/big-pickle) directly.")
	model := flag.String("model", "", "Default model id (env OPENCODE_MODEL)")
	maxConc := flag.String("max-concurrent", "", "Max concurrent LLM requests (default 4)")
	flag.Parse()

	if *password == "" {
		*password = os.Getenv("OPENCODE_SERVER_PASSWORD")
	}
	if *username == "opencode" {
		if v := os.Getenv("OPENCODE_SERVER_USERNAME"); v != "" {
			*username = v
		}
	}
	if *upstream == "" {
		*upstream = os.Getenv("OPENCODE_UPSTREAM_URL")
	}
	if *model == "" {
		*model = os.Getenv("OPENCODE_MODEL")
	}
	llmUpstream = *upstream
	llmModel = *model
	llmMaxConc = parseIntFlag(*maxConc, 4)
	if env := os.Getenv("OPENCODE_MAX_CONCURRENT"); *maxConc == "" && env != "" {
		llmMaxConc = parseIntFlag(env, 4)
	}
	initLLMServing()

	debug.SetMemoryLimit(20 * 1024 * 1024)

	// An explicit upstream selects the legacy single-upstream mode. Without
	// one, a loadable provider config turns opencode-serve into a standalone
	// LLM server that resolves "provider/model" ids (e.g.
	// opencode/big-pickle) against the configured providers, applying the
	// opencode free-tier gate and client-attribution headers itself.
	var providerSrv *osProviderServer
	var proxySvc *ProxyService
	if *upstream != "" {
		log.Printf("opencode-serve: upstream %s, model %s", *upstream, *model)
	} else if cfg, err := LoadConfig(*configPath); err == nil {
		providerSrv = newOSProviderServer(cfg, llmMaxConc)
		log.Printf("opencode-serve: loaded %d providers from %s", len(cfg.Providers), *configPath)
		// Mandatory proxy routing is a provider property; wire the same proxy
		// pool the gateway uses so keys behind proxies (e.g. opencode keys 2+)
		// can actually route. Optional proxy_sources.txt sits next to the config.
		proxySourcesPath := filepath.Join(filepath.Dir(*configPath), "proxy_sources.txt")
		proxySvc = newConfiguredProxyService(cfg, proxySourcesPath, 15*time.Minute)
		if proxyEnabled(cfg) || proxySvc.TorMode() {
			providerSrv.proxy.SetProxyService(proxySvc)
			providerSrv.proxy.UpdateRequiredReady()
			go proxySvc.Start(context.Background())
			log.Printf("opencode-serve: proxy service enabled (%d required ready)", proxySvc.RequiredReady())
		}
	} else {
		log.Printf("opencode-serve: no config (%v) and no upstream configured; --upstream required", err)
	}
	_ = proxySvc

	mux := http.NewServeMux()
	mux.HandleFunc("/global/health", handleHealth)
	mux.HandleFunc("/global/event", handleEvent)
	mux.HandleFunc("/doc", handleOpenAPI)
	mux.HandleFunc("/", handleRoot)

	if providerSrv != nil {
		mux.HandleFunc("/health", providerSrv.handleHealth)
		mux.HandleFunc("/v1/models", providerSrv.handleModels)
		mux.HandleFunc("/v1/chat/completions", providerSrv.handleChatCompletions)
		mux.HandleFunc("/metrics", providerSrv.handleMetrics)

		// Native opencode v2 API, so the same client can drive this server
		// and the official `opencode serve`.
		registerOCRoutes(mux, newOCAPI(providerSrv))
	} else {
		mux.HandleFunc("/health", handleHealthLLM)
		mux.HandleFunc("/v1/models", handleModels)
		mux.HandleFunc("/v1/chat/completions", handleChatCompletions)
		mux.HandleFunc("/metrics", handleMetrics)
	}

	handler := authMiddleware(corsMiddleware(mux, *cors), *username, *password)

	server := &http.Server{
		Addr:              *hostname + ":" + *port,
		Handler:           handler,
		ReadTimeout:       30 * time.Second,
		ReadHeaderTimeout: minContextTimeout,
		WriteTimeout:      5 * time.Minute,
		IdleTimeout:       60 * time.Second,
	}

	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdownCtx)
	}()

	log.Printf("opencode-serve listening on http://%s", server.Addr)
	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("Server error: %v", err)
	}
}

func handleHealth(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"healthy": true,
		"version": "1.0.0",
	})
}

func handleEvent(w http.ResponseWriter, r *http.Request) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "streaming unsupported", http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	flusher.Flush()
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-r.Context().Done():
			return
		case <-ticker.C:
			fmt.Fprintf(w, ": keepalive\n\n")
			flusher.Flush()
		}
	}
}

func handleOpenAPI(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	spec := map[string]any{
		"openapi": "3.1.1",
		"info": map[string]any{
			"title":       "opencode api",
			"version":     "1.0.0",
			"description": "opencode-serve (Go stripped-down)",
		},
		"paths": map[string]any{
			"/global/health": map[string]any{
				"get": map[string]any{
					"summary":   "Get server health and version",
					"responses": map[string]any{"200": map[string]any{"description": "healthy"}},
				},
			},
			"/global/event": map[string]any{
				"get": map[string]any{
					"summary":   "Get global events (SSE stream)",
					"responses": map[string]any{"200": map[string]any{"description": "event stream"}},
				},
			},
			"/health": map[string]any{
				"get": map[string]any{
					"summary":   "LLM serving health",
					"responses": map[string]any{"200": map[string]any{"description": "healthy"}},
				},
			},
			"/v1/models": map[string]any{
				"get": map[string]any{
					"summary":   "List available models",
					"responses": map[string]any{"200": map[string]any{"description": "model list"}},
				},
			},
			"/v1/chat/completions": map[string]any{
				"post": map[string]any{
					"summary":   "OpenAI-compatible chat completions",
					"responses": map[string]any{"200": map[string]any{"description": "completion"}},
				},
			},
			"/metrics": map[string]any{
				"get": map[string]any{
					"summary":   "Prometheus metrics",
					"responses": map[string]any{"200": map[string]any{"description": "metrics"}},
				},
			},
		},
	}
	_ = json.NewEncoder(w).Encode(spec)
}

func handleRoot(w http.ResponseWriter, r *http.Request) {
	_, _ = fmt.Fprintf(w, "opencode-serve running on %s\n", r.Host)
}

// corsAllowedOrigin reports whether the request's Origin is in the allowlist.
func corsAllowedOrigin(origins map[string]bool, wildcard bool, origin string) (string, bool) {
	if origin == "" {
		return "", false
	}
	if wildcard {
		return origin, true
	}
	if origins[origin] {
		return origin, true
	}
	return "", false
}

func corsMiddleware(next http.Handler, origins string) http.Handler {
	allowed := map[string]bool{}
	wildcard := false
	for _, o := range strings.Split(origins, ",") {
		o = strings.TrimSpace(o)
		switch {
		case o == "":
			continue
		case o == "*":
			wildcard = true
		default:
			allowed[o] = true
		}
	}
	allow := wildcard || len(allowed) > 0
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !allow {
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Add("Vary", "Origin")
		origin, ok := corsAllowedOrigin(allowed, wildcard, r.Header.Get("Origin"))
		if ok {
			w.Header().Set("Access-Control-Allow-Origin", origin)
			w.Header().Set("Access-Control-Allow-Headers", "Authorization, Content-Type")
		}
		if r.Method == http.MethodOptions {
			w.Header().Set("Access-Control-Allow-Methods", "GET, POST, OPTIONS")
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func authMiddleware(next http.Handler, user, pass string) http.Handler {
	protected := pass != ""
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !protected {
			next.ServeHTTP(w, r)
			return
		}
		u, p, ok := r.BasicAuth()
		if !ok || subtle.ConstantTimeCompare([]byte(u), []byte(user)) != 1 || subtle.ConstantTimeCompare([]byte(p), []byte(pass)) != 1 {
			w.Header().Set("WWW-Authenticate", `Basic realm="opencode"`)
			http.Error(w, "unauthorized", http.StatusUnauthorized)
			return
		}
		next.ServeHTTP(w, r)
	})
}
