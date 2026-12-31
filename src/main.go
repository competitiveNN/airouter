//go:build !commandcode_proxy && !airouter_proxy && !opencode_serve

package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"syscall"
	"time"
)

func main() {
	configPath := flag.String("config", "config.yaml", "Path to configuration file")
	port := flag.String("port", "8080", "Port to listen on")
	gatewayAPIKey := flag.String("api-key", "", "Gateway API key (optional, can be set via GATEWAY_API_KEY env var)")
	allowNoAuth := flag.Bool("allow-no-auth", false, "Allow running without an API key (INSECURE: all endpoints including admin become unauthenticated)")
	warmup := flag.Bool("warmup", false, "Warm up model profiles on startup (fires test requests to each provider)")
	toolCalls := flag.Bool("tool-calls", false, "Enable all tool-call handling: synthesized tool-call events, model patches that rescue a call trapped inside a thinking block, and the leaked-markup scrubber (disabled by default for compatibility)")
	pruneStats := flag.String("prune-stats", "", "Prune the dashboard stats journal at PATH to the 30-day retention window, then exit")
	disableUsageAnalytics := flag.Bool("disable-usage-analytics", false, "Disable usage analytics/telemetry (dashboard attempt ring, journal, and daily rollups) to save RAM")
	flag.Parse()

	// The prune mode is a maintenance operation, not a gateway: it
	// rewrites one file and exits before anything else starts, so the
	// systemd timer that runs it needs no API key and no config.
	if *pruneStats != "" {
		kept, err := pruneDashboardJournal(*pruneStats)
		if err != nil {
			log.Fatalf("Failed to prune stats journal %s: %v", *pruneStats, err)
		}
		log.Printf("Pruned stats journal %s: %d ticks kept", *pruneStats, kept)
		return
	}

	if *gatewayAPIKey == "" {
		*gatewayAPIKey = os.Getenv("GATEWAY_API_KEY")
	}

	if *gatewayAPIKey == "" && !*allowNoAuth {
		log.Fatalf("No gateway API key configured. Set GATEWAY_API_KEY or -api-key, or pass -allow-no-auth to disable authentication (not recommended).")
	}

	cfg, err := LoadConfig(*configPath)
	if err != nil {
		log.Fatalf("Failed to load config: %v", err)
	}

	// Cap the process heap at a soft ceiling sized from the gateway's real
	// worst case, so the GC only pressures actual leaks and never thrashes
	// against an unreachable target. A fixed 20MB cap was below the live
	// heap of a single `large` request (32MiB body cap), so every such
	// request — and any concurrent traffic — kept the GC spinning across
	// all cores. An explicit GOMEMLIMIT in the environment wins (Go reads
	// it natively); otherwise AIROUTER_MEM_LIMIT overrides the computed
	// default.
	if os.Getenv("GOMEMLIMIT") == "" {
		debug.SetMemoryLimit(gatewayMemoryLimit(cfg))
	}

	cooldownPath := filepath.Join(filepath.Dir(*configPath), defaultCooldownDBName)
	router := NewRouter(cfg, cooldownPath)
	proxy := NewProxy(cfg)
	proxy.SetProtocolResolver(router.ProtocolFor)

	ctx, cancel := context.WithCancel(context.Background())

	proxySourcesPath := filepath.Join(filepath.Dir(*configPath), "proxy_sources.txt")
	if proxySvc := wireTorProxyService(cfg, proxy, proxySourcesPath); proxySvc != nil {
		go proxySvc.Start(ctx)
		defer proxySvc.Stop()
		log.Printf("Proxy service enabled (tor mode, %d instances)", proxySvc.TorInstances())
	}

	gateway := NewGatewayContext(router, proxy, cfg, *configPath, *gatewayAPIKey, *allowNoAuth)
	router.SetMetrics(gateway.metrics)
	proxy.SetMetrics(gateway.metrics)
	proxy.SetToolCalls(*toolCalls)

	// Dashboard telemetry: advance the per-minute attempt ring, persist the
	// journal, and keep durable daily usage rollups so the dashboard's
	// daily/weekly/monthly analytics have real time-bucketed and historical
	// data instead of a single never-advancing tick. StartDashboardTelemetry is
	// idempotent; the returned stop flushes the rollup and quiesces the ticker
	// goroutine on shutdown.
	stateDir := filepath.Dir(*configPath)
	if *disableUsageAnalytics {
		gateway.metrics.DisableUsageAnalytics()
		log.Printf("Usage analytics disabled (-disable-usage-analytics): no ring/journal/rollup telemetry")
	}
	if err := gateway.metrics.EnableUsageRollup(filepath.Join(stateDir, "usage-daily.json")); err != nil {
		log.Printf("Usage rollup disabled: %v", err)
	}
	stopDashboardTelemetry := gateway.metrics.StartDashboardTelemetry(filepath.Join(stateDir, "dashboard-journal.jsonl"))
	defer stopDashboardTelemetry()
	// Return idle arenas to the OS after the one-off startup allocations
	// (config load, cooldown restore, dashboard journal replay) so the
	// steady-state RSS reflects live data, not retained heap arenas.
	debug.FreeOSMemory()

	// Direct API exposure: providers with api_port set get a listener on
	// that port, serving the OpenAI-compatible direct surface.
	directServers := directAPIServers(cfg, gateway)
	for _, ds := range directServers {
		go func(s *http.Server) {
			log.Printf("Starting direct API listener on %s", s.Addr)
			if err := s.ListenAndServe(); err != nil && err != http.ErrServerClosed {
				log.Printf("Direct API listener %s error: %v", s.Addr, err)
			}
		}(ds)
	}

	// Hot-reload the config when the file changes on disk so fallback chains
	// and providers can be updated without restarting the server.
	go watchConfig(ctx, *configPath, gateway)

	mux := http.NewServeMux()
	mux.HandleFunc("/chat", gateway.HandleChatPage)
	mux.HandleFunc("/chat/completions", gateway.HandleWebChatCompletions)
	mux.HandleFunc("/chat/responses", gateway.HandleWebChatResponses)
	mux.HandleFunc("/chat/models", gateway.HandleWebChatModels)
	mux.HandleFunc("/chat/check", gateway.HandleWebChatCheck)
	mux.HandleFunc("/chat/discover", gateway.HandleWebChatDiscover)
	mux.HandleFunc("/v1/models", gateway.HandleModels)
	mux.HandleFunc("/v1/chat/completions", gateway.HandleChatCompletions)
	mux.HandleFunc("/v1/responses", gateway.HandleResponses)
	mux.HandleFunc("/v1/responses/ws", gateway.HandleResponsesWebSocket)
	mux.HandleFunc("/health", gateway.HandleHealth)
	mux.HandleFunc("/metrics", gateway.HandleMetrics)
	mux.HandleFunc("/v1/airouter/state", gateway.HandleAirouterState)
	mux.HandleFunc("/admin/dashboard", gateway.HandleAdminDashboard)
	mux.HandleFunc("/admin/dashboard/data", gateway.HandleAdminDashboardData)
	mux.HandleFunc("/admin/dashboard/intel", gateway.HandleAdminDashboardIntelData)
	mux.HandleFunc("/admin/intelligence-matrix", gateway.HandleAdminIntelligenceMatrix)
	mux.HandleFunc("/admin/dashboard/usage", gateway.HandleAdminUsageAnalytics)
	mux.HandleFunc("/admin/chains", gateway.HandleAdminChains)
	mux.HandleFunc("/admin/priority", gateway.HandleAdminPriorityBoost)
	mux.HandleFunc("/admin/cooldowns", gateway.HandleAdminCooldowns)
	mux.HandleFunc("/admin/config", gateway.HandleAdminConfig)
	mux.HandleFunc("/admin/config/editor", gateway.HandleAdminConfigEditor)
	mux.HandleFunc("/admin/config/edit", gateway.HandleAdminConfigEditor)
	mux.HandleFunc("/admin/config-editor", gateway.HandleAdminConfigEditor)
	mux.HandleFunc("/admin/providers", gateway.HandleAdminProviders)
	mux.HandleFunc("/admin/sessions", gateway.HandleAdminSessions)
	mux.HandleFunc("/admin/", gateway.HandleAdminDashboard)

	// recoveryMiddleware wraps handlers to catch panics so a single bad
	// request can't take down the entire server.
	server := &http.Server{
		Addr:              ":" + *port,
		Handler:           recoveryMiddleware(mux),
		ReadTimeout:       30 * time.Second,
		ReadHeaderTimeout: minContextTimeout,
		// WriteTimeout must never cut off a cycling walk before the cycle
		// ceiling stops it: cycleWallClock(smart) is ~7.5 min for the full
		// chain, so 5 min killed dead-chain walks mid-flight. The cycle
		// ceiling (budgetState.cycleLimit) and the client disconnect are the
		// real bounds; this is just a backstop above them.
		WriteTimeout: 30 * time.Minute,
		IdleTimeout:  60 * time.Second,
	}

	defer cancel()

	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh
		log.Println("Shutting down...")
		cancel()
		// The shutdown deadline is the daemon's own lifecycle budget, not an
		// upstream deadline: it decides how long the process takes to stop,
		// and it is never observed by a client as a deadline error.
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer shutdownCancel()
		server.Shutdown(shutdownCtx)
		for _, ds := range directServers {
			ds.Shutdown(shutdownCtx)
		}
	}()

	log.Printf("Starting minimal airouter on port %s", *port)
	log.Printf("Config: %s", *configPath)
	log.Printf("Models: %v", LogicalModels)
	log.Printf("Tool calls (coalesced): %v", *toolCalls)

	if *warmup {
		log.Println("Warming up model profiles in the background...")
		go proxy.Warmup(ctx)
	}
	for name, p := range cfg.Providers {
		keyStatus := "no key"
		if p.APIKey() != "" {
			keyStatus = "configured"
		}
		log.Printf("Provider: %s (%s) - %s", name, p.URL, keyStatus)
	}
	for name, m := range cfg.Models {
		log.Printf("Model: %s -> chain length %d", name, len(m.Chain))
	}

	if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		log.Fatalf("Server error: %v", err)
	}

	<-ctx.Done()
	gateway.Close()
	router.Close()
	log.Println("Server stopped")
}

// directAPIServers builds one extra HTTP server per distinct api_port in the
// config: every provider that declares api_port <port> is grouped under that
// port, and the group is served by a CommandCodeShim so its /v1/chat/
// completions surface accepts any of the group's concrete model ids.
func directAPIServers(cfg *Config, gateway *GatewayContext) []*http.Server {
	var names []string
	for name := range cfg.Providers {
		names = append(names, name)
	}
	sort.Strings(names)
	byPort := map[int][]string{}
	var ports []int
	for _, name := range names {
		p := cfg.Providers[name]
		if p.APIPort > 0 {
			if _, ok := byPort[p.APIPort]; !ok {
				ports = append(ports, p.APIPort)
			}
			byPort[p.APIPort] = append(byPort[p.APIPort], name)
		}
	}
	var servers []*http.Server
	for _, port := range ports {
		shim := NewCommandCodeShim(gateway, byPort[port], 0)
		if !shim.Enabled() {
			continue
		}
		servers = append(servers, &http.Server{
			Addr:              ":" + strconv.Itoa(port),
			Handler:           recoveryMiddleware(shim.Handler()),
			ReadTimeout:       5 * time.Minute,
			ReadHeaderTimeout: 60 * time.Second,
			WriteTimeout:      30 * time.Minute,
			IdleTimeout:       10 * time.Minute,
		})
	}
	return servers
}

func flagBool(b *bool) bool {
	if b == nil {
		return false
	}
	return *b
}

// Memory-limit sizing for the gateway heap. The soft ceiling must sit above
// the worst-case LIVE heap — every in-flight attempt holding its largest
// request body plus its streaming buffers — because a ceiling below the live
// heap makes the GC cycle continuously (GC assist spinning on every core)
// while never reaching the target. The concurrency cap already bounds the
// number of in-flight attempts, so the body caps bound the memory; the soft
// limit only needs to catch leaks beyond that.
const (
	memLimitBase    = 256 << 20                     // base for sessions, router state, metrics, dashboard ring
	memLimitPerSlot = maxLargeRequestBytes + 16<<20 // body cap + SSE/buffer slack per attempt
	memLimitMin     = 256 << 20
	memLimitMax     = 4 << 30
	memLimitEnv     = "AIROUTER_MEM_LIMIT"
)

// gatewayMemoryLimit returns the soft heap ceiling in bytes: AIROUTER_MEM_LIMIT
// when set, otherwise base + per-slot worst case for the configured upstream
// concurrency, clamped to [memLimitMin, memLimitMax].
func gatewayMemoryLimit(cfg *Config) int64 {
	if raw := strings.TrimSpace(os.Getenv(memLimitEnv)); raw != "" {
		if n, err := parseByteSize(raw); err == nil && n > 0 {
			return n
		}
		log.Printf("ignoring unparseable %s=%q", memLimitEnv, raw)
	}
	concurrency := defaultMaxUpstreamConcurrency
	if cfg != nil {
		if n := cfg.Preferences.MaxUpstreamConcurrencyValue(); n > 0 {
			concurrency = n
		}
	}
	limit := int64(memLimitBase) + int64(concurrency)*memLimitPerSlot
	if limit < memLimitMin {
		limit = memLimitMin
	}
	if limit > memLimitMax {
		limit = memLimitMax
	}
	return limit
}

// parseByteSize parses a byte count with an optional B/KiB/MiB/GiB/TiB
// suffix (case-insensitive), or a plain byte count.
func parseByteSize(s string) (int64, error) {
	s = strings.TrimSpace(s)
	mult := int64(1)
	num := s
	for suffix, m := range map[string]int64{
		"tib": 1 << 40, "tb": 1 << 40, "gib": 1 << 30, "gb": 1 << 30,
		"mib": 1 << 20, "mb": 1 << 20, "kib": 1 << 10, "kb": 1 << 10,
	} {
		if strings.HasSuffix(strings.ToLower(s), suffix) {
			mult = m
			num = strings.TrimSpace(s[:len(s)-len(suffix)])
			break
		}
	}
	f, err := strconv.ParseFloat(num, 64)
	if err != nil || f < 0 {
		return 0, fmt.Errorf("bad byte size %q", s)
	}
	return int64(f * float64(mult)), nil
}
