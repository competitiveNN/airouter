//go:build opencode_serve

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

var (
	llmUpstream   string
	llmModel      string
	llmMaxConc    int
	llmSem        chan struct{}
	llmReqTotal   uint64
	llmReqErr     uint64
	llmInflight   int64
	llmHTTPClient *http.Client
)

func llmClient() *http.Client {
	if llmHTTPClient != nil {
		return llmHTTPClient
	}
	return http.DefaultClient
}

func initLLMServing() {
	if v := os.Getenv("OPENCODE_UPSTREAM_URL"); v != "" && llmUpstream == "" {
		llmUpstream = v
	}
	if v := os.Getenv("OPENCODE_MODEL"); v != "" && llmModel == "" {
		llmModel = v
	}
	if llmMaxConc <= 0 {
		llmMaxConc = 4
	}
	llmSem = make(chan struct{}, llmMaxConc)
	if llmModel == "" {
		llmModel = "default"
	}
}

func acquireLLMSlot(ctx context.Context) bool {
	select {
	case llmSem <- struct{}{}:
		atomic.AddInt64(&llmInflight, 1)
		return true
	case <-ctx.Done():
		return false
	}
}

func releaseLLMSlot() {
	select {
	case <-llmSem:
	default:
	}
	atomic.AddInt64(&llmInflight, -1)
}

type chatCompletionRequest struct {
	Model      string          `json:"model"`
	Messages   json.RawMessage `json:"messages"`
	Stream     bool            `json:"stream"`
	Tools      json.RawMessage `json:"tools,omitempty"`
	ToolChoice json.RawMessage `json:"tool_choice,omitempty"`
}

func handleModels(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	atomic.AddUint64(&llmReqTotal, 1)

	if llmUpstream != "" {
		u, _ := http.NewRequest(http.MethodGet, strings.TrimRight(llmUpstream, "/")+"/v1/models", nil)
		resp, err := llmClient().Do(u)
		if err == nil {
			defer resp.Body.Close()
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(resp.StatusCode)
			_, _ = io.Copy(w, resp.Body)
			return
		}
		atomic.AddUint64(&llmReqErr, 1)
	}

	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"object": "list",
		"data": []map[string]any{
			{"id": llmModel, "object": "model", "created": time.Now().Unix(), "owned_by": "opencode"},
		},
	})
}

func handleChatCompletions(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	atomic.AddUint64(&llmReqTotal, 1)

	body, err := io.ReadAll(io.LimitReader(r.Body, 8<<20))
	if err != nil {
		atomic.AddUint64(&llmReqErr, 1)
		http.Error(w, "bad request", http.StatusBadRequest)
		return
	}
	var req chatCompletionRequest
	if err := json.Unmarshal(body, &req); err != nil {
		atomic.AddUint64(&llmReqErr, 1)
		http.Error(w, "invalid json", http.StatusBadRequest)
		return
	}
	if req.Model == "" {
		req.Model = llmModel
	}

	if !acquireLLMSlot(r.Context()) {
		atomic.AddUint64(&llmReqErr, 1)
		http.Error(w, "server busy", http.StatusServiceUnavailable)
		return
	}
	defer releaseLLMSlot()

	if llmUpstream == "" {
		atomic.AddUint64(&llmReqErr, 1)
		http.Error(w, "no upstream configured", http.StatusBadGateway)
		return
	}

	upstreamURL := strings.TrimRight(llmUpstream, "/") + "/v1/chat/completions"
	uReq, err := http.NewRequestWithContext(r.Context(), http.MethodPost, upstreamURL, bytes.NewReader(body))
	if err != nil {
		atomic.AddUint64(&llmReqErr, 1)
		http.Error(w, "upstream error", http.StatusBadGateway)
		return
	}
	uReq.Header.Set("Content-Type", "application/json")
	if auth := r.Header.Get("Authorization"); auth != "" {
		uReq.Header.Set("Authorization", auth)
	}

	resp, err := llmClient().Do(uReq)
	if err != nil {
		atomic.AddUint64(&llmReqErr, 1)
		http.Error(w, "upstream request failed", http.StatusBadGateway)
		return
	}
	defer resp.Body.Close()

	for k, vv := range resp.Header {
		if skipUpstreamHeader(k) {
			continue
		}
		for _, v := range vv {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(resp.StatusCode)

	if req.Stream {
		flusher, _ := w.(http.Flusher)
		reader := bufio.NewReader(resp.Body)
		for {
			line, err := reader.ReadString('\n')
			if line != "" {
				_, _ = io.WriteString(w, line)
				if flusher != nil {
					flusher.Flush()
				}
			}
			if err != nil {
				break
			}
		}
	} else {
		_, _ = io.Copy(w, resp.Body)
	}
}

// skipUpstreamHeader reports whether an upstream response header must not
// reach the client.
//
// Go's transport already decoded the upstream body for us: chunked framing is
// removed by resp.Body, and gzip is decoded because the transport adds
// Accept-Encoding: gzip itself. Copying those headers on would tell the
// client the body is still gzip-framed or chunk-framed when it is plain bytes,
// so the client either fails to parse it or hangs waiting for a chunk that is
// not there. Connection/Keep-Alive are hop-by-hop: they describe the upstream
// socket, not the client's.
//
// Content-Length is dropped for the same reason in the streaming case: the
// bytes we forward are the DECODED ones, so the upstream's length does not
// describe them.
func skipUpstreamHeader(k string) bool {
	switch http.CanonicalHeaderKey(k) {
	case "Content-Length", "Content-Encoding", "Transfer-Encoding",
		"Connection", "Keep-Alive", "Proxy-Authenticate", "Proxy-Authorization", "Te", "Trailer":
		return true
	}
	return false
}

func handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/plain; version=0.0.4")
	fmt.Fprintf(w, "opencode_serve_requests_total %d\n", atomic.LoadUint64(&llmReqTotal))
	fmt.Fprintf(w, "opencode_serve_errors_total %d\n", atomic.LoadUint64(&llmReqErr))
	fmt.Fprintf(w, "opencode_serve_inflight %d\n", atomic.LoadInt64(&llmInflight))
	fmt.Fprintf(w, "opencode_serve_max_concurrency %d\n", llmMaxConc)
}

func handleHealthLLM(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"healthy":  true,
		"version":  "1.0.0",
		"model":    llmModel,
		"inflight": atomic.LoadInt64(&llmInflight),
		"upstream": llmUpstream != "",
	})
}

func parseIntFlag(v string, def int) int {
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil || n <= 0 {
		return def
	}
	return n
}
