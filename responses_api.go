package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"
)

// HandleResponses serves POST /v1/responses, the Open Responses / OpenAI
// Responses surface.
//
// The request is translated to the Chat Completions shape the upstream
// providers understand, then routed through the same fallback chain, error
// state and session machinery as /v1/chat/completions. A client on either
// surface therefore shares one session per conversation, and an error
// recorded by one is observed by the other.
//
// The response (or SSE stream) is then re-shaped into the Responses envelope
// the client expects.
func (g *GatewayContext) HandleResponses(w http.ResponseWriter, r *http.Request) {
	start := time.Now()
	if !g.checkAuth(r) {
		writeAPIError(w, 401, "Invalid API key", "authentication_error", "invalid_api_key")
		g.recordRequest("", 401, time.Since(start))
		return
	}
	if r.Method != http.MethodPost {
		writeAPIError(w, 405, "Method not allowed", "invalid_request_error", "method_not_allowed")
		g.recordRequest("", 405, time.Since(start))
		return
	}

	r.Body = http.MaxBytesReader(w, r.Body, maxLargeRequestBytes)
	raw, releaseRaw, err := readRequestBodyPooled(r)
	if err != nil {
		writeAPIError(w, 400, "Failed to read request body", "invalid_request_error", "bad_request")
		g.recordRequest("", 400, time.Since(start))
		return
	}
	defer releaseRaw()

	// Translate the Responses request to the chat body forwarded upstream.
	// responsesInboundTranslate tries the span fast path first and falls back
	// to the decode+translate+encode oracle on any shape it does not fully
	// understand, so the forwarded body is identical either way.
	model, body, chatReq, preTokens, terr := responsesInboundTranslate(raw)
	if terr != nil {
		switch {
		case errors.Is(terr, errResponsesUnknownModel):
			writeAPIError(w, 400, fmt.Sprintf("Unknown model: %s. Available: %s", model, strings.Join(LogicalModels, ", ")), "invalid_request_error", "model_not_found")
			g.recordRequest("", 400, time.Since(start))
		case errors.Is(terr, errResponsesTooLarge):
			writeAPIError(w, 413, "Request body too large", "invalid_request_error", "request_too_large")
			g.recordRequest(model, 413, time.Since(start))
		case errors.Is(terr, errResponsesBadJSON):
			writeAPIError(w, 400, "Invalid JSON", "invalid_request_error", "bad_json")
			g.recordRequest("", 400, time.Since(start))
		case errors.Is(terr, errResponsesBadInput):
			writeAPIError(w, 400, "Invalid input items", "invalid_request_error", "bad_input")
			g.recordRequest("", 400, time.Since(start))
		default:
			writeAPIError(w, http.StatusBadRequest, "Failed to encode upstream request", "invalid_request_error", "encode_failed")
			g.recordRequest(model, http.StatusBadRequest, time.Since(start))
		}
		return
	}

	// Default max_tokens if the client omitted it (same rule as chat
	// completions). chatReq.MaxTokens mirrors req.MaxOutputTokens, so the
	// parsed check is correct for the Responses surface too.
	bs := scanRequestBody(body)
	if chatReq.MaxTokens == nil {
		if def := g.defaultMaxTokensForModel(model); def > 0 {
			body, bs = injectMaxTokensScanned(body, bs, def)
		}
	}

	// Vision is detected on the translated chat body, since that is what the
	// provider will see. The Responses input form (input_image) is translated
	// to an image_url chat part, so the standard chat marker is present.
	sessionID := bodySessionIDScanned(body, bs)

	// Same up-front context check as the chat surface: a prompt no reachable
	// model can hold would otherwise spend the whole interruption budget on
	// attempts that cannot produce anything. See HandleChatCompletions.
	if preTokens > 0 {
		if fits, largest := g.router.ContextCapacity(model, preTokens); !fits {
			msg := fmt.Sprintf("Request is about %d tokens, which exceeds every %s model's context window (largest advertised: %d tokens). Reduce the conversation, or use a model whose window fits it.", preTokens, model, largest)
			writeAPIError(w, 400, msg, "invalid_request_error", "context_length_exceeded")
			g.recordRequest(model, 400, time.Since(start))
			return
		}
	}

	if chatReq.Stream {
		g.handleResponsesStream(w, r, body, chatReq, sessionID, bs)
		return
	}
	g.handleResponsesCompletion(w, r, body, chatReq, sessionID, bs)
}

// handleResponsesCompletion drives the non-streaming /v1/responses fallback
// loop. It mirrors handleCompletion: select an endpoint, forward, and on
// failure mark it tried, record an error, and move to the next in the chain.
func (g *GatewayContext) handleResponsesCompletion(w http.ResponseWriter, r *http.Request, body []byte, req *ChatCompletionRequest, sessionID string, bs *bodyScan) {
	start := time.Now()
	ctx := r.Context()
	tokens := estimateTokens(req)
	timeout := requestAttemptTimeout(tokens)
	g.logContextSubset(sessionID, req.Model, tokens)
	// Wall-clock budget for this request's fallback walk. Shared policy with
	// the chat loops: this path was the one that shipped unbounded for a
	// while, so it must use the same bound rather than its own copy.
	chainLen := g.router.ChainLength(req.Model)
	walk := newBudgetState(start, timeout, chainLen)

	maxAttempts := chainLen*3 + 1
	if maxAttempts <= 1 {
		maxAttempts = 1
	}
	tried := map[string]bool{}

	// The session is inflight for the lifetime of the request, mirroring
	// handleCompletion: the deferred untrack covers every exit path.
	servingModel := g.router.ServingChain(sessionID)
	if servingModel == "" {
		servingModel = req.Model
	}
	f30, l30, tags := previewSnippetsScanned(body, bs)
	g.inflight.TrackWithPreview(sessionID, servingModel, "", f30, l30, tags)
	defer g.inflight.Untrack(sessionID)
	// One vision scan per request, not per attempt (see handleCompletion).
	needsVision := requestHasVisionScanned(body, bs)

	for {
		if ctx.Err() != nil {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(200)
			json.NewEncoder(w).Encode(map[string]any{
				"choices": []any{
					map[string]any{
						"message": map[string]any{
							"role":    "assistant",
							"content": "Request was cancelled. Please try again.",
						},
						"finish_reason": "stop",
					},
				},
			})
			g.recordRequest(req.Model, 200, time.Since(start))
			return
		}
		if walk.exhaustedNow() {
			log.Printf("[debug] session=%s model=%s -> responses fallback pass spent its budget after %d attempts in %v (budget %v); cycling the %s chain again", sessionID, req.Model, walk.attempts, walk.elapsed().Round(time.Millisecond), walk.budget, req.Model)
			switch g.cycleOrAnswer(ctx, walk, tried, nil) {
			case cycleAgain:
				continue
			case cycleDenied:
				g.writeCycleExhausted(w, sessionID, walk.elapsed())
				g.recordRequest(req.Model, 503, time.Since(start))
				return
			default:
				g.recordRequest(req.Model, 499, time.Since(start))
				return
			}
		}
		if walk.attempts >= maxAttempts {
			log.Printf("[debug] session=%s model=%s -> fallback attempt limit (%d) reached in %v; cycling the %s chain again", sessionID, req.Model, maxAttempts, walk.elapsed().Round(time.Millisecond), req.Model)
			switch g.cycleOrAnswer(ctx, walk, tried, nil) {
			case cycleAgain:
				continue
			case cycleDenied:
				g.writeCycleExhausted(w, sessionID, walk.elapsed())
				g.recordRequest(req.Model, 503, time.Since(start))
				return
			default:
				g.recordRequest(req.Model, 499, time.Since(start))
				return
			}
		}
		walk.next()

		ep, _ := g.router.SelectEndpointForTokens(req.Model, sessionID, needsVision, tried, tokens)
		if ep == nil {
			if chainLen == 0 {
				// A genuinely empty chain: nothing to cycle.
				log.Printf("[debug] session=%s model=%s -> empty chain; returning 200 degraded", sessionID, req.Model)
				g.writeDegradedCompletion(w, sessionID)
				g.recordRequest(req.Model, 200, time.Since(start))
				return
			}
			// One full pass of the chain failed: cycle it again rather than
			// degrade.
			log.Printf("[debug] session=%s model=%s -> full pass of the %s chain failed after %d attempts in %v; cycling the chain again", sessionID, req.Model, req.Model, walk.attempts, walk.elapsed().Round(time.Millisecond))
			switch g.cycleOrAnswer(ctx, walk, tried, nil) {
			case cycleAgain:
				continue
			case cycleDenied:
				g.writeCycleExhausted(w, sessionID, walk.elapsed())
				g.recordRequest(req.Model, 503, time.Since(start))
				return
			default:
				g.recordRequest(req.Model, 499, time.Since(start))
				return
			}
		}

		// Refresh which endpoint is generating for this session before
		// the upstream call, so a mid-request fallback shows the
		// correct endpoint in the dashboard's inflight panel. Re-key under the
		// serving chain so the fallback is reflected correctly.
		g.inflight.UpdateEndpoint(sessionID, ep.Key())
		g.inflight.UpdateServingModel(sessionID, g.router.ServingChain(sessionID))

		// attemptStart times this single upstream call; `start` above is the
		// request-level clock every recordRequest below measures against.
		attemptStart := time.Now()
		// The provider's own interruption ceiling bounds how much silence
		// this endpoint may put in front of the client. It is the smaller
		// of the ceiling and what the fallback walk has left, so a provider
		// configured for a short window (a local endpoint that answers in
		// milliseconds) does not hold a client open for a full 30s attempt.
		// Command Code prefill is slower than the size-derived estimate;
		// floor the per-attempt budget at max_interruption (see api.go).
		attemptBase := minDuration(g.computeAttemptBase(*ep, timeout, tokens), attemptCeiling(tokens))
		attemptTimeout := walk.attemptTimeout(attemptBase)
		if attemptTimeout <= 0 {
			if attemptBase > 0 {
				// The walk ran out of TIME, not the endpoint out of timeout:
				// a VISIBLE failure (503), never the empty 200.
				log.Printf("[debug] session=%s model=%s -> fallback budget exhausted after %d attempts in %v; answering 503", sessionID, req.Model, walk.attempts, walk.elapsed().Round(time.Millisecond))
				g.writeCycleExhausted(w, sessionID, walk.elapsed())
				g.recordRequest(req.Model, 503, time.Since(start))
				return
			}
			// Only a non-positive computed base reaches this: there is
			// nothing to retry it with.
			log.Printf("[debug] session=%s model=%s -> non-positive attempt timeout for %s/%s in %v; returning 200 degraded", sessionID, req.Model, ep.Provider, ep.Model, walk.elapsed().Round(time.Millisecond))
			g.writeDegradedCompletion(w, sessionID)
			g.recordRequest(req.Model, 200, time.Since(start))
			return
		}
		reqCtx, cancel := context.WithTimeout(ctx, attemptTimeout)
		var lastErr error
		var resp *http.Response
		gotResp := false
		fwdCancel := func() {}
		maxProxyTries := g.proxy.proxyTries(ep)
		if maxProxyTries <= 0 {
			maxProxyTries = 1
		}
		var usedProxy bool
		var ccParts *ccEnvelopeParts
		if g.proxy.effectiveProtocol(ep) == protocolCommandCode {
			ccParts, _ = ccPartsForBody(body, bs)
		}
		for proxyTry := 0; proxyTry < maxProxyTries; proxyTry++ {
			// bs is the scan of this exact body (the non-stream walk re-sends
			// it unchanged on every attempt; only the stream walk rebuilds
			// bodies via appendAssistantMessage, hence nil there).
			r, fc, err := g.proxy.ForwardOpts(reqCtx, body, *ep, sessionID, bs, ccParts)
			fwdCancel = fc
			if err != nil {
				var pErr *ProxyError
				if errors.As(err, &pErr) {
					// Proxy failure: mark the proxy down and try again with a
					// different proxy on the same endpoint. ProxyURL() is "" when
					// no proxy carried the attempt (mandatory-proxy provider with
					// an empty pool): nothing to mark down, and the failure still
					// belongs to the proxy configuration, not the endpoint.
					usedProxy = true
					if url := pErr.ProxyURL(); url != "" {
						g.proxy.MarkProxyDown(url, proxyCooldown)
					}
					fwdCancel()
					lastErr = err
					continue
				}
				fwdCancel()
				lastErr = err
				break
			}
			resp = r
			gotResp = true
			usedProxy = g.proxy.proxyTries(ep) > 0
			break
		}
		if !gotResp {
			cancel()
			fwdCancel()
			g.recordAttempt(ep, time.Since(attemptStart), false)
			var pErr *ProxyError
			if !errors.As(lastErr, &pErr) && errors.Is(lastErr, context.Canceled) {
				// Same contract as the chat-completion path: a proxied attempt
				// returns a *ProxyError (excluded above), a direct attempt
				// returns a *ProviderError wrapping the upstream's transport
				// failure, and only the client's own request-context
				// cancellation means the client went away. See the matching
				// comment in api.go's handleCompletion.
				//
				// A client that is gone gets no body (the disconnect is the one
				// exit that writes nothing); a client that is still on the line
				// gets the 499, because that client is waiting for an answer.
				if r.Context().Err() == nil {
					writeAPIError(w, 499, "Client disconnected", "server_error", "client_disconnected")
				}
				g.recordTransportDrop()
				g.recordRequest(req.Model, 499, time.Since(start))
				return
			}
			tried[ep.Key()] = true
			g.recordFallback(ep, lastErr, 0, lastErr.Error(), usedProxy)
			isSaturated := errors.Is(lastErr, ErrUpstreamSaturated)
			if !errors.As(lastErr, &pErr) && !isSaturated && !isAuthShapeError(lastErr) {
				// Only demote the endpoint for non-proxy errors; a proxy
				// fault already landed on the proxy via MarkProxyDown above.
				// Upstream saturation is a gateway-wide concurrency limit, not
				// an endpoint fault, so it must not demote or skip the endpoint
				// either (same rule as the chat path in api.go).
				g.router.RecordErrorFromError(ep, lastErr)
			}
			if isTimeoutFailure(lastErr) {
				if walk.increaseTimeoutMultiplier(timeout) {
					log.Printf("[debug] session=%s model=%s -> responses timeout on %s/%s, increasing timeout multiplier to %.2f for subsequent attempts",
						sessionID, req.Model, ep.Provider, ep.Model, walk.timeoutMultiplier)
				}
			}
			if !isSaturated {
				g.skipSameHostOnTransportFailure(ep, lastErr, tried)
			}
			g.recordEndpointError()
			continue
		}

		respBody, readErr := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamBodyBytes+1))
		resp.Body.Close()
		cancel()
		fwdCancel()
		if readErr != nil {
			g.recordAttempt(ep, time.Since(attemptStart), false)
			tried[ep.Key()] = true
			g.recordFallback(ep, readErr, 502, readErr.Error(), usedProxy)
			g.router.RecordErrorFromError(ep, readErr)
			g.recordEndpointError()
			// Deliberately NOT recordRequest: the walk continues, so this 502
			// belongs to one upstream ATTEMPT (recordAttempt above counts it),
			// not to the client-facing outcome the loop will still produce.
			continue
		}
		if len(respBody) > maxUpstreamBodyBytes {
			readErr = fmt.Errorf("upstream body exceeds %d bytes", maxUpstreamBodyBytes)
			g.recordAttempt(ep, time.Since(attemptStart), false)
			tried[ep.Key()] = true
			g.recordFallback(ep, readErr, 502, readErr.Error(), usedProxy)
			g.router.RecordErrorFromError(ep, readErr)
			g.recordEndpointError()
			continue
		}

		if resp.StatusCode != 200 {
			// Command Code error statuses are remapped to the
			// OpenAI-equivalent statuses the client and the ranking
			// expect: 402 payment-required counts as a rate limit,
			// 5xx as a retryable upstream error, and an unlisted
			// status becomes a 502 rather than a generic failure.
			if ep.UpstreamProtocol() == protocolCommandCode {
				if mapped := ccMapError(resp.StatusCode, respBody); mapped != nil {
					resp.StatusCode = mapped.StatusCode
					respBody = mapped.Body
				}
			}

			g.recordAttempt(ep, time.Since(attemptStart), false)
			tried[ep.Key()] = true
			g.recordFallback(ep, nil, resp.StatusCode, string(respBody), usedProxy)
			// RecordError is the single accounting point: it increments the
			// endpoint's error count, which demotes it in the ranking. Nothing
			// else is charged for this failure. An auth-shape refusal skips
			// it: the retry in the proxy already re-presented the key
			// correctly, and the refusal says nothing about this endpoint.
			if !isAuthShapeFailure(resp.StatusCode, respBody) {
				g.router.RecordError(ep, resp.StatusCode, string(respBody))
				g.recordEndpointError()
			}
			// Attempt-level status, not the client-facing one: the walk continues.
			continue
		}

		// Model patches rewrite provider-specific output artifacts
		// (e.g. tool calls a model traps inside its thinking
		// block) before the body is parsed, so the parsed
		// completion carries the rescued tool calls. Tool-call
		// handling is one flag: with -tool-calls off the body
		// reaches the client as the upstream produced it.
		if g.proxy.ToolCallsEnabled() {
			if patch := modelPatchFor(ep.Model); patch != nil {
				respBody = patchWithSchemas(patch, parseToolSchemasScanned(body, bs)).TransformCompletion(respBody)
			}
			// Drop leaked tool-call markup from the content field, whatever
			// the model: it is garbage to the client and never executes.
			if cleaned, calls := ScrubMarkupBody(respBody); len(calls) > 0 || !bytes.Equal(cleaned, respBody) {
				respBody = cleaned
			}
		}

		chat, err := parseChatResponse(respBody)
		if err != nil {
			// A 200 that isn't a usable completion is a provider fault, not a
			// client error: mark it and fall through to the next model.
			g.recordAttempt(ep, time.Since(attemptStart), false)
			tried[ep.Key()] = true
			g.recordFallback(ep, err, 0, err.Error(), usedProxy)
			g.router.RecordError(ep, 502, err.Error())
			g.recordEndpointError()
			continue
		}

		g.router.RecordSuccess(ep)
		g.router.RebindSessionOnSuccess(sessionID, *ep, tried)
		g.recordAttempt(ep, time.Since(attemptStart), true)
		if chat.Usage != nil && chat.Usage.CompletionTokens > 0 {
			g.router.RecordTPS(*ep, float64(chat.Usage.CompletionTokens)/time.Since(attemptStart).Seconds())
			if g.metrics != nil {
				g.metrics.RecordDashboardTokens(ep.Key(), int64(chat.Usage.CompletionTokens))
			}
		}
		env := buildResponseEnvelope(chat, req.Model)
		respBytes, _ := json.Marshal(env)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		w.Write(respBytes)
		// The upstream produced the answer and the client received it: the
		// session has output, so its model counts as inflight.
		g.inflight.MarkOutput(sessionID)
		fwdCancel()
		g.recordLastResponse(sessionID, respBytes)
		g.recordRequest(req.Model, 200, time.Since(start))
		return
	}
}

// handleResponsesStream drives the streaming /v1/responses fallback loop.
//
// Unlike the chat stream path, it cannot forward raw upstream SSE: the client
// expects Responses events, so every event must be re-shaped. The chat path's
// "replay partial output on fallback" trick therefore does not apply here --
// we buffer the first token and, on a mid-stream failure, fall back to the
// next model and re-emit that model's output as the continuation of the same
// response. Any text already emitted to the client is carried into the
// retry as prior assistant context so the new model continues rather than
// restarting.
func (g *GatewayContext) handleResponsesStream(w http.ResponseWriter, r *http.Request, body []byte, req *ChatCompletionRequest, sessionID string, bs *bodyScan) {
	start := time.Now()
	ctx := r.Context()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")

	flusher, ok := w.(http.Flusher)
	if !ok {
		// The writer cannot stream; degrade to a non-streaming JSON
		// completion rather than returning 503 to the client.
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(200)
		json.NewEncoder(w).Encode(map[string]any{
			"choices": []any{
				map[string]any{
					"message": map[string]any{
						"role":    "assistant",
						"content": "Streaming not supported by this gateway configuration. Please retry with a streaming-capable client.",
					},
					"finish_reason": "stop",
				},
			},
		})
		g.recordRequest(req.Model, 200, time.Since(start))
		return
	}

	// Same pre-output protection as the chat stream: a client's per-read
	// timeout must not fire while the fallback walk is choosing an endpoint.
	// The first comment is at 1s, so fast failures
	// still return a real HTTP status.
	keepalive, stopKeepalive := startSSEIdleKeepalive(w, flusher, prefillKeepalive)
	defer stopKeepalive()
	w = idleKeepaliveResponseWriter{ResponseWriter: w, keepalive: keepalive}

	timeout := requestAttemptTimeout(estimateTokens(req))
	// Wall-clock budget for this request's fallback walk. Shared policy with
	// the chat loops: this path was the one that shipped unbounded for a
	// while, so it must use the same bound rather than its own copy.
	chainLen := g.router.ChainLength(req.Model)
	walk := newBudgetState(start, timeout, chainLen)

	maxAttempts := chainLen*3 + 1
	if maxAttempts <= 1 {
		maxAttempts = 1
	}
	tried := map[string]bool{}
	tokens := estimateTokens(req)

	// The session is inflight for the lifetime of the request, mirroring
	// the chat streaming path. The deferred untrack covers every exit,
	servingModel := g.router.ServingChain(sessionID)
	if servingModel == "" {
		servingModel = req.Model
	}
	f30, l30, tags := previewSnippetsScanned(body, bs)
	g.inflight.TrackWithPreview(sessionID, servingModel, "", f30, l30, tags)
	defer g.inflight.Untrack(sessionID)
	// One vision scan per request, not per attempt (see handleCompletion).
	needsVision := requestHasVisionScanned(body, bs)

	// Tool schemas for the Step-5 patch: retryBody only grows messages
	// (mid-stream replay), so the tools array is immutable across the walk
	// and this parse covers every attempt. Gated on the flag (Round 61):
	// with -tool-calls off no patch consumes schemas.
	var toolsSchemas *toolSchemaSet
	if g.proxy.ToolCallsEnabled() {
		toolsSchemas = parseToolSchemasScanned(body, bs)
	}
	// retryBody is the upstream body for the current attempt. After a
	// mid-stream failure it is rebuilt with the partial assistant output
	// appended, so the next model continues the answer.
	retryBody := body
	// Command Code envelope parts prepared once from the original body,
	// like toolsSchemas above. A mid-stream replay that grows retryBody
	// invalidates them (dropped at the growth site): the parts describe
	// the original messages only, so the next attempt re-prepares.
	var ccParts *ccEnvelopeParts

	// The attempt buffer is pooled across the whole walk: one buffer serves
	// every attempt and proxy retry (Reset keeps its capacity), and it is
	// recycled on every exit path below instead of being re-grown from 512
	// per attempt.
	buf := responsesAttemptBufGet()
	defer responsesAttemptBufPut(buf)

	for {
		if ctx.Err() != nil {
			// The client is gone: nothing can be delivered, so stop. The
			// termination contract is honoured by the deferred writer, not
			// by a degraded answer the caller would have to retry.
			if cause := context.Cause(ctx); cause != nil {
				log.Printf("[debug] session=%s model=%s -> responses stream cancelled: %v", sessionID, req.Model, cause)
			}
			g.recordRequest(req.Model, 499, time.Since(start))
			return
		}
		if walk.exhaustedNow() {
			log.Printf("[debug] session=%s model=%s -> responses stream pass spent its budget after %d attempts in %v (budget %v); cycling the %s chain again", sessionID, req.Model, walk.attempts, walk.elapsed().Round(time.Millisecond), walk.budget, req.Model)
			switch g.cycleOrAnswer(ctx, walk, tried, nil) {
			case cycleAgain:
				continue
			case cycleDenied:
				writeCycleExhaustedResponsesSSE(w, flusher, req.Model, walk.elapsed())
				g.recordRequest(req.Model, 503, time.Since(start))
				return
			default:
				g.recordRequest(req.Model, 499, time.Since(start))
				return
			}
		}
		if walk.attempts >= maxAttempts {
			log.Printf("[debug] session=%s model=%s -> responses stream attempt limit (%d) reached in %v; cycling the %s chain again", sessionID, req.Model, maxAttempts, walk.elapsed().Round(time.Millisecond), req.Model)
			switch g.cycleOrAnswer(ctx, walk, tried, nil) {
			case cycleAgain:
				continue
			case cycleDenied:
				writeCycleExhaustedResponsesSSE(w, flusher, req.Model, walk.elapsed())
				g.recordRequest(req.Model, 503, time.Since(start))
				return
			default:
				g.recordRequest(req.Model, 499, time.Since(start))
				return
			}
		}
		walk.next()

		ep, _ := g.router.SelectEndpointForTokens(req.Model, sessionID, needsVision, tried, tokens)
		if ep == nil {
			if chainLen == 0 {
				// A genuinely empty chain: nothing to cycle.
				writeDegradedResponsesSSE(g, w, flusher, req.Model)
				g.recordRequest(req.Model, 200, time.Since(start))
				return
			}
			// One full pass of the chain failed: cycle it again rather than
			// terminate the stream with a degraded answer.
			log.Printf("[debug] session=%s model=%s -> full pass of the %s chain failed after %d attempts in %v; cycling the chain again", sessionID, req.Model, req.Model, walk.attempts, walk.elapsed().Round(time.Millisecond))
			switch g.cycleOrAnswer(ctx, walk, tried, nil) {
			case cycleAgain:
				continue
			case cycleDenied:
				writeCycleExhaustedResponsesSSE(w, flusher, req.Model, walk.elapsed())
				g.recordRequest(req.Model, 503, time.Since(start))
				return
			default:
				g.recordRequest(req.Model, 499, time.Since(start))
				return
			}
		}

		// The Responses event surface is written directly to the client, so
		// we cannot inspect the upstream stream before committing to it.
		// Instead we translate into an in-memory buffer first: if the
		// attempt fails before producing anything, nothing has been sent and
		// we can fall back cleanly.
		// Refresh which endpoint is generating for this session before
		// the attempt, mirroring the completion path. Re-key under the
		// serving chain so the fallback is reflected correctly.
		g.inflight.UpdateEndpoint(sessionID, ep.Key())
		g.inflight.UpdateServingModel(sessionID, g.router.ServingChain(sessionID))

		buf.Reset()
		var attempt *responsesStreamWriter
		// attemptStart times this single upstream attempt; `start` above is
		// the request-level clock. Sharing them would make the TPS figure a
		// per-request rather than a per-attempt measurement.
		attemptStart := time.Now()

		// A proxy fault is the proxy's doing, not the endpoint's, so retry
		// with a different proxy on the same endpoint before giving up on it,
		// and never charge the endpoint for the failure.
		maxProxyTries := g.proxy.proxyTries(ep)
		if maxProxyTries <= 0 {
			maxProxyTries = 1
		}
		var text string
		var toolCalls []streamToolCall
		var err error
		var usedProxy bool
		// The provider's own interruption ceiling bounds how much silence
		// this endpoint may put in front of the client. It is the smaller
		// of the ceiling and what the fallback walk has left, so a provider
		// configured for a short window (a local endpoint that answers in
		// milliseconds) does not hold a client open for a full 30s attempt.
		// Command Code prefill is slower than the size-derived estimate;
		// floor the per-attempt budget at max_interruption (see api.go).
		perAttemptBase := timeout
		ceiling := g.providerMaxInterruption(ep.Provider)
		if tokens >= largeContextTokens && ceiling < timeout {
			ceiling = timeout
		}
		if g.proxy.effectiveProtocol(ep) == protocolCommandCode {
			if ceiling > perAttemptBase {
				perAttemptBase = ceiling
			}
		} else {
			perAttemptBase = minDuration(timeout, ceiling)
		}
		var attemptReasoning strings.Builder
		for proxyTry := 0; proxyTry < maxProxyTries; proxyTry++ {
			proxyBase := minDuration(g.computeAttemptBase(*ep, timeout, tokens), attemptCeiling(tokens))
			proxyTimeout := walk.attemptTimeout(proxyBase)
			if proxyTimeout <= 0 {
				if proxyBase > 0 {
					// The walk ran out of TIME. That is not the endpoint's
					// fault, so it must not be recorded as a failed attempt
					// and it must not demote the endpoint: the walk simply
					// has nothing left to try. Answer visibly.
					log.Printf("[debug] session=%s model=%s -> responses stream fallback budget exhausted after %d attempts in %v; answering 503", sessionID, req.Model, walk.attempts, walk.elapsed().Round(time.Millisecond))
					writeCycleExhaustedResponsesSSE(w, flusher, req.Model, walk.elapsed())
					g.recordRequest(req.Model, 503, time.Since(start))
					return
				}
				err = context.DeadlineExceeded
				break
			}
			// Prepare the Command Code parts lazily on the first CC
			// attempt of this walk (the endpoint -- hence the protocol --
			// is only known inside the loop); ccPartsForBody caches them
			// on bs, so later attempts reuse the one decode+convert.
			// A replay that grew retryBody above dropped ccParts, and
			// this re-prepares from the grown body on the next attempt.
			if ccParts == nil && retryBody != nil && g.proxy.effectiveProtocol(ep) == protocolCommandCode {
				ccParts, _ = ccPartsForBody(retryBody, bs)
			}
			buf.Reset()
			attempt = newResponsesStreamWriter(buf, nopFlusher{}, req.Model)
			// Wire progress callback so the walk budget resets on first token.
			// The same callback marks the session as having produced output:
			// the first text delta is the first token the model generated.
			attempt.SetProgressCallback(func() {
				walk.markProgress()
				g.inflight.MarkOutput(sessionID)
			})
			text, toolCalls, err = g.streamResponsesAttempt(ctx, retryBody, *ep, sessionID, attempt, proxyTimeout, walk.markProgress, &attemptReasoning, toolsSchemas, ccParts)
			if err == nil {
				break
			}
			var pErr *ProxyError
			if !errors.As(err, &pErr) {
				break // endpoint failure: another proxy would not help
			}
			usedProxy = true
			// If the proxy failed mid-stream, we must not retry the same
			// endpoint with a different proxy because the client has already
			// received partial output. Break to fall back to the next model.
			if pErr.MidStream {
				break
			}
			// ProxyURL() is "" when no proxy carried the attempt (a
			// mandatory-proxy provider whose pool could not supply one): there is
			// nothing to mark down, and the fault is still the proxy
			// configuration's rather than the endpoint's.
			if url := pErr.ProxyURL(); url != "" {
				g.proxy.MarkProxyDown(url, proxyCooldown)
			}
		}
		if err != nil {
			tried[ep.Key()] = true
			g.recordFallback(ep, err, 0, err.Error(), usedProxy)
			var pErr *ProxyError
			isSaturated := errors.Is(err, ErrUpstreamSaturated)
			if !errors.As(err, &pErr) && !isSaturated && !isAuthShapeError(err) {
				// Only the endpoint is at fault when no proxy was in the path.
				// Upstream saturation is a gateway-wide concurrency limit, not
				// an endpoint fault, so it must not demote or skip the endpoint.
				g.router.RecordErrorFromError(ep, err)
			}
			if !isSaturated {
				g.skipSameHostOnTransportFailure(ep, err, tried)
			}
			if isTimeoutFailure(err) {
				if walk.increaseTimeoutMultiplier(timeout) {
					log.Printf("[debug] session=%s model=%s -> responses stream timeout on %s/%s, increasing timeout multiplier to %.2f for subsequent attempts",
						sessionID, req.Model, ep.Provider, ep.Model, walk.timeoutMultiplier)
				}
			}
			g.recordEndpointError()

			// If we have partial assistant output (text or reasoning), append it
			hasPartial := (attempt != nil && attempt.sawText) || attemptReasoning.Len() > 0
			isEndpointErr := !errors.As(err, &pErr)
			isMidStreamProxy := pErr != nil && pErr.MidStream
			if hasPartial && (isEndpointErr || isMidStreamProxy) {
				retryBody = appendAssistantMessage(retryBody, text, toolCalls, attemptReasoning.String())
				// retryBody changed: its scan and the CC parts cached on
				// it describe the pre-replay messages, so both drop --
				// otherwise ccPartsForBody serves the original parts
				// and the partial assistant message never reaches the
				// next Command Code attempt (mirrors api.go).
				bs = nil
				ccParts = nil
			}
			continue
		}

		// Success: replay the buffered lifecycle + deltas to the client.
		// The response id and sequence numbers were generated against the
		// buffer, so replaying verbatim keeps them self-consistent.
		w.Write(buf.Bytes())
		flusher.Flush()
		g.router.RecordSuccess(ep)
		g.router.RebindSessionOnSuccess(sessionID, *ep, tried)
		attemptDur := time.Since(attemptStart)
		g.recordAttempt(ep, attemptDur, true)
		// The speed leaderboard is driven by the ring, which needs the token
		// count. The usage event arrives at the end of the stream — often
		// after [DONE] — so it is only available now, once the attempt has
		// succeeded and its usage belongs to output the client received.
		if n := attempt.usage; n > 0 && attemptDur > 0 {
			g.router.RecordTPS(*ep, float64(n)/attemptDur.Seconds())
			if g.metrics != nil {
				g.metrics.RecordDashboardTokens(ep.Key(), int64(n))
			}
		}
		log.Printf("[debug] session=%s model=%s -> responses stream -> %s/%s (%d chars)", sessionID, req.Model, ep.Provider, ep.Model, tokens)
		_ = text
		_ = toolCalls
		g.recordRequest(req.Model, 200, time.Since(start))
		return
	}
}

// streamResponsesAttempt runs one upstream attempt through the Responses
// translator, writing into sw. It returns the accumulated text, tool calls,
// and reasoning so a failure can carry them into the retry.
func (g *GatewayContext) streamResponsesAttempt(ctx context.Context, body []byte, ep ModelEndpoint, sessionID string, sw *responsesStreamWriter, timeout time.Duration, onProgress func(), reasoning *strings.Builder, schemas *toolSchemaSet, ccParts *ccEnvelopeParts) (string, []streamToolCall, error) {
	// The writer's frame is recycled here, at the one place an attempt's
	// translation ends: every emit writes the frame out before returning and
	// finish is the last one, so it is dead the moment translateChatSSETools
	// returns. The caller then reads only sw.sawText and sw.usage. The defer
	// covers every error return below, and a writer that never drew a pooled
	// frame recycles nothing.
	defer sw.recycleFrame()
	providerCfg, ok := g.proxy.config.Load().Providers[ep.Provider]
	if !ok {
		return "", nil, fmt.Errorf("unknown provider: %s", ep.Provider)
	}
	// This surface buffers the whole attempt and replays it only on success,
	// so the client sees nothing until the attempt completes. The timeout is
	// therefore an end-to-end interruption bound for this attempt, not just a
	// time-to-first-byte bound.
	attemptCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := g.proxy.buildRequestOpts(attemptCtx, body, ep, &providerCfg, true, sessionID, nil, ccParts)
	if err != nil {
		return "", nil, err
	}
	allowProxy := proxyAllowedForBody(len(body))
	if !allowProxy && g.proxy.proxyTries(&ep) > 0 {
		logProxyUnavailable(&ep, len(body), false)
	}
	client, usedProxy, proxyErr := g.proxy.attemptClient(&ep, timeout, allowProxy, len(body))

	// Record proxy routing decision telemetry in responses_api
	if g.metrics != nil {
		decision := "proxied"
		if g.proxy.effectiveProtocol(&ep) == protocolCommandCode {
			decision = "direct_command_code"
		} else if !allowProxy {
			if g.proxy.proxyTries(&ep) <= 0 {
				decision = "direct_no_proxy"
			} else {
				decision = "direct_body_exceeded"
			}
		} else if usedProxy == nil {
			decision = "direct_pool_unavailable"
		}
		if proxyErr != nil {
			// The attempt was REFUSED, not sent direct: the operator's
			// mandatory-proxy rule forbade the only route that was left.
			decision = "proxy_mandatory_unavailable"
		}
		g.metrics.ProxyRequestDecision(decision)
	}
	if client == nil {
		// Mandatory proxy routing is enabled but no proxy is available.
		return "", nil, proxyErr
	}
	// Bound this attempt by the gateway-wide upstream concurrency cap, so the
	// Responses surfaces cannot bypass the cap that the chat surfaces enforce.
	// Without it, a busy gateway could let Responses traffic overwhelm the
	// upstreams and turn into upstream 503s (which the router records as
	// saturation and backs the endpoint off for).
	release, err := g.proxy.acquireUpstream(attemptCtx)
	if err != nil {
		return "", nil, err
	}
	defer release()
	resp, err := g.proxy.doWithStaleRetry(client, req)
	if err != nil {
		// proxyAttribution, not proxyFault: a bare CONNECT status-text rejection
		// has no wrapper for proxyFault to match, so it used to land on the
		// endpoint's error count instead of on the proxy.
		if proxyAttribution(err, usedProxy != nil) {
			return "", nil, &ProxyError{Proxy: usedProxy, Err: err}
		}
		return "", nil, &ProviderError{Err: err}
	}
	if usedProxy != nil {
		// The proxy carried this request as far as a response header, which is
		// the strongest evidence of usability available, so renew its mark.
		g.proxy.MarkProxyReady(usedProxy.URL)
	}
	defer resp.Body.Close()
	if resp.StatusCode != 200 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamErrorBytes))
		// Command Code error statuses are remapped to the
		// OpenAI-equivalent the client and the ranking
		// classifier expect.
		if ep.UpstreamProtocol() == protocolCommandCode {
			if mapped := ccMapError(resp.StatusCode, b); mapped != nil {
				return "", nil, mapped
			}
		}
		return "", nil, &ProviderError{StatusCode: resp.StatusCode, Body: b, RetryAfter: ParseRetryAfter(resp.Header.Get("Retry-After"))}
	}
	if !strings.HasPrefix(resp.Header.Get("Content-Type"), "text/event-stream") && ep.UpstreamProtocol() != protocolCommandCode {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, maxUpstreamErrorBytes))
		resp.Body.Close()
		return "", nil, &ProviderError{StatusCode: resp.StatusCode, Body: b, RetryAfter: ParseRetryAfter(resp.Header.Get("Retry-After"))}
	}

	// Bound the body exactly like the chat streaming path does. Without this
	// the Responses surfaces had no watchdog at all: translateChatSSE read the
	// upstream body through a bare bufio.Scanner, so an upstream that stalled
	// after the headers — emitting neither a chunk nor an SSE error, and never
	// closing the connection — held the client (or the WebSocket turn) open
	// forever, with no error to fall back on. The response header is not the
	// first byte of CONTENT either: a large prompt makes the provider prefill
	// before it emits anything, so the time-to-first-token needs its own
	// bound.
	firstCtx, firstCancel := context.WithTimeout(attemptCtx, timeout)
	defer firstCancel()
	guarded := &firstByteReader{r: resp.Body, firstCtx: firstCtx}
	idle := newIdleTimeoutReader(guarded, minDuration(g.proxy.streamIdleTimeout, timeout))
	defer idle.Close()

	text, toolCalls, err := translateChatSSETools(idle, sw, ep.Model, g.proxy.ToolCallsEnabled(), reasoning, schemas)
	return text, toolCalls, err
}

// nopFlusher satisfies flushWriter while we buffer. The real flush happens
// once, when the buffered attempt is replayed to the client.
type nopFlusher struct{}

func (nopFlusher) Flush() {}
