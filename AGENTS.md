# AI Router — Constraints, Requirements & User Preferences

This file is the authoritative source of truth for the airouter gateway. 
Every requirement below was derived from the project's commit history (fixes, 
invariants, and audit rounds) and supersedes any earlier version. The codebase, 
tests, scripts, and CI must satisfy all of them. The code must be gofmt-clean, 
go vet clean, and pass `go test -race -count=1 ./...`.

## 1. Core gateway & model profiles

- Expose exactly four logical model profiles: `smart` (most intelligent), 
  `work` (coding workhorse), `fast` (small/quick/simple tasks), `large` (very 
  large context windows + context compression). No extra profiles (e.g. `test`) 
  are allowed.
- OpenAI-compatible endpoint in and out: `/v1/chat/completions`, `/v1/responses`, 
  `/v1/responses/ws`, `/v1/models`, `/health`, `/metrics`, admin endpoints.
- Each profile routes through a fallback chain of concrete endpoints. The chain is
  configured, but it is RANKED by live priority score (§4) before every
  selection; the sort is stable, so endpoints with equal scores keep their
  configured order and multi-key providers keep their key-index grouping.
- Authentication via env-var API keys only (`GATEWAY_API_KEY` / `-api-key`); 
  `-allow-no-auth` is the explicit opt-in to unauthenticated mode. `checkAuth` 
  fails closed on an empty gateway key. Constant-time key compare. Request body 
  capped at 8 MiB, 32 MiB for the `large` profile (`requestBytesForModel`). 
  Hop-by-hop headers stripped.
- Custom providers with custom URLs are supported; config is stored/read from
  storage (config.yaml + cooldowns.db — the SQLite state database holding
  endpoint error counts, observed tokens-per-second, and sticky sessions).
- Every concrete endpoint carries an explicit `vision: true/false`. `nil` Vision 
  is treated as supported (default-on) for backward compat.
- `/v1/models` advertises `max_context_tokens` = the SMALLEST context window in 
  the profile's chain (conservative, safe for every fallback). Field is named 
  `max_context_tokens`, not `max_tokens` (input capacity, not output ceiling).
- The token estimate that drives context filtering and attempt sizing uses
  `charsPerToken = 3` characters per token (`estimateTokens` /
  `estimateTokensFromBody`): a realistic BPE ratio. A 2-chars-per-token
  estimate over-sized a 550KB request to ~264k tokens and was refused for a
  262144-window endpoint by a 2k-token margin, leaving the `smart` walk with
  the six 1M-window free-tier models that were all answering 429s, so the
  priority ranking never got a say and the client timed out.
- When a client omits `max_tokens`, the gateway injects a default ceiling: half 
  the advertised context window, or `preferences.default_max_tokens` (nil=auto, 
  0=never, positive=absolute). Injection mutates the raw request body and happens 
  before session derivation so affinity is preserved. Thinking tokens live outside 
  visible output and can exceed a half-context budget — document this.
- Top-K jitter replaces positional rotation: after the chain is ranked by live
  score, a brand-new session's FIRST pick is drawn from the top
  `preferences.top_k_jitter` endpoints (default `defaultTopK = 3`, range
  `[minTopK = 1, maxTopK = 16]`). The draw is a pure function of `logicalModel` +
  `sessionID` + the candidate keys (`pickTopKJitteredLocked`) — not an arrival
  counter — so concurrent same-session requests agree while distinct sessions
  spread across the elite tier instead of piling onto depth 0. Applies only to
  the first pick of a brand-new session on the requested chain; pinned sessions
  stay sticky, and retries walk the ranked chain in order. An explicit
  `top_k_jitter: 1` makes the first pick strictly best-first and deterministic.
- `intelligence:` is a real parsed field on `ModelEndpoint` (not just a comment),
  emitted by `regenerate_config.py`, and it is the first factor of the priority
  score — a missing score drops an endpoint out of the elite tier (rule 11 in
  `scripts/sync-instruction.txt`).

## 2. Session stickiness & fallback

- Session IDs are content-derived: `bodySessionID` hashes the logical model plus
  the opening of the conversation (first system + first user message), so a
  conversation keeps the same session as turns are appended — appending turns
  never moves the anchor. No client can inject or pin a session ID (no
  `X-Session-ID` / query param). Mid-stream resume preserves the session because
  `handleStream` captures `sessionID` once before the retry loop.
- A session is always routed to the same model. The sticky entry is written
  on initial selection (`len(tried)==0`) so concurrent same-session requests
  do not stomp each other's fallback routing, and it is re-pinned when a
  request has to leave its pinned endpoint and another model answers -- so
  the next request from the same conversation starts on the model that
  actually worked instead of re-tripping the one that failed. A request that
  answers on its pinned model (or that never gets an answer) never re-pins.
- A session carries a monotonic PROMPT-SIZE FLOOR: `sessionEntry.maxPromptTokens`
  is the peak estimated prompt size the conversation has presented, and every
  `contextFits` check in `SelectEndpointForTokens` uses
  `max(promptTokens, floor)`. A conversation that outgrew a model's window
  therefore cannot fall back to it on a later (smaller) turn and oscillate
  between window classes. The floor is bounded AT READ TIME by the largest
  window the requested chain advertises, so a stale peak can narrow the walk
  but never empty it, and it never makes the CURRENT request fit (an
  impossible request still finds nothing on offer). The peak only grows, is
  raised once per turn, and is persisted in `cooldowns.db`
  (`sessions.max_prompt_tokens`, monotonic on write).
- Tried endpoints are tracked PER REQUEST only (`tried` map, local to the
  request goroutine). There is intentionally NO `triedKeys` on `sessionEntry`:
  a shared per-session tried set let one request's failures block another
  concurrent request's fallback choices (see TestConcurrentStreamingSameSession).
  `SelectEndpoint` excludes the request's tried keys; when a chain has no
  untouched endpoint left it returns `nil` with a zero wait and the caller
  CYCLES the chain (`cycleChain`) — every member, and therefore every provider
  API key, becomes eligible again. It never parks the request and it never
  answers a degraded completion for a non-empty chain. `RecordSuccess` deletes the endpoint's error count and
  restores its rank (tried itself is request-local and discarded with the
  request).
- Selection never blocks and never waits: `SelectEndpoint` /
  `SelectEndpointForTokens` return `(*ModelEndpoint, 0)` and the second value is
  ALWAYS zero. There is no `minCooldownWait`, and no chain member is ever
  time-parked — the retry loop is bounded by `maxAttempts` and the interruption
  budget of the current pass, never by a sleep that waits out state.
- Retry budget: `maxAttempts = chainLen*3 + 1` (floored at 1). All five fallback
  loops (chat non-stream, chat stream, Responses non-stream, Responses stream)
  and the WebSocket turn loop gate on `maxAttempts` and on the interruption
  budget of the current pass: `fallbackBudget(timeout)` gives
  `maxFallbackWallClock` (which is `maxSessionInterruption`, 60s) for a normal
  request and `2*timeout+10s` for a large context, never below twice
  `minContextTimeout` — the window always holds two MINIMUM-length attempts.
  A size-derived attempt above the floor (a prompt over 1000 tokens, up to
  35s) takes more than half that window, so the second attempt gets what is
  left; the window is capped at `maxFallbackWallClock` on purpose.
  Per-attempt timeout uses `firstByteReader` (time-to-first-token guard only);
  the parent context stays alive for the rest of generation.
- EVERY deadline the GATEWAY derives by itself is at least
  `minContextTimeout` (30s). A deadline shorter than that kills a
  healthy-but-slow provider and the client sees "context deadline exceeded"
  instead of a fallback. The floor covers `requestTimeout` (base 30s, and
  the size-derived budget above it), `fallbackBudget` (never below twice
  `minContextTimeout`, so it holds two minimum-length attempts),
  the Command Code attempt budget, the transport's own phases (`NewProxy`
  dial/TLS, the chat proxy's dialer), the server's `ReadHeaderTimeout` and
  the DNS probe. The one deliberate exception is the stream idle watchdog
  (`Proxy.SetStreamIdleTimeout`): it is a liveness detector for a stream that
  stopped producing tokens, never a client-visible deadline.
- The floor does NOT rewrite an OPERATOR's explicit ceiling: a provider's
  `max_interruption` (`ProviderMaxInterruption`) and a provider's own
  `timeout` are honored exactly as configured, including a value below 30s.
  They are explicit "fail over faster" decisions, and the deadline they
  produce is INTERNAL: it ends one attempt, the walk falls back, and no
  client ever sees it. The same is true of `applyAttemptTimeouts`: it
  applies the attempt budget it is handed, because the budget already
  carries the floor.
- A raw "context deadline exceeded" NEVER reaches a client: every surface
  that renders an upstream failure goes through `upstreamFailureMessage`,
  which reports a timeout as "upstream request timed out".
- The 30s floor makes `maxAttempts` alone a terrible bound (82 attempts x
  30s = 41 minutes for `smart`), so the walk also has a CUMULATIVE dead-time
  ceiling: `budgetState.spent` measures the time the client has spent
  without output (output that reached the client ends the interruption, so a
  long generation is never charged) and stops the walk at
  `budgetState.deadTimeLimit` (two interruption windows).
- A spent pass CYCLES rather than fails or degrades (`budgetState.rollover`,
  `cycleChain`): a fresh attempt counter, a fresh interruption window, every
  chain member eligible again, and a pause of `cyclePause` (250ms doubling per
  pass, `cyclePauseCeiling` 2s, so always < 3s) before the next pass. The
  gateway keeps cycling the client's requested profile until one of its models
  answers or the client disconnects. A degraded 200 on an exhausted chain is
  the defect this replaces: it is invisible to the client, which retries the
  same body forever, and the session id is derived from the body so every one
  of those retries hits the same exhausted state.
- Cycling is BOUNDED, not infinite: `budgetState.cycleLimit` is the total time a
  walk may spend cycling. It is the LARGER of `maxCycleWindows = 2` interruption
  windows and `cycleWallClock(chainLen)` — half the chain's endpoints at the 30s
  per-attempt floor each one is allowed (a 10-endpoint chain gets 5 x 30s =
  150s), never below `maxFallbackWallClock` = 60s. The chain-derived half is
  what keeps a long chain walkable: a flat 60s cap stopped the 25-endpoint
  `smart` chain after two attempts with 23 healthy endpoints it never reached.
  `budgetState.capped` reads it and `cycleOrAnswer` returns `cycleDenied` so
  the surface answers instead of re-probing a permanently dead chain forever;
  `clientGone` returns when the client left during the pause. Two windows is
  what a transient outage needs; without a ceiling an unbounded cycle holds the
  request, its goroutine and its sockets open, which the bounded-loop
  invariant forbids and the `opencode-routing-selftest` 150s check enforces.
- The capped answer is a VISIBLE FAILURE, not the empty-200 degraded
  completion: `writeCycleExhausted` (503 + `Retry-After` + OpenAI-shaped error
  body, `X-Airouter-Degraded: cycle-exhausted`, metric label
  `cycle-exhausted`), `writeCycleExhaustedSSE` (SSE `error` event then the one
  `[DONE]`), `writeCycleExhaustedResponsesSSE` (`response.failed`) and
  `wsSendCycleExhausted` (WS `error` frame). An empty 200 is invisible: the
  client retries the same body forever, and the session id is derived from the
  body so every retry lands on the same exhausted walk. A stale session
  response, when one exists, is still served 200. Measured 2026-12-03: the
  capped walk answers in ~62s where an unbounded one held a dead chain for
  121.8s (and the harness's own 120s client timeout cut it off at exactly that
  shape — two 121s attempts = 243s, the unbounded loop the ceiling stops).
- The ONLY degraded answers left are the ones with nothing to cycle: an empty
  chain, a vision request the chain cannot satisfy (`Vision not supported` /
  `Vision currently not available`), and a non-positive per-attempt timeout
  (which only an endpoint with a non-positive computed base can produce). The
  client's disconnect is the fourth exit and writes nothing.
- API keys rotate inside a pass. 401/403 are retryable (`isRetryableForChain`),
  so a key that has been refused advances to the same model's next key on the
  same provider, and a pass of the chain covers every key of every model.
  Retry scope is unchanged for everything else: 400/404 (except protocol and
  quota refusals) advance the chain at most once and then answer a short
  assistant message rather than forwarding the client's error.
- On a WebSocket, a hijacked socket is invisible to net/http: `r.Context()` is
  NOT cancelled when the client hangs up, so `wsPingLoop` reports the dead
  socket and `connDeadContext` folds it into the turn's context. Without that,
  a turn cycling a chain that never answers probes upstreams forever with
  nobody left to answer.
- Vision requests: if the chain has no vision-capable model → reply HTTP 200 with
  assistant message "Vision not supported" (streaming variant emits a single SSE
  chunk + [DONE]). If vision-capable models exist but every one is marked by
  `MarkNoVision` → "Vision currently not available". Both gates also run at the
  maxAttempts-exhausted gate of the streaming handler, so a demoted vision model
  cannot fall through to a generic degraded 503.
- `VisionChainState` / `VisionChainStatus` inspect the chain; sticky session 
  pinned to a non-vision model cannot satisfy a vision request — the next eligible 
  model is counted.
- Client disconnects must not demote a healthy model: they are classified as a
  client disconnect (counted as a transport drop), never `RecordError`d.
- Only the client-facing status is counted in `requests_total`; attempts have their 
  own counters (`recordAttempt`, `endpoint_attempt_failures`).
- Non-200 upstream attempts that ultimately succeed must not be double-counted.
- On upstream saturation, fall back to the next model instead of returning 503;
  treat saturation as a gateway-wide limit and bound Responses concurrency.
  Saturation is not the endpoint's fault, so it must never call `RecordError`
  (and must not mark the whole host skipped either).
- Mid-stream proxy failure: retry the same endpoint DIRECT once before trying 
  another proxy (`StreamAttemptOptions.Direct`). If direct also fails, move on.
- A stale keep-alive socket must not cost the client content. An upstream that
  answers and then drops the pooled connection without `Connection: close`
  hands the next attempt an EOF Go's transport refuses to retry once it has
  written the request, so `Proxy.doWithStaleRetry` rebuilds the body from
  `GetBody` and retries that one attempt (`doWithStaleRetry`,
  `staleKeepAlive`). A genuinely dead endpoint is NOT retried: only the
  EOF/reset/broken-pipe/idle-closed shapes are.

## 3. Streaming, SSE framing & Responses API invariants

- `streamSSE` buffers SSE events until the first real content token (or `[DONE]`); 
  an upstream error before that point is discarded so the client receives nothing 
  and the router falls back with no duplicated output. Scanner buffer 16 MB. Flush 
  a trailing SSE event lacking a blank line.
- The `[DONE]` sentinel must be the LAST event and appear EXACTLY ONCE. 
  `streamSSE` intercepts `[DONE]` unconditionally, flushes the pending buffer in 
  order, and emits the single terminating sentinel itself. The tool-calls branch 
  no longer needs its own isDone guard.
- SSE comment lines (`: keepalive`) are ignored (SSE spec) and must not leak to 
  the client or trigger release.
- `sseEventIsRelease` fails open deliberately (so an unrecognized event shape cannot 
  stall the stream forever); comments are kept out of the event path instead.
- Stream-to-client returns an additional `completionTokens` int (from the SSE usage 
  event) and emits a synthetic `[DONE]` when the upstream closes the stream without 
  one. Non-SSE 200 responses are treated as failures and trigger fallback.
- `streamSSE` writes the event that triggers release AFTER flushing the buffer it 
  belongs behind, so delta ordering is preserved (role=assistant not after first 
  content token).
- Mid-stream fallback replays partial content and tool_calls (`accumulateDelta` + 
  `appendAssistantMessage`); partial-content replay must not duplicate.
- Partial-content prefix stripping must not duplicate output when the next model 
  refactors the prefix.
- Responses API: `responsesRequest`/item/contentPart/envelope; `imageRef` normalizes 
  bare string or `{"url":...}`. `finish_reason == "length"` → status `"incomplete"`. 
  Tool calls emitted whole (added → args done → done). Translates chat SSE into 
  Responses event lifecycle. Terminates on `response.completed` exactly once, last. 
  An upstream SSE "error" event aborts the attempt (no empty successful-looking 
  `response.completed`). Buffered: every Responses attempt is translated into an 
  in-memory buffer and only replayed on success, so a budget-exhausted error writes 
  to a clean stream.
- WebSocket transport carries several correlated turns over one socket; upstream
  calls go through the normal HTTP chain, so ranking and error state are shared.
  Budget bounded.
- Degraded SSE writers must emit the terminating sentinel (`[DONE]` / 
  `response.completed`) so clients don't hang.
- `ChatCompletionMessage.UnmarshalJSON` must carry `tool_calls` through; must 
  marshal multimodal array content when `ImageURLs` is set.
- `idleTimeoutReader` uses a safe stop-then-reschedule timer; `firstByteReader` 
  closes the underlying reader on first-byte timeout (no goroutine leak). Watchdog 
  goroutines must exit on Close.
- Keep streaming clients alive during silence (keepalives / SSE comments at
  least once per second).

## 4. Error-driven priority ranking

Temporal cooldowns and circuit breakers are GONE. Routing is priority-scored:
`priority.go` owns the score, the ranking (`rankEndpointsLocked`) and the top-K
jitter (`pickTopKJitteredLocked`). Nothing is ever time-parked, so every chain
member stays selectable at a lower rank and no request waits for state to expire.

- Score formula (`endpointPriorityScore`):
  `score = intelligence * tps * (successes / (successes + failures)) * hostPenalty * priorityModifier`.
  `successes`/`failures` are the attempt events inside the 24h rolling window
  (`errorDecayWindow`), `tps` its observed tokens-per-second
  (`defaultTPS = 20.0` when never measured, otherwise every fresh endpoint would
  score zero and rank last), and `hostPenalty` is a factor in `(0, 1)` applied
  while the endpoint's HOST is penalized. `priorityModifier` is the provider's
  STATIC `priority_modifier` (`ProviderConfig.PriorityModifier`, resolved by
  `ProviderPriorityModifier`): an operator-set multiplier modeled on the host
  penalty but bidirectional — below 1 demotes the provider, above 1 promotes
  it — valid in `(0, 10]` (0 = unset = neutral 1.0, refused by `validate()`
  otherwise, and mirrored by `scripts/validate-config.py`). It never decays
  or clears, and the live factors still multiply on top, so a promoted
  provider that starts failing still sinks; it is published in the breakdown
  as its own `priority_modifier` field, never folded into `host_penalty`. A
  nil `intelligence` scores zero and
  ranks last — still in the chain, just below everything scored.
- Ranking sorts a chain by descending score with a STABLE sort, so equal scores
  keep configured order, the retry walk stays deterministic, and multi-key
  providers keep their key-index grouping. The ranking is recomputed before every
  selection; configured chain order is a tie-break, not the routing policy.
- What writes state: `RecordError(ep, statusCode, errMsg)` demotes the endpoint by
  +1 on its counter; `RecordErrorFromError(ep, err)` is the transport-level form
  (status 0, no HTTP response); `PenalizeHost(ep, msg)` demotes every endpoint on
  the same upstream host after an attempt that produced no HTTP response at all;
  `RecordSuccess(ep)` appends a success event (capped at `maxErrorCount = 100`
  like the failures) and clears its host penalty. The failure history is
  deliberately KEPT: the rate is exactly the comparison between the two sides, so
  successes restore rank as they outnumber the failures, and the rolling window
  ages the rest out. Errors only demote — nothing is hard-blocked, and a
  never-succeeded endpoint is floored at `minSuccessRatio` above zero.
- A `*ProxyError` is NEVER charged to an endpoint. Every fallback loop (chat
  non-stream, chat stream, Responses non-stream, Responses stream, and the
  WebSocket turn loop) must guard with `errors.As(err, &pErr)` and instead mark
  the proxy down (`MarkProxyDown(url, proxyCooldown)`, 30s). A dead middleman
  says nothing about the model behind it, and charging the endpoint demoted a
  healthy model for a dead proxy while the dead proxy stayed in the pool.
- A host penalty MUST carry an `Expiry` (`hostPenaltyTTL = 10m`, refreshed on
  every failure). `hostCooldowns` is not keyed by any config entry, so the
  hourly `cleanupStaleEntries` prunes it by expiry alone — a zero `Expiry` reads
  as already expired and the penalty is deleted at the next tick, letting every
  sibling key stampede a host that never answered. The TTL lapses only for a host
  that stopped receiving traffic; one that stays dark keeps being refreshed.
- `ErrorCount` is the number of recorded failure events retained and
  `SuccessCount` the same for successes, the two together bounded by
  `trimAttemptEvents` at `maxErrorCount = 100` attempts, and `attemptWindowCounts`
  counts only the ones still inside the window. `PriorityScore(ep)` (alias
  `HealthScore(ep)`) reports the live score; `IsAvailable(ep)` is always `true`;
  `ProbeAvailability(ep)` returns `(true, false, lastError, time.Time{})` — never
  "on cooldown", never a circuit string, never a countdown.
- The admin chain card must publish the ranking it needs to explain:
  `DashboardChainStatus` returns each chain's members in LIVE ranking order
  (descending score, configured order breaking ties) with a 1-based `rank`, and
  every member carries `Router.ScoreBreakdown`'s breakdown — intelligence (and
  whether it is known), effective t/s, `success_count`/`error_count` with the
  `success_ratio` they produce, host penalty — so the card's numbers are the
  selector's arithmetic via
  `endpointScoreBreakdown`, never a second opinion about it.
- There is no status-class cooldown table and no `Retry-After` floor. A 404, a
  401/403, a 429 and a transport timeout all do the same thing: one more failure
  event, which lowers the success rate the score is multiplied by. What still
  reads the status code is (a) the
  protocol flip — a `ModelProtocolUnsupported` refusal (`isProtocolUnsupported`)
  makes the router remember the other wire shape for the SAME endpoint and retry
  it, because the refusal is about the protocol, not the model's health; (b) the
  failover reason (`airouter_failovers_total_by_reason`, including `quota`); (c)
  retry scope — 400/401/403/404 (except protocol/quota refusals) advance the chain
  at most once, after which the gateway answers HTTP 200 with a short assistant
  message instead of forwarding the client's error.
- `ParseRetryAfter` still exists (delta-seconds and HTTP-date, clamped to
  `maxRetryAfter = 7d`) and `ProviderError.RetryAfter` is populated wherever an
  HTTP response is available, but it no longer sets any wait: it is diagnostic
  only and never gates routing.
- Persistence: `cooldowns.db` (SQLite, WAL + `busy_timeout`, ONE connection,
  per-row upserts inside a single transaction) holds endpoint error counts,
  observed TPS and sticky sessions, and survives restarts. A row is durable while
  `ErrorCount > 0`, regardless of the legacy `expiry` column — the router no
  longer writes `expiry`, and legacy rows simply keep their old value and are
  ignored. Saves are debounced by `cooldownSaveInterval = 5s`, flushed on
  `Close()`, and diffed against the last write so healthy rows cost nothing. A
  legacy `cooldowns.json`/`cooldowns.priority.json` is imported once; the legacy
  `circuits` table is decoded only so an older database still loads, and nothing
  reads or writes it.
- Admin surface: `DELETE /admin/cooldowns[?model=<provider>:<model>]` is
  authenticated, clears error counts (empty `model` clears everything, an unknown
  key is a 404), and persists immediately. `GET /admin/cooldowns` and
  `GET /v1/airouter/state` return `{"errors"/"endpoints": [...], "count": n}`,
  each entry an `EndpointErrorState{model_key, error_count, status_code,
  last_error}`. No endpoint, in either payload, carries an expiry, a cooldown
  duration or a circuit state. The dashboard's chain card publishes the same
  demotion per endpoint — `chains[].endpoints[]{endpoint, eligible, cooldown
  (always false), cooldown_until, last_error, error_count}` — so the operator
  sees WHY an endpoint sank, not only that it did (`api.go` builds the count
  into the eligibility callback). A clear must take the host penalties with it
  (`ClearErrors` bulk AND named) — an operator asking for a clean slate who is
  left with demoted key groups is the defect the pair of tests in
  `cooldown_timeout_backoff_test.go` exists to prevent.
- Surviving invariants: no unbounded memory — the retained attempt history
  capped at `maxErrorCount = 100` as a whole, `cleanupStaleEntries` drops
  cooldown/noVision/tps rows for endpoints that left the config and re-trims the
  history, labels capped (§5); debounced saves; flush on `Close()`; `GetSession`
  reads under `RLock` (never `Lock`); config is swapped atomically onto one
  `*atomic.Pointer[Config]`.

## 5. Observability & metrics

- `/metrics` mounted and gated behind `checkAuth`. Dashboard endpoints authenticated.
- Prometheus exposition correctness: HELP/TYPE name must match sample family (use 
  `airouter_*` consistently). Histogram invariants: `le` present, strictly 
  increasing, exactly one `+Inf` last, cumulative counts non-decreasing, `+Inf` == 
  `_count`, and buckets consistent with `_sum` (`_sum >= above * topBound`). 
  Fuzz-tested (FuzzExpositionRoundTrip, FuzzHistogramInvariantsSurviveGarbage).
- Label escaping: backslash, quote, newline escaped at every site (`labelEscape`); 
  round-trip fuzzed.
- Cardinality bounds: every label map capped at `preferences.max_label_cardinality` 
  (default 512, range 16–65536, rejected not clamped out of range). Admission + 
  decision + insert under one write lock. Unknown values collapse into `__overflow__` 
  (under their own label name) and are counted via `airouter_metrics_label_overflow_total`. 
  Already-tracked labels stay distinct (FIFO recycling by admission, not LRU; 
  per-bucket histogram data not merged). Overflow bucket gets no histogram series; 
  totals published as gauges `airouter_evicted_attempts_latency_seconds_sum`/`_count`. 
  Counter maps also bounded (`counterStatus`, `counterFailure`); status is upstream 
  status.
- Metrics labels must not leak storage keys (no `requests_by_model_` prefix in label).
- Endpoint demotion is observable as `airouter_endpoint_errors_total` (one global
  counter, incremented by `Metrics.EndpointError`) and per endpoint as
  `airouter_endpoint_attempt_failures_total{endpoint}`. No `airouter_*_circuit_*`
  series may be shipped: with no breaker state there is nothing to transition, and
  an exposition block with no writer behind it is dead code, not a metric.
- Dead/unwired metrics must not be shipped; if a metric is exposed it must be 
  incremented at the real path.
- Dashboard telemetry: retention ring (7d default), journal restore, prune. 
  `DashboardQuery` must not hold the global write lock during aggregation; snapshot 
  then aggregate outside lock. Telemetry stop must quiesce background writes 
  (WaitGroup). Restore must clear stale ring slots outside the restored window.
- Metrics must not OOM: retention structures have a practical, configurable bound; 
  document memory cost.
- Config churn must not grow labels unbounded (hot-reload safe).

## 6. Config pipeline & sync rules

- Sync commands: `python3 fetch-free-models.py --json --probe-auto --save 
  /tmp/free-models.json`, then `python3 regenerate_config.py --write`, then 
  `python3 scripts/check-rules.py`. `--probe-auto` records whether each chain 
  terminator actually answers; the generator refuses to write a terminator the 
  provider has refused.
- Free-tier refusals need no sync-time handling: the daemon records them in
  `cooldowns.db` from real client traffic as an error count that demotes the
  endpoint at request time. Never hard-code a model's free status into a curated
  list.
- Permanent blacklist: cooldowns.db rows reporting 404/"not found" on a model
  whose release date is older than two weeks (`RUNTIME_MIN_AGE_DAYS = 14`, plus
  404s on two consecutive days, and 404s on at least two endpoints for
  multi-key providers) land in `blacklisted-models.json` (committed). The sync
  runs this automatically. `fetch-free-models.py --blacklist-report` prints the
  current blacklist. `--no-blacklist` re-admits everything and must not be left
  set. Rule 14 keeps a blacklisted id out of config.yaml.
- Rule 8: every model in a chain must be in the fetched model list. Rule 6: 
  terminator comment must match probe verdict.
- Terminator placement: the auto-router terminator (`opencode/big-pickle`) is
  the LAST entry of the `work` profile and of no other. `fast` carries small
  models only and must never terminate on the router; `smart` and `large`
  exhaust their concrete endpoints. `regenerate_config.py` appends the
  terminator to `work` only, `validate-config.py` rejects a `fast` chain that
  ends on it, and `check-rules.py` (rule 6) reports both a `work` chain
  without it and a non-`work` chain carrying it.
- `regenerate_config.py` safe by default (no `--write` = report only). 
  `validate_config_text` refuses to write if a provider lost its url, a protected 
  top-level key vanished, or a profile ends up empty. Backup (`config.yaml.bak`) 
  then temp file + fsync + `os.replace`.
- Header preservation anchors on `(?m)^models:` (not the literal inside comments). 
  Find block end as the next top-level key.
- Model matching: tiered slug matcher (exact normalized → alnum-folded equality → 
  contiguous containment, least decoration wins → difflib ≥0.85 restricted to 
  insertion/deletion-only edits; sizes never collapsed; ambiguity refused; opaque 
  ids `x-*`, `stealth`, `preview` never matched). Google `*-latest` aliases resolve 
  via v1beta/models to the newest stable numbered version (`match_id`) before AA 
  enrichment; unresolvable aliases skipped.
- AA enrichment migrated to V2 API; stop chain collapsing. Arena.ai code ELO as 
  fallback intelligence signal.
- First-seen cache records fetch date for models without AA release dates; stable 
  across runs. Sort: intelligence desc, release date desc (newest first), size-tier 
  desc (large before small).
- Google keys are a key group: emit the same model on every configured Google key 
  (gemini..gemini5) consecutively, like nvidia/nvidia2/nvidia3 and 
  commandcode/commandcode2.
- NVIDIA models emitted as consecutive nvidia/nvidia2/nvidia3 trio.
- Opencode endpoints probed with a real 1-token call; only those answering 200 
  emitted. Drop provably-dead opencode endpoints.
- Protocol normalization parity between Python and Go (`responses_outbound.go` 
  `protocolFor`).
- `preferences` struct: `newest_first_on_tie`, `top_k_jitter`,
  `default_max_tokens`, `max_label_cardinality`, `max_upstream_concurrency`
  (alias `max_concurrent_upstreams`), `tor_instances`, plus the
  `commandcode_*`/`max_concurrent` concurrency aliases. The removed keys
  `initial_rotation_window`, `cooldown_jitter`, `circuit_breaker_threshold` and
  `circuit_half_open_probes` must not reappear in config.yaml, README, RUNBOOK or
  the generator.
- Systemd: `scripts/run-airouter.sh` sources `.envrc` under `set -a` and execs the 
  daemon; fails closed when `.envrc` missing. Port 9090.

## 7. Verification & gate procedures

- `scripts/gate.sh` is the canonical entry point: serialized with flock, fingerprints 
  the tree, refuses to call a run valid if the tree changed underneath (exit 3). 
  Run everything through it.
- `scripts/run-config-tests.py` runs pytest in-process (nothing rewrites output) 
  and asserts a collection floor (default 40), so "collected 0" is a failure. Real 
  binary for opaque failures: `/home/fra/.local/bin/pytest`.
- The shell layer rewrites `python3 -m pytest` and `go test` output into a one-line 
  summary and reports a suite that FAILED TO COLLECT as "No tests collected" with 
  exit 0. Never read a pass from that form.
- `scripts/mutation-check.py` plants a defect in the sync chain, proves the suites 
  go red, restores the tree, and exits non-zero if any planted defect went unnoticed. 
  Run after changing the config pipeline, fetcher, or rules checker. Exact per-suite 
  test floors (`SUITE_TEST_FLOORS`); a suite losing even one test fails the build.
- `scripts/secret-scan.sh` checks tracked content, recent history, `.git/config`. 
  Covers gh*/github_pat_/glpat-/AKIA/xox* and private-key headers. No false positives 
  on `api_key_env` or CI key fixtures.
- `scripts/sse-negative-check.sh` proves SSE ordering tests have teeth: reintroduces 
  the historical bug, requires tests to fail, restores, requires pass + byte-identical 
  file. Exit 2 if `streamSSE` refactored past the mutation site.
- `scripts/gate.sh` is the canonical entry point: one run at a time (`flock` on a
  lock FD), a tree fingerprint taken before and after the run (a tree that changed
  underneath is reported INVALID, never as a pass), and every stage registered
  through `run` / `run_live` / `fmt_ok` — `go build`, `go vet`, `gofmt -l .`, both Go
  suites, the smoke scripts, every selftest, `doc-verify`, `recovery-check`, the
  config and mutation stages. The registry is asserted against the printed verdicts,
  so a stage that ran without a verdict (or a verdict without a stage) fails the run.
  Run everything through it.
- `scripts/gate.sh` has TWO PROFILES. The default `fast` profile runs the critical
  path only (build, vet, gofmt, a curated Go subset covering the core contracts,
  the lints, the config rules check, the suite-size check and the gate's own
  integrity suite) and finishes in seconds; `bash scripts/gate.sh full` runs every
  stage (~25min) and is what to run when breakage is expected. A full-only stage is
  registered through `run_full` / `run_live_full` / `fmt_ok_full`: in the fast profile
  it is DEFERRED, not absent — the summary names what was deferred, and the
  accounting guard reconciles passed+failed+skipped+deferred against the registered
  total in BOTH profiles. A stage must never quietly stop running.
- Documentation claims are EXECUTED, not grepped: `scripts/doc-verify.sh` extracts the
  refspecs out of `dist/README.md`'s fenced `sh` blocks and runs each against a freshly
  generated bundle; `dist-freshness-check.sh` judges the bundle/patch against local
  HEAD and `recovery-check.sh` proves they recover it. The audit layer
  (`docs/audit.md`, `scripts/audit-{drift,attribution}-{check.py,selftest.sh}`) was
  REMOVED in commit `1992d78`; no gate stage, test or CI step may call it again.
- CI (`.github/workflows/ci.yml`): jobs `go`, `config`, `sse-contract`, plus the fuzz,
  shell-lint, secret-scan, nomenclature and selftest stages; every job sets
  `continue-on-error: false` and `fail-fast: false`. A step may only name a script that
  exists in the working tree — a step calling a deleted script is a guard that is
  permanently red or silently skipped, never a check.
- Fuzzing: `scripts/fuzz-gate.sh` discovers targets recursively, fuzzes one package 
  per invocation, checks untracked crashers per target directory. 
  `scripts/fuzz-gate-selftest.sh` reproduces the multi-package layout.
- After editing a test file, grep for the new test by name before believing a result. 
  A write can report success and not land.
- Never `git checkout -- <path>` to undo your own edit — it discards the WHOLE 
  working-tree file and silently destroys prior uncommitted work. Check 
  `git status --porcelain -- <path>` before editing; restore from a copy you made 
  (`cp` before, `cp` back after).
- Never commit secrets (`.env`, credentials, keys). Don't use `git remote -v` (may 
  include tokens).
- Model list changes go through the documented sync pipeline; don't hand-edit 
  config.yaml chains.

## 8. Forbidden / required behaviors (audit-derived)

- No client-visible errors: any upstream error (including mid-stream) must be 
  caught, the session moved to the next model, and streaming resumed with only a 
  slight delay. The client must never see an error.
- No duplicated or truncated SSE output: exactly one terminating sentinel, last; 
  no leading sentinel; comments not leaked.
- No unbounded fallback loops: every loop is bounded by `maxAttempts` per pass
  and by the interruption budget per attempt, and a pass that finds no working
  model ends the request when the client has gone away — never by handing the
  client a degraded completion it would have to retry past.
- No degenerate answer for a living chain: a non-empty chain on the requested
  profile is cycled until it answers or the cycle ceiling
  (`budgetState.cycleLimit`: two interruption windows or half the chain at the
  30s per-attempt floor, whichever is larger) is reached. A "retry budget
  exhausted" completion is a defect. The capped walk is the one permitted
  terminal answer, and it is a VISIBLE failure (`writeCycleExhausted` 503 / SSE
  `error` / `response.failed` / WS `error`), never an empty 200 the client has
  to retry past.
- No dead goroutine on a WebSocket turn: the hijacked socket's death must cancel
  the turn's context.
- No parked endpoints: nothing may be time-based out of rotation, so no request
  may be delayed or failed waiting for a cooldown or a breaker probe that no
  longer exists.
- No data races: config pointers atomic; session/error-count maps guarded; no
  write under RLock; inflight uses RWMutex.
- No unbounded memory: metrics labels capped; ErrorCount capped at
  `maxErrorCount = 100`; stale entries cleaned; debounced saves.
- No 503 on saturation: fall back instead.
- Config reload atomic: single atomic store onto one shared `*atomic.Pointer[Config]`.
- HandleAdminConfig POST/PUT reuses ReloadConfig.
- Hot-reload config from disk: watchConfig polls SHA-256 every 3s, invalid configs 
  logged and skipped, last good config stays active.
- Request body session derivation must happen after injection and before routing.
- Vision requests must never 503 generically when a vision-capable model exists in 
  the chain (intercept + friendly message).
- `/metrics` must be authenticated; health/state endpoints should be access-controlled 
  when auth enabled.
- Dead code / unwired handlers / unwired metrics are defects — remove or wire them.
- gofmt clean; go vet clean; go test -race green.
