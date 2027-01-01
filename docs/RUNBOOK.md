# airouter — Operator Runbook

This document describes how to operate the airouter gateway: configuration,
error-driven priority ranking, metrics, admin endpoints, and common failure
modes.

## Configuration

The gateway reads `config.yaml` on startup and hot-reloads it every 3 s when
the file's mtime or size changes (see `watchConfig` in `main.go`). The reload
is atomic: gateway, router, and proxy share one `*atomic.Pointer[Config]`, so
an in-flight request never observes a mix of old and new pointers.

### Top-level structure

```yaml
providers:
  <name>:
    url: https://...            # http:// or https:// required
    api_key_env: ENV_VAR        # optional; reads from environment
    headers:                    # optional; sent on every upstream request
      X-Custom: value
preferences:
  newest_first_on_tie: true     # tie-break newer models first
  top_k_jitter: 3               # elite tier a NEW session's first pick is
                                # drawn from; range 1..16, 1 = best-first
  max_label_cardinality: 512    # per-map label cap (see Metrics)
models:
  smart:                       # logical model name
    chain:
      - provider: <name>
        model: <upstream-model>
        protocol: responses      # optional; absent means chat/completions
```

`protocol` is per ENDPOINT, not per provider, because a provider's catalog is
not uniformly Responses-capable: measured 2026-10-02, opencode's
`muse-spark-1.{2,3}-contributor-free` answer `400 ModelProtocolUnsupported` on
`/chat/completions` while answering 200 on `/responses`, and `big-pickle` is the
other way round. Without the field the router still recovers — it flips and
retries the same endpoint — at the cost of one failed round trip per endpoint
per process start. `src/fetch_free_models/fetch-free-models.py` records the shape its probe proved,
`src/regenerate_config.py` writes it, and `check-rules.py` rule 13 compares the two.
Never write `protocol: chat`: absence already means it.

### Logical models

The four logical models are fixed: `smart`, `work`, `fast`, `large`. Each
maps to a fallback chain. The client always requests a logical model; the
gateway resolves it to a concrete endpoint at request time.

### Provider API keys

Keys are read from environment variables named by `api_key_env`. The gateway
refuses to start without a gateway API key (`GATEWAY_API_KEY` or `-api-key`)
unless `-allow-no-auth` is passed (insecure).

### The Command Code endpoint

`api.commandcode.ai` answers `/v1/generate` with an NDJSON event stream, not
Chat Completions. Endpoints that use it carry `protocol: commandcode` and go
through the translation in `commandcode.go`. The `npx taste` client is a thin
wrapper over `command-code taste`, so that CLI must be `>= 1.96.0` (Node `>=22`).

The same translation is also exposed as a standalone OpenAI-compatible surface
on its own port, for clients that want a Command Code model directly rather
than one of the four logical models. A provider is directly exposed on the
port named by its `api_port` entry in the config:

```yaml
providers:
  commandcode:
    url: https://api.commandcode.ai
    api_key_env: COMMANDCODE_API_KEY
    api_port: 3050
```

- It is the built-in replacement for the separate `commandcode-proxy` process.
  Stop that process first, or the two will fight over port 3050 (the gateway
  logs the bind error and keeps serving the main port).
- `POST /v1/chat/completions` takes a normal Chat Completions body. The `model`
  is passed to Command Code **verbatim** — no logical-model lookup, no chain
  rewriting — so any model id the upstream accepts works, listed in `/v1/models`
  or not.
- It authenticates with the same gateway key.
- The providers sharing an `api_port` are the failover order: each is a
  different API key on the same upstream, so a rate-limited first key falls
  through to the next. A session sticks to the key it started on.
- Ranking state is shared with the main gateway: an attempt that failed here
  raises that endpoint key's error count there too, and vice versa.
- `/v1/responses` is not served; it answers 404 naming the supported path.

## Routing

1. A request arrives for a logical model.
2. `bodySessionID` derives a stable session ID from the logical model plus the opening of the conversation (the first system and first user message), so a conversation keeps the same id as turns are appended. This is the sticky-session key.
3. `SelectEndpoint` / `SelectEndpointForTokens` rank the chain by live priority
   score (`intelligence * tps * successes / (successes + failures)`,
   host-penalized) and return the pinned endpoint for a known session, or — for a
   brand-new session — one endpoint drawn from the top `top_k_jitter` of the
   ranking.
4. On failure the endpoint is marked `tried` (per-request set) and `RecordError`
   records a failure event that lowers its success rate; the loop re-ranks and
   walks on. A success (`RecordSuccess`) records a success event, so the rate
   climbs back as successes outnumber the failures they are compared against.
5. Nothing is ever time-parked: `SelectEndpoint*` always returns a zero wait, so
   the walk is bounded only by `maxAttempts` and the interruption budget of the
   current pass.

Two details decide whether that ranking can do its job at all:

- **The context filter runs before the ranking.** `contextFits` drops an
  endpoint whose advertised window is smaller than the prompt, and the prompt's
  size is estimated from the request body at `charsPerToken = 3` characters per
  token (a realistic BPE ratio, not the old 2). An over-sized estimate hides the
  best-ranked endpoints from the walk: measured live 2026-12-05, a 550KB
  request was estimated at ~264k tokens and was refused for
  `nvidia:moonshotai/kimi-k3.1-pro` (262144 window) by a 2k-token margin while
  the real prompt was ~150k, so `smart` was left with the six 1M-window models,
  every one of them answering a free-tier 429, and the chain cycled until the
  client gave up. At `charsPerToken = 3` the same request estimates at ~184k
  tokens, 18 endpoints are eligible instead of 6, and the walk starts on the
  highest-scoring endpoint, which answers. A prompt that is genuinely near a
  window's limit gets the upstream's 400, and the walk advances.
- **A session follows the model that answered.** `RebindSessionOnSuccess`
  re-pins the session when a request had to leave its pinned endpoint and
  another model answered, so the next request of that conversation starts on
  the model that worked rather than re-tripping the one that failed. A request
  that answers on its pinned model never re-pins, so concurrent same-session
  requests still do not fight over the sticky entry.
- **A session keeps the window class it outgrew.** Each session remembers the
  peak prompt size it has presented (`sessions.max_prompt_tokens` in
  `cooldowns.db`), and the context filter is applied to that peak rather than
  to the current prompt alone. A conversation that grew past a model's window
  therefore keeps a model that can still hold it, instead of oscillating back
  to the small one on a later, shorter turn. The peak is clamped by the
  largest window the requested chain advertises, so it can narrow the walk
  but never empty it, and it never makes the current request fit.

Each pass of the chain is bounded twice, by `budgetState`:

- `maxAttempts = chainLen*3 + 1` bounds the iterations of one pass.
- An **interruption budget** bounds elapsed time, because attempts alone is not a
  bound — an attempt that hangs until its per-attempt timeout costs far more
  than a fast 429. The budget is `fallbackBudget(timeout)`:
  `maxFallbackWallClock` (60s) for a normal request and `2*timeout+10s` for a
  large context, never below twice `minContextTimeout` — the window always holds
  two minimum-length attempts. A size-derived attempt above the floor (a prompt
  over 1000 tokens, up to 35s) takes more than half that window, so the second
  attempt gets what is left. The first attempt is always allowed, so a request
  is never failed before it has been tried once.
- Every attempt the gateway sizes itself lasts at least `minContextTimeout`
  (30s), so the attempt cap alone is a terrible bound (82 attempts x 30s = 41
  minutes for `smart`). The walk therefore also has a **cumulative dead-time
  ceiling** (`budgetState.spent`): the time the client spends without output,
  measured from the last token that reached it. Output ends the interruption,
  so a long generation is never charged against it. When the ceiling is
  reached the request is answered (degraded) instead of being held open.
  An explicit provider ceiling (`max_interruption`, a provider's own
  `timeout`) is honored as configured — it shortens ONE attempt, and that
  attempt's deadline is never shown to the client.

A pass that spends either bound does NOT end the request. It CYCLES
(`budgetState.rollover` / `cycleChain`): a fresh attempt counter, a fresh
interruption window, every chain member eligible again — and a pause of
`cyclePause` (250ms, doubling per pass, ceiling 2s, so always under 3s) before
it starts. The client asked for a profile; the gateway keeps cycling that
profile's models, every provider API key included, until one answers or the
client disconnects.

Cycling is bounded. `budgetState.cycleLimit` is the larger of two interruption
windows (`maxCycleWindows = 2`) and `cycleWallClock(chainLen)` — half the chain's
endpoints at the 30s per-attempt floor each one is allowed (a 10-endpoint chain
gets 5 x 30s = 150s), never below 60s. The chain-derived half is what keeps a
long chain walkable: a flat 60s cap stopped the 25-endpoint `smart` chain after
two attempts with 23 healthy endpoints it never reached. When the ceiling is
reached the walk stops cycling and the surface answers a **visible failure**
rather than re-probing a permanently dead chain forever — an unbounded cycle
would hold the request, its goroutine and its sockets open indefinitely. Two
windows is what a transient outage needs to clear; a chain still dead after that
is answered, not held.

> Why not answer a degraded 200 when the budget runs out? Because the degraded
> answer is invisible to the client, which simply retries — and the session id is
> derived from the request body, so every retry lands on the same exhausted
> session and gets the same empty completion. A degraded 200 on an exhausted
> chain is a client-side infinite loop. So the capped walk answers `503` with
> `Retry-After: 5` (a stream gets an SSE `error` event then `[DONE]`, the
> Responses stream a `response.failed`, the WebSocket an `error` frame): the
> client can see it was not served and back off. Measured 2026-12-03, a capped
> walk answers in ~62s instead of holding a dead chain for 121.8s.

The answers that remain are the ones with nothing to cycle, plus the capped
walk:

| Exit | Trigger | Response |
| --- | --- | --- |
| Empty chain | the profile has no configured endpoints | 200 degraded (`X-Airouter-Degraded`) |
| Vision impossible | no vision-capable model left in the chain | 200 with `Vision not supported` / `Vision currently not available` |
| Client gone away | the request context is cancelled | nothing is written (a stream still gets its terminating sentinel) |
| Cycle ceiling spent | the walk used every cycling window it is allowed (`cycleLimit`) | `503` + `Retry-After: 5` and an OpenAI-shaped error body (`X-Airouter-Degraded: cycle-exhausted`); a stream gets an SSE `error` event then `[DONE]`, the Responses stream `response.failed`, the WebSocket an `error` frame. A stale session response, when one exists, is served 200 instead — stale beats a failure. |

All five fallback loops (chat completion, chat stream, Responses, Responses
stream, Responses WebSocket turn) share this policy, and
`TestAllFallbackLoopsAreBudgetBounded` parses their source and fails if any
loop ships without a `budgetState`. That test exists because a loop was found
shipping unbounded, bound only by a loose 10-minute timeout.

### Endpoint error state (priority ranking)

There are no cooldowns and no circuit breakers. The router keeps one live map of
endpoint attempt events (successes and failures, each with a timestamp) in memory
and a matching one for hosts, ranks each chain by
`intelligence * tps * (successes / (successes + failures)) * hostPenalty * priorityModifier` before
every selection, and flushes state to `cooldowns.db` (SQLite, WAL mode) next to
the config file.

The rate is measured inside a 24h rolling window (`errorDecayWindow`), so
yesterday's failures stop counting against an endpoint on its own.
`RecordSuccess` appends to the successes and clears any host penalty; the failure
history is deliberately KEPT, because the rate is exactly the comparison between
the two sides. The retained history is capped at 100 attempts AS A WHOLE — the
newest ones, whichever side they are on — so a permanently failing endpoint can
be demoted (floored at `minSuccessRatio = 0.05`) but never deleted from the
ranking, and the rate never freezes at 0.5 for an endpoint that accumulated a
hundred of each (capping each side on its own pinned it there: both lists stayed
full, so neither a fresh outage nor a recovery could move the ratio).

What each failure kind does:

| Failure | Effect |
|---------|--------|
| Any non-200 (`RecordError`) | +1 on the endpoint's error count → the score is divided → it ranks below every healthier sibling |
| Transport failure, no HTTP response (`RecordErrorFromError`) | +1, status code recorded as 0 |
| Host answered with no HTTP response at all (`PenalizeHost`) | +1 on every endpoint sharing that upstream host URL (nvidia/nvidia2/nvidia3 share one host), refreshed with a 10m expiry |
| Any 200 | Error count deleted, host penalty cleared, full rank restored, saved immediately |
| Client disconnect | Nothing. Classified as a client disconnect, never counted against the endpoint |
| Gateway-wide upstream saturation | Nothing. A concurrency limit, not an endpoint fault |
| Proxy refused the tunnel / died mid-tunnel (`ProxyError`) | Nothing on the endpoint: the PROXY is marked down (`proxyCooldown` = 30s) and the endpoint keeps its full rank, because a dead middleman says nothing about the model behind it. Every fallback loop (chat non-stream, chat stream, Responses non-stream, Responses stream, WebSocket turn) must carry the same `errors.As(err, &pErr)` guard |
| Stale keep-alive EOF (upstream answered, then dropped the pooled connection without `Connection: close`) | Nothing. The single attempt is retried on a fresh socket (`doWithStaleRetry`) and the client keeps its content |

Read the state:

```sh
curl -H "Authorization: Bearer $KEY" http://127.0.0.1:9090/admin/cooldowns | jq
# {"errors":[{"model_key":"opencode:muse-spark-1.2-contributor-free",
#             "error_count":4,"status_code":429,"last_error":"..."}],"count":1}
curl -H "Authorization: Bearer $KEY" http://127.0.0.1:9090/v1/airouter/state | jq
```

The dashboard repeats the demotion per chain card — `chains[].endpoints[]`
carries `error_count` and `last_error` alongside `eligible` — so the panel
answers "why did this endpoint sink" without a second request.

Clear it (immediate persist, `404` when the named key has no recorded error):

```sh
# one endpoint
curl -X DELETE -H "Authorization: Bearer $KEY" \
  'http://127.0.0.1:9090/admin/cooldowns?model=opencode:muse-spark-1.2-contributor-free'
# everything — every endpoint returns to full rank at once
curl -X DELETE -H "Authorization: Bearer $KEY" \
  'http://127.0.0.1:9090/admin/cooldowns'
```

Two properties are deliberate:

- **A demoted endpoint is still selectable.** Nothing is parked for minutes or
  days, so a 404 or a permanent auth error divides the score instead of removing
  the model for a week. The fix for "every request pays a full round trip to an
  endpoint that can never succeed" is the error count combined with the sync-time
  blacklist, not an expiry.
- **A single success restores full rank.** A model that recovers is back at the
  head of its chain on the next successful response, with no residual penalty.

What still reads the HTTP status code is not a backoff schedule: a
`ModelProtocolUnsupported` refusal flips the wire shape and retries the SAME
endpoint (see `protocol` above); a 400/401/403/404 that is neither a protocol nor
a quota refusal advances the chain at most once and then gets a 200 with a short
assistant message rather than the client's error; and the status feeds the
failover-reason breakdown (`airouter_failovers_total_by_reason{reason}`) and the
`status` label of `airouter_failures_total`. `Retry-After` is still parsed
(`ParseRetryAfter`) and carried on `ProviderError`, but it sets no wait — the
gateway does not sleep on a provider's schedule.

Persistence details: the router debounces writes (`cooldownSaveInterval = 5s`) and
commits one transaction per flush, upserting only rows that actually changed; a
row stays on disk while its `ErrorCount` is non-zero, regardless of the legacy
`expiry` column, which is no longer written. A pending flush is written on
`Close()`. Rows for endpoints that left the config are deleted by the session
sweeper (`cleanupStaleEntries`), which also re-caps counters.

### The admin dashboard

`GET /admin/dashboard` (and the JSON it fetches, `GET /admin/dashboard/data`)
require the same bearer token as the rest of the admin surface. The page shows,
for a selectable window:

- **Inflight** — first on the page: the models that are GENERATING TOKENS for
  a live session right now, with the live session count and cumulative lifetime
  per profile. A session that has produced no token is not counted: a request
  whose whole chain refused it (quota refusals, transport errors) must not
  park its model on the panel for the rest of the session TTL.
- **Chain status** — the profiles in reading order (`smart`, `work`, `fast`,
  `large`, then any further profile sorted by name), each listing its configured
  endpoints in their LIVE ranking (descending priority score, `rank` 1, 2, 3…),
  each carrying the
  score with the breakdown that produced it — intelligence (and whether it is
  known), effective t/s, the success rate with its raw successes/failures count,
  host penalty — so the
  panel shows why an endpoint sits where it does, not merely that it does. Every
  breakdown tag is coloured on a red-to-green gradient: each relative component
  (intelligence, t/s, base) is scaled against the best value visible on THAT
  chain, while the success rate and the host penalty are absolute — a high
  success rate and a healthy host are green anywhere. All chain members count as eligible: priority
  routing parks nothing, so the panel is an inventory of the chain rather than a
  health view. Its payload carries no cooldown countdown and no circuit state.
  Read health from the two items below.
- **Leaderboards** — fastest, busiest, highest failure ratio, most tokens, slowest,
  derived from the same per-endpoint attempt aggregates as the
  `airouter_endpoint_attempt_*` series. A high failure ratio is the dashboard's
  equivalent of the old "this model is on cooldown" pill.
- **Errors** — the endpoint error-count map behind `/admin/cooldowns`
  (`model_key` → `error_count`, `status_code`, `last_error`), with checkboxes to
  clear it; that card is the same DELETE `/admin/cooldowns` as above.
- **Inflight** — models generating tokens for live sessions and how many
  sessions each is serving. Expanding a model lists its sessions, and each row
  carries `first_30_tokens` / `last_30_tokens` — the opening and trailing 30
  tokens of that conversation (system prompt excluded, it is identical across
  sessions) plus `tags`, the most frequent content words, to hint at the
  topic. Each snippet gets its own row with a bold `head:` / `tail:` label,
  so the boundary between a long opening and a long tail stays readable.
  Edge punctuation is trimmed from each tag and punctuation-only or
  numeric-only tokens are excluded entirely, so a tag always carries a
  letter; the preview windows themselves keep the client's words verbatim.
  session's topic without correlating a body-derived hash.
- **State database** — a read-only snapshot of the persisted tables (TPS, sticky
  sessions, meta) plus the database path and on-disk size.

```sh
bash scripts/smoke_dashboard.sh   # boots the gateway against a fake upstream and
                                  # asserts the dashboard reflects real traffic
```

## Metrics

Prometheus text-format metrics are exposed at `GET /metrics`, authenticated
with `Authorization: Bearer <key>` like the admin surface. The series are
labelled by provider and model and describe routing behaviour, so an
unauthenticated scrape is an information leak, not a health check — use
`/health` (below) for liveness.

| Series | Type | Use |
|--------|------|-----|
| `airouter_requests_total{model,status}` | counter | Traffic per profile, CLIENT-FACING status only — a failed upstream attempt that the walk recovered from is counted by `airouter_endpoint_errors_total`, never here |
| `airouter_failures_total{status}` | counter | Client-visible failure codes |
| `airouter_request_duration_seconds` | histogram | End-to-end latency |
| `airouter_fallbacks_total`, `airouter_fallbacks_total_by_endpoint{endpoint}` | counter | Which endpoint is failing over |
| `airouter_endpoint_errors_total` | counter | Failed attempts recorded against an endpoint — the ranking-demotion signal |
| `airouter_endpoint_attempts_total{endpoint}` | counter | How often each upstream is reached |
| `airouter_endpoint_attempt_failures_total{endpoint}` | counter | Failure ratio per upstream |
| `airouter_endpoint_attempt_duration_seconds{endpoint}` | histogram | Per-attempt cost per upstream |
| `airouter_sse_comments_routed_out` | counter | Upstream keepalive chatter filtered out of the event path |
| `airouter_failovers_total_by_reason{reason}` | counter | Why the chain advanced past an endpoint (see below) |
| `airouter_metrics_label_overflow_total` | counter | Label observations folded into `__overflow__` because a map was full with nothing recyclable |
| `airouter_metrics_label_evictions_total` | counter | Endpoint series recycled out of the window into `__overflow__` to make room for a new label |
| `airouter_evicted_attempts_latency_seconds_sum` | gauge | Latency of attempts whose endpoint was evicted. **Not** a histogram — see below |
| `airouter_evicted_attempts_latency_seconds_count` | gauge | Count of attempts whose endpoint was evicted. **Not** a histogram — see below |

The `airouter_endpoint_attempt_*` series are the ones to read when deciding
whether a fallback chain needs reordering: `fallbacks_total` says an endpoint
misbehaved, but only the attempt series say whether it is worth reaching at
all. A high attempt count with a high failure ratio means the endpoint is
reached and broken (demote it); attempts piling into the 30s+ buckets mean the
chain pays a real timeout for it on every request (reorder it, or shorten the
provider's own budget where the provider allows it — the gateway's own floor
is 30s). `airouter_sse_comments_routed_out` should normally be non-zero — it
counts `: keepalive` lines stripped before they could be misread as events.

All four request surfaces (chat completions, responses, responses-stream, and
responses-websocket) record the per-endpoint attempt telemetry, so the series
cover fallback traffic regardless of which surface the client used.

### Failover reasons

`airouter_failovers_total_by_reason{reason}` breaks down the failover count by
*why* the chain advanced past an endpoint — the dimension the endpoint series
cannot answer. The reason set is closed (these are the only values the gateway
ever emits):

| reason | Meaning |
|--------|---------|
| `transport` | Dial/TLS/timeout/EOF before any HTTP response (upstream or proxy) |
| `http_5xx` | Upstream returned 5xx |
| `http_429` | Upstream returned 429 (rate limit) |
| `http_4xx` | Upstream returned other 4xx (400/401/403/404) |
| `protocol` | Upstream refused this wire shape (`ModelProtocolUnsupported`) |
| `quota` | Upstream quota/credit refusal (not a rate limit) |
| `truncation` | Upstream body exceeded `maxUpstreamBodyBytes` |
| `parse` | 200 response whose body is not a valid completion |
| `sse_parse` | Streaming: an SSE event parsing failure mid-stream |
| `idle_timeout` | Streaming: upstream stalled past the idle timeout |
| `unknown` | Not classified above (should be rare; worth investigating) |

Use it to answer "which endpoints are failing and WHY" without log grepping:
a high `transport` count points at network/proxy issues, a high `idle_timeout`
at slow upstreams, a high `http_429` at rate limits. The reason is recorded
alongside the per-endpoint fallback count, so the two series can be cross-referenced.
	alongside the per-endpoint fallback count, so the two series can be cross-referenced.

	Every fallback also emits a structured log line (prefix `[fallback]` for
	non-streaming attempts, `[fallback][mid-stream]` for ones that happened
	after content had already reached the client) with the classified reason, the
	failed endpoint, the HTTP status (or 0 for a transport error), and a
	truncated error/body. These lines are emitted even when no metrics backend
	is wired (unit tests, degraded deployments), so `grep '\[fallback\]'` is the
	first-line command for "was there a failover here and why".

	Example:
	```
	2026/10/30 13:05:25 [fallback] reason=transport endpoint=bad:m-bad status=0 err=Post "http://127...": connect: connection refused
	2026/10/30 13:06:27 [fallback][mid-stream] reason=transport endpoint=first:m-first status=0 err=unexpected EOF
	```
### Label cardinality is bounded

Endpoint and model labels are derived from config, and config is **not** fixed
for the process lifetime: `POST /admin/config` accepts an arbitrary new config
and the file watcher hot-reloads every 3s. Without a bound, a config churn loop
(or a model sync that keeps inventing model ids) grows the registry until the
gateway is OOM-killed — the metrics endpoint becomes a way to kill the process.

So every label map is capped in `metrics.go`. The endpoint map (which backs
`airouter_endpoint_attempt_*`, the series you actually diagnose with)
**recycles**; the smaller maps (`requests_by_model`, `requests_by_status`,
`failures_by_status`, `fallbacks_by_from_endpoint`, `proxy_requests`)
**collapse**. Both end in a single `__overflow__` bucket. There is no circuit-state
map to bound: priority routing has no breaker state to label.

**Recycling** (`attemptsByEndpoint`): once the map is full, a new endpoint label
evicts the least-recently-admitted tracked endpoint and rolls its attempt count,
failure count and latency sum into `__overflow__`. Recycling rather than
first-come admission is the whole point: with a never-releasing registry, a
burst of labels from a config that is no longer live holds its slots
permanently, and a genuinely hot endpoint that first appears later is
collapsed forever. The gateway would then report a broken upstream as "no
data" indefinitely — the worst possible failure for the series whose entire job
is answering "is this upstream healthy?". Admission is FIFO, not LRU:
re-touching an endpoint does not refresh its position, which avoids taking the
global write lock on every single observation.

Two consequences specific to the endpoint map:

- **Attempt counts, failure counts and latency sums are never lost.** They roll
  into the bucket, and the totals are exported as the
  `airouter_evicted_attempts_latency_seconds_{sum,count}` gauges.
- **Per-band histogram data is *not* merged**, and cannot honestly be. Once the
  endpoint is gone, "the 0.25s band held 40 observations, all from a label we
  evicted" is not representable.

That second point is why **`__overflow__` is not exported as a histogram at
all** — no `_bucket`, `_sum` or `_count` series exist for it under
`airouter_endpoint_attempt_duration_seconds`. An earlier version did export
one, and it was actively corrupt rather than merely imprecise:

```text
airouter_endpoint_attempt_duration_seconds_bucket{endpoint="__overflow__",le="0.25"} 0
airouter_endpoint_attempt_duration_seconds_bucket{endpoint="__overflow__",le="45"}   0
airouter_endpoint_attempt_duration_seconds_bucket{endpoint="__overflow__",le="+Inf"} 11
airouter_endpoint_attempt_duration_seconds_sum{endpoint="__overflow__"} 0.110000
airouter_endpoint_attempt_duration_seconds_count{endpoint="__overflow__"} 11
```

The 11 observations are reported as *entirely above 45 seconds* while their own
sum says they averaged 10ms. A Prometheus histogram is cumulative, so every
finite bound must be `<= +Inf`; here the largest is 0. Nothing rejects it — the
scrape parses, the family declares `histogram`, every dashboard is green, and
`histogram_quantile` returns a plausible number with no relationship to
reality. A silent wrong answer is worse than no answer.

So the overflow totals are published as **gauges** under names that no quantile
function will accept by accident. Two consequences when writing queries:

- **Do not** pass `airouter_evicted_attempts_latency_seconds_*` to
  `histogram_quantile`. The distribution genuinely does not exist; only the
  count and sum do.
- Mean latency of evicted attempts, if you want it, is
  `airouter_evicted_attempts_latency_seconds_sum / airouter_evicted_attempts_latency_seconds_count`.
  Both series are emitted for **every** endpoint label (zero for live ones), so
  a ratio over the whole set needs no special case and the metric does not
  appear and disappear as the cap is crossed.

The gauges are counters in spirit but are declared `gauge` deliberately: an
eviction *adds* to them, and a `rate()` over a series that can decrease is worse
than no series. Read them as totals since process start, not as a rate.

**Collapsing** (the other maps): a label that is not already tracked and finds
the map full is counted directly against `__overflow__`. This costs no series,
so `airouter_metrics_label_overflow_total` increments and should be `0` in a
healthy deployment.

- **Already-tracked labels stay distinct.** A churning config never displaces
  the endpoints that are actually hot; only the tail collapses.
- **If `airouter_metrics_label_overflow_total` is non-zero**, either the cap is
  too low (see below) or something is feeding unbounded label values (check for
  a config rewrite loop). Treat the bucket as "unknown endpoints" rather than
  as one specific provider.
- **If `airouter_metrics_label_evictions_total` is climbing steadily**, real
  endpoints are losing their series to newer ones. Raise the cap.

`__overflow__` always appears under the **same label name the series already
uses**: `requestsByModel` collapses to `model="__overflow__"`,
`requestsByStatus` and `failuresByStatus` to `status="__overflow__"`, and the
endpoint-keyed maps to `endpoint="__overflow__"`. That is deliberate. A bucket
that arrived under a different label name would change the metric's label
schema, which Prometheus reads as a new series — so a query grouping by status
would silently lose the bucket, and an alert watching a status series would
stop covering it. The cap is a safety valve; it must not reshape healthy data.

Grep for `__overflow__` across the whole exposition to find every bucket
regardless of which dimension collapsed.

The cap is a memory bound, not a tuning knob with a correct value: the live
config has 60 distinct endpoint keys, so the 512 default leaves ~8x headroom.

### Tuning the label cap

`preferences.max_label_cardinality` in `config.yaml` overrides the default, in
`[16, 65536]`. It is applied at construction and re-applied on every config
reload, so changing it does not need a restart. Out-of-range values are
**rejected**, not clamped: `scripts/validate-config.py` fails before a restart,
and `Config.validate` fails again after one. Below the floor destroys the
per-endpoint series this exists to protect; above the ceiling defeats the memory
bound, and a setting that silently does something other than what it says is
worse than a startup failure. `TestValidateConfigRangeMatchesGo` asserts the
script and Go agree on the bounds, so they cannot drift apart silently.

## SSE framing contract

A client stops parsing at the first `data: [DONE]`, so a sentinel that appears
ahead of the content silently truncates the response while the request still
returns HTTP 200. `proxy.go streamSSE` therefore guarantees:

- exactly one `data: [DONE]`, always last, emitted by the gateway even when
  the upstream closes without sending one;
- upstream `: keepalive` comment lines are dropped before they can be
  misparsed as an event (counted by `airouter_sse_comments_routed_out`);
- the pre-release prefix (role-only / reasoning-only openers) is flushed
  *before* the event that triggers the release, so a late `role` delta cannot
  follow the first content token;
- with `--tool-calls`, partial tool-call deltas are coalesced into one complete
  call emitted immediately before `[DONE]`, never after it.

`--tool-calls` is the ONE switch for all tool-call handling: delta coalescing,
the model patch that rescues a call a model traps inside its thinking block,
and the leaked-markup scrubber all run only while it is enabled. With it off
(the default) the upstream stream — and the upstream completion body, on the
non-streaming surfaces — reaches the client exactly as the model produced them.
The one exception is `tool_calls[].index`, which strict clients require and
some upstreams omit, so it is normalized on both sides of the flag.

Verify against a running gateway — this checks captured bytes, not status
codes:

```sh
AIROUTER_API_KEY=$KEY python3 scripts/sse-check.py --expect "PING OK" --rounds 3
```

This is wired into CI as the `sse-contract` job, which boots a real gateway
against `scripts/fake-sse-upstream.py` (a deliberately hostile SSE upstream
that interleaves comment lines and omits the trailing blank line) so the
contract is asserted on every push without provider credentials. The fixture
config is `testdata/ci-config.yaml`.

### Required status checks

CI enforces what it can from the workflow file: every job sets
`continue-on-error: false` (so a red X is a failure, not a "known flake"), jobs
use `fail-fast: false` (so one broken guard does not cancel the others and hide
their diagnostics), and a nonzero exit fails the job.

What a workflow **cannot** enforce is whether a red X actually blocks a merge.
That is a repository setting, and until it is configured the SSE contract job
is advisory. This is not reachable from the repo — it is an org-level setting —
so it has to be done once by an admin:

> Settings → Branches → Branch protection rules → `master` →
> "Require status checks to pass before merging".

Add these three required contexts (names must match the job ids exactly):

| Required status check | Job |
|----------------------|-----|
| `go` | build, vet, gofmt, `go test -race ./...`, the test-suite-size check + selftest, fuzz gate + selftest, SSE negative check, secret scan, dist/recovery/shell-lint selftests, nomenclature |
| `config` | config validation, config rules, generator regression tests, mutation preflight + mutation-check, `py_compile` |
| `sse-contract` | end-to-end SSE termination contract, metrics assertions |

A status check that calls a script the tree no longer contains is not a check. The
audit layer (`docs/audit.md` and the `audit-*` scripts) was removed in commit
`1992d78`; a workflow step or gate stage still naming it must be deleted rather
than left to fail or skip. Where this table and `.github/workflows/ci.yml`
disagree, the workflow file is the truth — read it, then fix the one that is
wrong.

Note the check name is the **job id**, not a step name. If `sse-contract` is
left out of this list, the whole point of the job — asserting a bug that
returns HTTP 200 and is invisible to every other check — is that a green build
still ships a broken stream. Mark it required when adding the rule.

## Health

`GET /health` is unauthenticated and returns `{"status":"ok"}`. It exposes no
config, sessions, endpoint error state, provider URLs, or keys — safe for load
balancers.

## Common failure modes

- **A request hangs instead of answering:** on a chain with nothing behind it
  that is the intended behavior, not a stall. Every model of the requested
  profile has failed, so the gateway keeps cycling the chain — one attempt per
  endpoint per pass, every provider API key included, with a 250ms→2s pause
  between passes — until one answers or the client disconnects. The alternative
  (a degraded 200 on an exhausted chain) is invisible to the client, which
  retries the same body forever against the same exhausted session. Cycling is
  bounded by `cycleLimit` (two interruption windows, or half the chain at the 30s
  per-attempt floor, whichever is larger): past that ceiling the request is
  answered, not held open.

  Diagnose with the live ranking and the per-endpoint error counts, then clear
  the demotions that sank the chain:

  ```sh
  # one endpoint — drop its error count, back to full rank
  curl -X DELETE -H "Authorization: Bearer $KEY" \
    'http://127.0.0.1:9090/admin/cooldowns?model=opencode:muse-spark-1.2-contributor-free'
  # everything (every endpoint back to full rank at once)
  curl -X DELETE -H "Authorization: Bearer $KEY" \
    'http://127.0.0.1:9090/admin/cooldowns'
  ```

  Returns `{"cleared":N,"models":[...]}`, 404 if the named key has no recorded
  error.

  **Use the admin endpoint, not a hand edit, while the daemon is running.** The
  router holds the authoritative state in memory and rewrites changed rows from
  it on the next flush, so a direct edit to `cooldowns.db` is reverted within
  seconds. If you must inspect or repair the database, stop the service first
  and back up `cooldowns.db` (plus `-wal`/`-shm` if present).
- **Sticky session pinned to a dead model:** the session ID is derived from the
  request body, so changing the messages or model moves to a new session.
- **Error counts not persisting:** verify the config directory and
  `cooldowns.db` are writable and that no process holds the database lock. The
  router debounces writes (5 s bursts), commits each flush as one SQLite
  transaction, and uses WAL, so a crash cannot leave a half-written state file.
  A row survives a restart while its `ErrorCount` is non-zero; rows for endpoints
  that left the config are deleted by the session sweeper.
- **A 429's `Retry-After` seems to be ignored:** it is. `ParseRetryAfter` still
  parses the header (delta-seconds and HTTP-date) and the value rides along on
  `ProviderError.RetryAfter` for logs, but priority routing has no wait to honor
  it — the endpoint is demoted instead of being parked.

## Alerting

The gateway exports Prometheus metrics that expose fallback-chain health.
Operators should alert on these conditions rather than waiting for users to
report degraded output.

### Fallback amplification (chain exhaustion)

**Metric:** `airouter_degraded_fallbacks_total` (counter, unlabelled) and
`airouter_degraded_fallbacks_total_by_type{type}` (stale vs unavailable)

**Alert:** sustained rate > 0.1/s over 5m

```promql
rate(airouter_degraded_fallbacks_total[5m]) > 0.1
```

A degraded fallback is emitted only for an exit with nothing left to cycle: an
empty chain, a vision request the chain cannot satisfy, a per-attempt timeout
that could not be granted (the walk's window no longer holds the 30s minimum,
so no legal attempt was left), a stale response served in place of a failure,
or a walk that spent every cycling window it is allowed (`cycleLimit`: two
interruption windows, or half the chain at the 30s per-attempt floor, whichever
is larger — that one is labelled `cycle-exhausted`). It no longer fires for an
exhausted chain — that case
cycles instead (see "A request hangs instead of answering" above), because a
degraded 200 is invisible to a client that retries. A sustained rate therefore
means the profile has no configured endpoints at all, that every vision-capable
endpoint has been marked non-vision, or that a chain has been dead past the
cycle ceiling for longer than the alert window. Investigate as a
capacity/config problem, not as transient upstream noise.

**Runbook:**
1. `GET /v1/airouter/state` — the error count and last error per endpoint.
   A count climbing steadily means that endpoint is failing repeatedly.
2. Verify the upstream is actually healthy (the provider's status page, or a
   manual `curl` to the endpoint) before touching gateway state.
3. If the upstream is healthy but still erroring, look at
   `airouter_endpoint_errors_total` and `airouter_failures_total{status}` for
   the status codes driving it, and at
   `airouter_failovers_total_by_reason{reason}` for *why* the chain advanced.
4. If the upstream is genuinely down, either wait for recovery or add
   alternative endpoints to the chain in `config.yaml` (then `POST /admin/config`).
5. Clearing error counts (`DELETE /admin/cooldowns`) only re-ranks the chain; it
   does not fix an upstream that is down.

### Upstream saturation (gateway-wide backpressure)

**Metric:** `airouter_upstream_saturated_total` (counter, unlabelled)

**Alert:** rate > 0.5/s over 2m

```promql
rate(airouter_upstream_saturated_total[2m]) > 0.5
```

The gateway limits concurrent upstream requests per provider. When the
semaphore is full, new attempts wait (up to `max_interruption`) or the
request degrades. This alert fires when the gateway itself is the bottleneck
because a provider's capacity is fully consumed.

**Runbook:**
1. Check `GET /v1/airouter/state` for that provider — saturation is a
   gateway-wide concurrency limit (`preferences.max_upstream_concurrency`), not a
   per-endpoint fault, and it never demotes an endpoint.
2. Increase the provider's concurrency ceiling in `config.yaml` (field
   `max_concurrency` under the provider) or add another key/endpoint.
3. If the provider is a free tier with a hard quota, consider lowering
   `max_interruption` so the gateway fails over faster instead of queueing.
   The value is honored exactly as configured: it ends one attempt, the
   walk moves to the next model, and the client never sees the deadline.

### Requests held open on a dead chain

The per-session retry budget is gone: it degraded a session after N requests and
the degraded completion made the client retry forever. What replaced it is
visible in the walk itself, not in a dedicated counter.

**Signal:** a client that never receives a first token while
`airouter_failovers_total_by_reason{reason}` keeps climbing, plus
`airouter_endpoint_errors_total` rising in steps.

**Runbook:**
1. `GET /v1/airouter/state` — which endpoints are demoted and why. A chain
   whose every member is demoted is cycling with no working model behind it.
2. Verify the upstreams directly before touching gateway state; a demotion is
   cleared by the next success on that endpoint.
3. If one provider is refusing every key (401/403 across its keys), fix the
   credentials — the walk already rotates through that provider's keys.
4. `DELETE /admin/cooldowns` re-ranks the chain but does not fix a dead
   upstream.

### Fallback chain length (capacity planning)

**Metric:** `airouter_fallback_chain_length` (counter, per `model` — the number
of attempts made per request, i.e. the amplification factor)

**Alert:** any model with chain length = 1

```promql
airouter_fallback_chain_length == 1
```

A chain of length 1 has no failover. A single endpoint failure degrades
every request immediately. This is a configuration issue, not a runtime
failure, but it should be visible in dashboards.

### Recovery procedure for a degraded model

1. **Identify the model:** the alert labels include `model`.
2. **Check chain state:** `curl -H "Authorization: Bearer $KEY" http://gateway/v1/airouter/state | jq`
   - Each entry is one endpoint: `model_key`, `error_count`, `status_code`,
     `last_error`. There is no expiry and no circuit state to read — a high
     `error_count` with a rising trend is the whole signal.
3. **Test the upstream directly:** `curl -H "Authorization: Bearer $UPSTREAM_KEY" <endpoint_url>/chat/completions -d '{"model":"...","messages":[{"role":"user","content":"ping"}]}'`
   - If the upstream responds 200, the error count is stale (the failure was
     transient and no success has reached that endpoint since). Clear it once:
     `curl -X DELETE -H "Authorization: Bearer $KEY" 'http://gateway/admin/cooldowns?model=<provider>:<model>'`
     — the next successful response would have cleared it anyway.
   - If the upstream is down, wait for the provider to recover or add
     alternate endpoints.
4. **Verify:** send a test request to the gateway's `/v1/chat/completions` or
   `/v1/responses` with the affected model. The response should contain real
   content (not the degraded notice) and the stats event/headers should show
   normal TTFT.
5. **If no upstream is available:** add new endpoints to `config.yaml` under
   the model's chain and `POST /admin/config` to reload.
## Memory floor (measured) — <10 MB target unachievable

Steady-state process RSS after `debug.FreeOSMemory()` at startup is ~26 MB on
this host (VmHWM during startup ~53 MB with a 14 MB / 3836-tick journal):
~12 MB anonymous (live Go heap arenas, goroutine stacks, runtime, plus the
7-day attempt ring) plus ~14 MB file-backed (the Go binary's text segment and
OS shared libs). Substantiated by `/proc/<pid>/smaps_rollup` and heap profiles:

- File-backed (immutable): ~14 MB resident, of which the bulk is the Go binary's
  `r-xp` text segment + `r--p` rodata + `rw-p` data, and the rest OS shared
  libs (libc/ld-linux). This exceeds a 10 MB target on its own, so <10 MB RSS
  is impossible on this platform without a smaller binary.
- Anonymous heap (live, after GC + FreeOSMemory): the retained 7-day attempt
  ring restored from `dashboard-journal.jsonl` (3836 ticks × ~5 endpoints).
  Restore STREAMS the journal line-by-line into ring slots instead of first
  decoding every line into a `map[int64]journalLine`, so startup peak heap no
  longer holds a second full copy of the journal (VmHWM measured 64 MB -> 53
  MB). Per-row latency histograms are stored as `[12]uint32` counts (on-disk
  journal stays `[]int64`), halving the inline hist array; a single minute's
  bucket count cannot overflow uint32. The ring itself is retained for the
  7-day dashboard and is pinned by the `dashboardRingLen == 7*24*60+1`
  invariant.
- Journal prune (`-prune-stats` / startup) is a two-pass bounded-memory
  rewrite: pass 1 streams in-window lines into a spill file and keeps only the
  last byte offset per minute (last-wins, O(window) index, no full-journal map);
  pass 2 writes kept minutes in order to a temp file and renames it. A write/IO
  error aborts without replacing the original. On a 100 MB / 3836-tick
  synthetic journal this removed the full retained-line map copy (peak RSS
  dominated by process baseline, not journal size) while preserving prune
  semantics.
- SQLite page cache: reduced from 16 MB to 2 MB via `cache_size(-2048)` PRAGMA;
  mmap reduced to 4 MB via `mmap_size(4194304)`.
- Go runtime: goroutine stacks, GC, mspan/mcache, buckhash ~6 MB live.
- Tor proxies run as separate subprocesses (~66 MB each × 4) and are NOT part
  of this process's RSS.

**The <10 MB RSS target is unachievable on this platform.** The ~14 MB
file-backed RSS alone (Go binary + OS shared libraries) exceeds the target; the
total steady-state RSS of ~26 MB (~53 MB startup peak with a large journal) is
the measured floor.

Applied optimizations (SQLite `cache_size(-2048)` / `mmap_size(4194304)`,
`debug.FreeOSMemory()` at startup, `internString()` deduplication, compacting
restored ring ticks, streaming journal restore without a duplicate decoded
map, and `uint32` ring hist buckets) reduced steady RSS from ~55–67 MB to
~26 MB and large-journal startup VmHWM from ~68 MB to ~53 MB. Further reduction
toward <10 MB would require removing core features (dashboard telemetry,
cooldown storage, metrics) or statically re-linking a minimal Go binary, which
is outside the scope of this task.
