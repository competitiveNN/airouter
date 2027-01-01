# airouter

An OpenAI-compatible gateway that exposes four logical models — `smart`,
`work`, `fast`, `large` — over any number of upstream providers, and
speaks both the Chat Completions and the Responses API.

Each logical model is a **fallback chain**: a list of provider/model
endpoints ranked by live priority score, so the walk always reaches for the
best-scoring one that is still available. The gateway is built to be
invisible to the client, so:

- **Sessions are sticky.** The same session is always routed to the same
  model.
- **Errors are absorbed, not returned.** A 429, 5xx, or mid-stream
  failure moves the session to the next endpoint in the chain and
  continues. The client sees a slight delay, never an error.
- **Errors demote, they do not park.** Every endpoint carries a live
  priority score (`intelligence * tps * successes / (successes +
  failures)`, host-penalized); a failure lowers the endpoint's success
  rate, the next-best endpoint is picked instead, and successes lift the
  rate back. No endpoint is ever taken out of rotation for minutes or
  days, so there is nothing to wait out.
- **Failures are caught mid-stream too.** If the upstream dies after the
  first chunk, the gateway rewinds and resumes on the next endpoint, so
  the client receives one coherent stream.
- **The fallback walk is bounded.** Attempts are capped
  (`chainLen*3 + 1`) *and* a wall-clock budget (60s for a normal request,
  more for a large context) bounds elapsed time, because a hanging
  attempt costs far more than a fast 429. The same bound applies to the
  cumulative dead time: the walk stops once the client has been waiting
  two interruption windows without a token.
- **The gateway's own deadlines are never shorter than 30s.** A slow-but-healthy
  provider is never killed early by a default the gateway picked, and the
  client never sees a raw "context deadline exceeded": a timeout is reported
  as "upstream request timed out". An explicit provider ceiling
  (`max_interruption`, a provider's own `timeout`) is honored exactly as
  configured — it ends one attempt internally and the walk falls back.
- **The fallback walk is bounded twice** — see below. Between retryable
  attempts the walk may pause for a short jittered backoff (250 ms,
  doubled on a 429) that is clamped to the budget actually left, so
  nothing can spin forever. When one chain pass ends with nothing, the
  walk starts another pass of the same chain, up to two interruption
  windows, and stops there: the surface answers a **visible failure**
  (503 + `Retry-After: 5` + `X-Airouter-Degraded: cycle-exhausted`, an
  OpenAI-shaped error body; a stream gets an SSE `error` event then the
  one `[DONE]`, Responses gets `response.failed`, WebSocket gets an
  `error` frame). An empty 200 is invisible — it looks like success to a
  client, which then retries forever. A session that already produced
  content earlier keeps serving its stale response with
  `X-Airouter-Degraded: stale` instead.

## API surface

| Endpoint | What it is |
|---|---|
| `POST /v1/chat/completions` | OpenAI Chat Completions (streaming and non-streaming) |
| `POST /v1/responses` | OpenAI Responses API, translated to the upstream's shape |
| `POST /v1/responses/ws` | Responses API over WebSocket (one turn per socket) |
| `GET /v1/models` | The four logical models; `max_context_tokens` advertises the **smallest** context window in the chain, so a client never plans for more input than every backend the profile might fall back to can accept |
| `GET /health`, `GET /metrics` | Liveness; Prometheus metrics (authenticated) |
| `GET /v1/airouter/state` | Snapshot of every endpoint's recorded error count and last error (`{"endpoints": [...], "count": n}`) |
| `GET /chat` | Web chat UI (open-webui substitute), authenticated like `/admin` |
| `POST /chat/completions`, `POST /chat/responses` | The chat UI's proxy: forwards to any remote OpenAI-compatible endpoint named in the request's `endpoint` object, and reports context tokens, TTFT, prefill t/s and decode t/s (as `X-Chat-*` headers, or `airouter.stats` SSE events while streaming: live cumulative updates plus a final total) |
| `POST /chat/models` | The chat UI's roster fetch: proxies `GET <endpoint.url>/models` so the model dropdown is populated from what the endpoint actually serves |
| `/admin/*` | Authenticated: config (GET/POST), sessions, endpoint error state (`/admin/cooldowns`, also DELETE), providers, and an HTML dashboard at `/admin/` |

### Protocol-aware routing

Which upstream shape answers is a per-**endpoint** property, not a
per-provider one: a provider's catalog can be mixed, measured live —
opencode's `muse-spark-1.{2,3}-contributor-free` answer
`400 ModelProtocolUnsupported` on `/chat/completions` while answering
`200` on `/responses`, and `big-pickle` is the other way round. An
endpoint may therefore declare `protocol: responses` (absence means
Chat Completions). When an upstream refuses the shape the gateway is
speaking, the router flips to the other protocol and retries the *same*
endpoint — once per endpoint per request — so a missing field costs one
round trip, not a failed request.

### Capability-aware routing

Every concrete endpoint carries a `vision:` boolean from the source
model's capabilities. Image requests are routed only to vision-capable
endpoints, and an endpoint that rejects an image at runtime is learned
as text-only for subsequent vision requests (runtime-only, not
persisted).

## Web chat

`GET /chat` (authenticated like `/admin`, so open it as
`/chat?api_key=...`) is a built-in chat UI — a substitute for
open-webui. It speaks both the Chat Completions and Responses APIs
(selectable per chat), defaults to the gateway itself (smart / work /
fast / large), and shows per-response stats: context size,
time-to-first-token, prefill t/s and decode t/s, measured by the
proxy from the upstream stream. Any number of remote OpenAI-compatible
endpoints can be added in the "API endpoints" panel (base URL + key);
each endpoint's model list is fetched live from its `/models` path
(a "Fetch models" button in the panel re-reads it), so it is never
configured by hand. Chats, endpoints and UI state persist in the
browser's localStorage, and the sidebar's "Delete all" button wipes
every past chat.

## Running it

```sh
make build             # ./airouter (builds from src/)
make airouter-proxy    # ./airouter-proxy, the standalone per-provider proxy
./airouter -config config.yaml -port 8080 -api-key "$AIROUTER_API_KEY"
```

`make` with no target builds `airouter` and `airouter-proxy`. `make commandcode-proxy`
compiles the same package with the `commandcode_proxy` build tag if you still need
the standalone Command Code shim; `make airouter-proxy` compiles with the
`airouter_proxy` tag and serves every configured provider as prefixed model ids
(opencode1/<model>, opencode2/<model>, ...) on one OpenAI-compatible endpoint.

| Flag | Default | What it does |
|---|---|---|
| `-config` | `config.yaml` | Config path; `cooldowns.db` (SQLite: endpoint error counts, observed t/s, sticky sessions) is read/written next to it |
| `-port` | `8080` | Listen port |
| `-api-key` | — | Bearer token clients present. Also read from `GATEWAY_API_KEY`. Required unless `-allow-no-auth` |
| `-allow-no-auth` | `false` | Run unauthenticated (insecure: every endpoint, admin included) |
| `-warmup` | `false` | Fire test requests at each provider on startup |
| `-tool-calls` | `false` | The one switch for all tool-call handling: synthesized tool-call events, model patches that rescue a call a model traps inside its thinking block, and the leaked-markup scrubber. Off forwards the upstream verbatim (bar `tool_calls[].index`) |

The Command Code endpoint exists because `api.commandcode.ai` is not an
OpenAI-compatible surface. It is the built-in replacement for the separate
`commandcode-proxy` process: clients POST normal Chat Completions bodies and
name any Command Code model id, and the shim translates to `/v1/generate`
and back. It uses the same gateway key and shares the state database, so an
attempt that failed against one key is ranked the same way on both surfaces.

To serve that surface on its own listener, set `api_port` on the provider in
the config (config.yaml and config.example.yaml already do this for
`commandcode` with `api_port: 3050`):

```yaml
providers:
  commandcode:
    url: https://api.commandcode.ai
    api_key_env: COMMANDCODE_API_KEY
    api_port: 3050
```

Stop the external `commandcode-proxy` process before starting the gateway if
you run both; the two would fight over port 3050.

Provider credentials come from the environment, named by `api_key_env`
in the config — secrets are never written into the config file.

Validate a config before restarting onto it:

```sh
python3 scripts/validate-config.py config.yaml
```

The config hot-reloads: a file watcher picks up every change within 3s
(`POST /admin/config` does the same), atomically, so an in-flight
request never observes a mix of old and new config. Sticky sessions,
observed tokens-per-second and persisted error counts survive a reload.

## systemd services

Two user units ship in `systemd/`. They assume the checkout lives at
`~/dev/airouter` (the units use `%h`), the binary is built
(`cd src && go build -o ../airouter .`), and a `.envrc` sits next to it holding the
provider keys as `export KEY=value` lines (direnv format; gitignored).

```sh
# one-time: install the units into the user manager
mkdir -p ~/.config/systemd/user
ln -s ~/dev/airouter/systemd/airouter.service ~/.config/systemd/user/
ln -s ~/dev/airouter/systemd/airouter-model-sync.{service,timer} ~/.config/systemd/user/
systemctl --user daemon-reload

systemctl --user enable --now airouter.service           # the gateway
systemctl --user enable --now airouter-model-sync.timer  # nightly config refresh
```

`airouter.service` runs the daemon via `scripts/run-airouter.sh`, which
sources `.envrc` and `exec`s the binary so systemd supervises the real
PID. `airouter-model-sync.timer` fires `airouter-model-sync.service`
daily at 06:00 (±15 min, `Persistent=true`), refreshing the free-model
list and rewriting `config.yaml` — which the daemon then hot-reloads.
Run the sync by hand with `bash scripts/sync-models.sh`.

**Why not systemd's `EnvironmentFile=`:** it is not a shell parser. It
silently ignores the `export KEY=value` form direnv writes and resolves
no intra-file references (e.g. `CLOUDFLARE_API_TOKEN=$CF_API_KEY`).
Verified against systemd 252: pointing `EnvironmentFile=` at `.envrc`
imports zero variables, with no warning. Sourcing it through bash is
the one approach that works, and `scripts/export-envrc.sh` imports the
allowlisted key names into the systemd user manager for interactive
`systemctl --user` use.

The sync unit is deliberately a good citizen: `Type=oneshot`,
`TimeoutStartSec=30min`, `Nice=10`, `IOSchedulingClass=idle`, because
it issues a few dozen API calls and rewrites caches while the daemon
serves. It reads `cooldowns.db` while the daemon may be writing it —
safe by construction: SQLite in WAL mode gives a reader a consistent
committed snapshot, so the sync sees either the state before a write or
the state after it, never a half-written row.

## Configuration

Top-level keys are `providers` and `models`; everything else is optional
tuning under `preferences`.

### `providers`

```yaml
providers:
  openrouter:
    url: https://openrouter.ai/api/v1
    api_key_env: OPENROUTER_API_KEY
    headers:            # optional, sent verbatim upstream
      X-Custom: value
```

A provider named `opencode`, `opencode-go` or `opencode-zen` is treated
as an OpenCode gateway and gets client-attribution headers
(`X-Session-ID`, a versioned `User-Agent`) automatically, without which
the upstream rejects free-tier models from non-OpenCode clients.

Those headers are not the whole gate. The free tier also fingerprints the
**client's TLS handshake**: the official CLI's own request, replayed byte
for byte with its own headers, is refused with `429 FreeUsageLimitError`
from Go's `crypto/tls`, from `curl`, and from browser TLS profiles
(Chrome, Safari, Firefox, Edge) alike, while the official client gets
`200` from the same address in the same minute. OpenCode providers
therefore dial through a transport that presents the official client's
ClientHello (see `opencode_tls.go`); every other provider keeps the
standard library's TLS stack. The fingerprint is pinned by
`opencode_tls_test.go`, so a drift there shows up as a failing test
rather than as a live empty completion.

`auth_style` selects how the key is presented upstream. `bearer` (the
default) sends `Authorization: Bearer <key>`; `raw` sends the key alone in
Authorization; `x-api-key` sends it in an `x-api-key:` header with no
Authorization at all. The Kilo Code gateway (`api.kilo.ai`) is the one
upstream that needs `x-api-key`: measured live on 2026-12-12, it answers
ANY Authorization header (bare, Bearer, even empty) with
`401 {"error":"invalid_token","success":false}` and serves the identical
request with the token in `x-api-key` (free models need no credential at
all), so a live key reads as a dead one. Leave it unset and the style is
inferred from the provider URL, so a Kilo gateway host gets `x-api-key`
even under a custom provider name; set it explicitly to pin the
behaviour. An unknown value is rejected at config load instead of
silently falling back to `bearer`.

### `models`

```yaml
models:
  smart:
    chain:
      - provider: openrouter
        model: anthropic/claude-sonnet-4.5
        vision: true            # capability-aware routing
        intelligence: 52.3      # first factor of the live priority score
        context_length: 200000  # surfaced via /v1/models
        protocol: responses     # optional; absent means chat/completions
      - provider: openai
        model: gpt-5
```

The chain is a fallback list. `smart` should hold the most intelligent
model available, `work` the coding workhorse, `fast` something small
for quick or verbose-but-simple work, and `large` something with a very
large context window for big inputs and context compression.

Chains are not walked top-down: before every selection the chain is
ranked by live priority score (`intelligence * tps * successes /
(successes + failures)`, host-penalized), and the best-scoring untouched
endpoint is taken. The
stable sort keeps configured order for equal scores, so a chain written
best-first behaves best-first. A brand-new session's first pick is
jittered across the top `top_k_jitter` entries (below).

The shipped `config.yaml` is generated, not hand-maintained — see
[Model sync](#model-sync).

### `preferences`

| Key | Default | What it does |
|---|---|---|
| `newest_first_on_tie` | `true` | Breaks intelligence-score ties in favour of the newer model. `false` keeps the provider's enumeration order. |
| `top_k_jitter` | `3` | Width of the elite tier a brand-new session's FIRST pick is drawn from. Range `[1, 16]`, clamped. `1` is strictly best-first and deterministic. |
| `default_max_tokens` | unset | Overrides the request `max_tokens` when the client does not send one. |
| `max_label_cardinality` | `512` | How many distinct label values each `/metrics` map may hold. Range `[16, 65536]`; out-of-range values are **rejected**, not clamped. See below. |
| `max_upstream_concurrency` | `128` | How many upstream attempts may run at once (alias: `max_concurrent_upstreams`). Explicit `0` disables the cap. |

Every default in the table is the value used when the key is absent. Some
keys are pointers so a written value stays distinguishable from an omitted
one: `top_k_jitter: 1` means "best-first", where omitting the key uses the
default of 3.

Routing itself is not tunable beyond `top_k_jitter`: the score is
`intelligence * tps * successes / (successes + failures)`, and failures
only ever demote an endpoint. There is no cooldown duration, no per-status escalation ladder,
no jitter fraction and no circuit threshold to set.

### `max_label_cardinality`

Endpoint and model labels come from the config, and the config is not fixed for
the process lifetime: `POST /admin/config` accepts a new one and the file
watcher hot-reloads every 3s. Without a bound, a config churn loop — or a model
sync that keeps introducing new model ids — grows the metrics registry until the
gateway is OOM-killed. A metrics endpoint that can be used to kill the process
is a self-inflicted DoS.

So every label map is capped, and the cap is applied at startup *and* on every
reload, so changing it does not need a restart.

Once the cap is reached:

- **`airouter_endpoint_attempt_*`** (the per-endpoint attempt telemetry)
  *recycles*: a new endpoint displaces the least-recently-admitted one and rolls
  its attempt count, failure count and latency sum into an `__overflow__` bucket.
  Recycling rather than first-come admission is the point — otherwise a burst of
  labels from a config that is no longer live holds its slots forever and a
  genuinely hot endpoint is collapsed for the rest of the process's life.
- **The other maps** *collapse*: an unknown label is counted directly against
  `__overflow__` without taking a slot.

Two counters make this visible rather than silent:

- `airouter_metrics_label_evictions_total` — a real series was displaced. A
  steady climb means the cap is too small for the deployment.
- `airouter_metrics_label_overflow_total` — an observation was folded into the
  bucket. Should be `0` in a healthy deployment.

`__overflow__` keeps each series' own label name (`status="__overflow__"`,
`model="__overflow__"`, `endpoint="__overflow__"`) so collapsing never changes
the label schema of healthy series.

**The overflow bucket is not a histogram.** Eviction can roll a victim's attempt
count and latency sum into `__overflow__`, but not its per-latency-band counts:
once the endpoint is gone, "the 0.25s band held 40 observations from a label we
evicted" is not representable. So `__overflow__` publishes no
`airouter_endpoint_attempt_duration_seconds_*` series at all, and its totals
appear instead as two gauges:

```text
airouter_evicted_attempts_latency_seconds_sum{endpoint="__overflow__"}    0.095540
airouter_evicted_attempts_latency_seconds_count{endpoint="__overflow__"}  84
```

Both are emitted for every endpoint label (zero for live ones), so the series
neither appears and disappears as the cap is crossed nor needs a special case in
a "total minus live" query. Do not pass them to `histogram_quantile` — the
distribution genuinely does not exist, only the count and the sum. Mean latency
of evicted attempts is `sum / count` by hand.

They are gauges rather than counters because an eviction *adds* to them, and a
`rate()` over a series that can decrease is worse than no series. Read them as
totals since process start.

`docs/RUNBOOK.md` ("Label cardinality is bounded") covers what to watch.
One bug a green test suite did not catch: an `__overflow__` bucket that was
being exported as a histogram whose finite buckets were all `0` while its own
`_sum` said every observation was nearly instant. It parsed, declared
`histogram`, and made every dashboard look healthy.

## Model sync

`config.yaml` is the output of a nightly pipeline, not a hand-edited
file. `scripts/sync-models.sh` (the timer's unit) runs:

1. **Fetch** — `src/fetch_free_models/fetch-free-models.py --json --probe-auto --refresh-nim-specs`
   pulls the free
   model listings from every provider (NVIDIA NIM, Kilocode, OpenCode,
   Google AI Studio, CommandCode), enriches each candidate
   with an intelligence score (Artificial Analysis index, or a normalized
   arena.ai code-leaderboard ELO when AA has none), and **proves every
   candidate with a real 1-token completion** — a listing is not evidence
   a model is callable. It also probes the chain terminator
   (opencode `big-pickle`, the last entry of the `work` profile) and records a
   live/dead verdict per router, prunes models the providers no longer
   list. For NVIDIA NIM it reads each model's context length off its
   dedicated page on the NVIDIA NIM website (`build.nvidia.com/<org>/<model>`,
   the "Context Length" specification) — the NIM listing publishes one for
   only a few models, so the rest used to keep a hard-coded family table that
   understated most of the fleet. The pages are read as the Markdown the site
   publishes for them (`models.md`, then one page per model), not through the
   JSON API behind them: that API throttled and 404'd on spellings it had
   served before. First-seen dates are committed in
   `first-seen-cache.json`, so they survive a fresh clone.
2. **Regenerate** — `src/regenerate_config.py --write` rewrites the
   `models:` section deterministically (same input, same output, ~0.1s,
   no agent, no commits): profile membership (smart ≥ 15 and unbounded
   above, work ≥ 10 and ≤ 40 — anything smarter belongs to `smart`
   exclusively; the Nemotron Ultra/Super ids and
   `gemini-flash-lite-latest` belong to `large` exclusively; fast < 10,
   large ≥ 500k context),
   best-first ordering, the NVIDIA three-key and CommandCode two-key
   expansions, and the auto-fallback terminator chosen on the probe
   verdict — never on a count, because counts are not a health signal.
3. **Verify** — `validate-config.py`, then `scripts/check-rules.py`,
   which enforces the distribution rules against the fetched list. Any
   failure restores the previous `config.yaml` and fails the sync.

The daemon hot-reloads the result within 3s, so a sync needs no restart.
`SKIP_AUTO_PROBE=1` makes the fetcher touch no network (offline /
fixture runs).

## Error-driven priority ranking

There are no cooldowns and no circuit breakers. Every endpoint carries a live
priority score, recomputed before each selection:

```text
score = intelligence * tps * (successes / (successes + failures)) * hostPenalty * priorityModifier
```

`tps` is the endpoint's observed tokens-per-second (default 20 when it has never
been measured, so a fresh endpoint does not score zero); `hostPenalty` is a
factor below 1 while the endpoint's whole upstream host is penalized — a host
that answered with no HTTP response at all, e.g. a dial/TLS failure, when every
sibling key would otherwise burn its own attempt timeout. `priorityModifier`
is the provider's static `priority_modifier` (see `providers:` in
`config.yaml`): set by the operator, never decaying, below 1 to demote a
provider under its equal-intelligence peers or above 1 to promote one — the
live success rate and host penalty still multiply on top of it, so a promoted
provider that starts failing still sinks. On top of all the multiplicative
factors, one more standing term can be pinned per ENDPOINT: `priority_boost`
(`models.<profile>.chain[].priority_boost` in `config.yaml`) is a fixed
number ADDED to the score, always — positive promotes the endpoint, negative
demotes it, 0/omitted is neutral, range [-1000, 1000]. The dashboard's
Inflight & Chains page edits it per chain row via `POST`/`DELETE
/admin/priority`, which persists it into `config.yaml` and hot-reloads.

The chain is sorted by score with a stable sort, so equal scores keep configured
order. A failure (`RecordError` / `RecordErrorFromError`) records one failure
event and a success (`RecordSuccess`) records one success event; the score's
factor is the RATE between the two inside a 24h rolling window, so failures only
ever lower it and successes lift it back as they outnumber the failures they are
compared against. A success also clears the host penalty. `PenalizeHost` demotes
every endpoint on a host that produced no HTTP response.

The state that lives in `cooldowns.db` is both sides of that rate (the success
and failure events with their timestamps), the observed t/s, and the sticky
sessions. The file is opened in WAL mode with `synchronous=NORMAL`, one
connection, and row-scoped upserts inside a single transaction, so a burst of
failures updates only the affected rows instead of rewriting a JSON file. A legacy
`cooldowns.json`/`cooldowns.priority.json` is imported once and renamed to
`*.migrated`. A row is kept while its `ErrorCount` is non-zero, regardless of the
legacy `expiry` column, which is no longer written; the legacy `circuits` table is
decoded only so an older database still loads.

What still reads the HTTP status code is not a backoff schedule:

- a `ModelProtocolUnsupported` refusal flips the gateway to the other wire shape
  and retries the *same* endpoint, because the refusal is about the protocol, not
  the model's health;
- it feeds the failover reason breakdown
  (`airouter_failovers_total_by_reason{reason}`, including `quota`);
- 400/401/403/404 (except the protocol and quota refusals) advance the chain at
  most once, after which the gateway answers HTTP 200 with a short assistant
  message instead of forwarding the client's error.

Inspect and reset the ranking state:

```sh
# every endpoint's recorded error count and last error
curl -H "Authorization: Bearer $KEY" http://127.0.0.1:9090/admin/cooldowns | jq
# clear one endpoint (404 when it has no recorded error)
curl -X DELETE -H "Authorization: Bearer $KEY" \
  'http://127.0.0.1:9090/admin/cooldowns?model=opencode:muse-spark-1.2-contributor-free'
# clear everything (every endpoint back to full rank at once)
curl -X DELETE -H "Authorization: Bearer $KEY" http://127.0.0.1:9090/admin/cooldowns
```

Use the admin endpoint, not a hand edit, while the daemon is running: the router
holds the authoritative copy in memory and rewrites changed rows from it on the
next flush, so an edit made while it runs is reverted within seconds.

### The chain card

The dashboard's **Chains** section (`/admin/dashboard`) shows one unified
vertical list per profile. Every entry is one member of that profile's fallback
chain, in the order the router ranks it — descending live score, configured
order breaking ties — with a 1-based `rank`, the score itself and the
breakdown of every sub-value behind it:

| Sub-value | What it is |
|---|---|
| `intelligence` | The model's quality index, and whether it is known at all. An endpoint without one scores zero and ranks last, but stays in the chain. |
| `tps` | Observed tokens per second, and the effective value the score used (`defaultTPS` = 20 for an endpoint that was never measured). |
| `success_count` / `error_count` / `success_ratio` | The successes and failures inside the 24h rolling window, and the rate the score is multiplied by. A floored ratio keeps a never-succeeded endpoint above zero. |
| `host_penalty` | The multiplier applied while the endpoint's upstream host answered with no HTTP response at all (1 when the host is healthy). |
| `priority_modifier` | The provider's static, operator-set multiplier (`providers.<name>.priority_modifier`, 1 when unset): below 1 demotes, above 1 promotes. Published separately from `host_penalty` so a standing preference never reads as a live penalty. |
| `priority_boost` | The endpoint's fixed, operator-set offset (`priority_boost` on the chain entry, 0 when unset): ADDED to the score on top of every dynamic factor, always. Editable per row on the Inflight & Chains page via `/admin/priority`. |
| `base` | `intelligence × effective tps`, the score before the success rate and the penalty. |

The numbers are the selector's arithmetic, not a second opinion about it: the
card reads them from the same `endpointScoreBreakdown` the ranking is computed
from, so an operator can reproduce the ranking from the card and see WHICH
factor demoted an endpoint. The payload behind the page carries the same
fields (`chains[].endpoints[].priority`).

## Observability

`GET /metrics` (Prometheus text format) and `GET /health`. Both metrics and
the operational snapshot require the same bearer token as the API — an
unauthenticated scrape would leak which providers are configured and how
they are behaving. Use `/health` for liveness; `GET /v1/airouter/state`
requires the token and answers "which endpoints are erroring right now": one
JSON entry per endpoint with its error count, status code and last error.

## Repository layout

| Path | What it is |
|---|---|
| `main.go` | Bootstrap, flag parsing, route table, config watcher |
| `api.go` | Chat Completions surface, admin, health, metrics |
| `responses*.go` | The Responses API surface (`/v1/responses`, streaming, WebSocket) and the translation layer from the Chat Completions request shape |
| `router.go` | Chain construction, session stickiness, endpoint error state |
| `priority.go` | The priority score, chain ranking and top-K jitter |
| `proxy.go` | Upstream request/stream handling, SSE framing, mid-stream failover, OpenCode attribution |
| `metrics.go` | Metric registry, cardinality bounding, exposition |
| `config.go` | Config schema, defaults, validation |
| `src/fetch_free_models/fetch-free-models.py` | Fetches, enriches and probes the free-model list |
| `src/regenerate_config.py` | Deterministic `config.yaml` generation from the fetched list |
| `src/fetch_free_models/model_utils.py`, `src/model-tester.py` | Shared model utilities, ad-hoc model testing |
| `systemd/` | User units: the daemon and the model-sync service + timer |
| `scripts/` | Config validation, rules checker, mutation harness, sync, gates |
| `docs/RUNBOOK.md` | Operational runbook: metrics, endpoint error state, failure modes |

## Handing off unpushed commits

`scripts/export-unpushed.sh` carries the commits `origin/master` does not
have out as a git bundle and a patch (generated, not committed —
committing them is self-referential), with instructions in
`dist/README.md`. The unpushed set moves — it was 37 commits one round
and 0 the next, with no edit to the commits — so never read a count from
a document; ask git (`git rev-list --count origin/master..HEAD`) or run
the gates:

```sh
./scripts/dist-freshness-check.sh --verbose   # are the artifacts current w.r.t. HEAD?
./scripts/recovery-check.sh                   # do they actually recover the tree?
```

**Do not embed a token in a remote URL to push.** `.git/config` is
plaintext, and the token then appears in every `git remote -v` and in the
process table of every push. Use a credential helper, or let git prompt.

## Development

```sh
bash scripts/gate.sh                # FAST gate: the critical path, <30s (default)
bash scripts/gate.sh full           # FULL gate: every stage, ~25min; run it when breakage is expected
(cd src && go test -race -count=1 ./...)  # the Go suite; run it before committing
(cd src && gofmt -l .)               # must print nothing
(cd src && go vet ./...)
bash scripts/smoke_dashboard.sh     # the dashboard against the real binary
python3 scripts/run-config-tests.py # config suites; asserts a collection floor
python3 scripts/mutation-check.py   # plants defects, proves the suites go red
python3 scripts/validate-config.py config.yaml
bash scripts/secret-scan.sh         # manual: scans local .git/config too, so it is not a gate stage
```

**Two gate profiles.** `scripts/gate.sh` runs the FAST profile by default:
build, vet, gofmt, a curated Go subset covering the core contracts (no-500
fallback, SSE ordering, routing score, cycle exhaustion, session stickiness,
top-K jitter), the shell lints, the config rules check, the suite-size check
and the gate's own integrity suite. It finishes in a few seconds, which is
what makes it usable between every edit.

`scripts/gate.sh full` runs everything: both complete Go suites (`-count=1`
and `-race`), the chaos load test, the OpenCode routing self-test, the smoke
tests, every tree-writing stage (doc-verify, mutation-check, recovery-check,
config pytest, sse-negative-check) and the live OpenCode routing check. Run
it when breakage is expected, before committing, and whenever the fast
profile's scope is not enough.

Nothing is dropped silently: a fast run prints the number of stages it
deferred to the full profile and names them, and the stage-accounting guard
still reconciles every registered stage in both profiles.

`scripts/sse-negative-check.sh` mutates the SSE ordering logic and asserts
the tests fail, then restores it — a guard that passes both ways guards
nothing.

`scripts/smoke_dashboard.sh` boots the gateway against a fake upstream and
asserts the dashboard reflects real traffic. It is the only check of the
wiring: the route registration in main.go, token recording reaching all four
response paths, the attempt ring ticking, and a 429 becoming both an error-count
entry and a failure-leaderboard row. Its `work` chain leads with a
deliberately broken endpoint so the fallback path is exercised — a chain of
healthy endpoints alone would let the failure leaderboard and the
"operational N/M" panel stay dead code both green.

CI (`.github/workflows/ci.yml`) runs the Go suite, the config suites
and the mutation harness, and an end-to-end `sse-contract` job that
boots the gateway against a fake SSE upstream and asserts on the
captured bytes — the framing contract (exactly one `data: [DONE]`, no
upstream comment lines leaking) is invisible to every unit test because
a violation still returns HTTP 200.

Fuzzing (the binary must be built somewhere writable, and `-test.fuzz`
needs both a matching `-test.run` and a cache directory):

```sh
(cd src && go test -c -o /tmp/fuzz/fuzz.bin .) && cd /tmp/fuzz &&
  ./fuzz.bin -test.run '^FuzzExpositionRoundTrip$' -test.fuzz '^FuzzExpositionRoundTrip$' \
             -test.fuzzcachedir /tmp/fuzz/cache -test.fuzztime 60s
```
