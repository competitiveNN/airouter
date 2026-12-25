# Free-tier / free-quota provider catalog (airouter)

Date: 2026-12-25. Source consulted: [OmniRoute FREE_TIERS.md v3.8.57](https://github.com/cheaper-inference/OmniRoute/blob/release/v3.8.57/docs/reference/FREE_TIERS.md#how-we-count) (per-provider catalog + Removed ledger + notes; fetched 2026-12-25), cross-checked against airouter code/config (`responses_outbound.go` protocolFor, `config.go` auth) and provider docs.

**Goal filter (this doc):** providers worth adding to airouter = **no usable OpenAI-compatible API** (so API translation/integration is required) AND **high probability of remaining active long-term** (exclude acquisition/bankruptcy/shutdown/near-term collapse). **ToS/avoid/caution in the source is ignored** per the goal. Recurring/ongoing quota is noted but is not the selection criterion.

**Legend**
- **INTEGRATED** — already in airouter `config.yaml`.
- **COMPAT** — OpenAI-compatible chat/responses surface or compat gateway; **already supported by airouter, zero-code add** (excluded from “worth adding / needs translation”).
- **TRANSLATE (worth adding)** — no usable OpenAI-compat surface; needs translation/auth integration; passes long-term stability screen.
- **ENDED / unstable** — free tier ended / shut / removed, or near-term collapse risk (F2 exclude).
- **SEARCH/MEDIA/SELF-HOST** — not chat completions.
- **VERIFY** — protocol/free/longevity not confirmed.

---

## A. INTEGRATED (airouter `config.yaml`)
`commandcode` (custom `commandcode` protocol), `gemini` (`generativelanguage.googleapis.com/v1beta/openai`, 5 keys), `kilo-gateway` / `kilocode` (`api.kilo.ai`, `x-api-key`), `nvidia` (`integrate.api.nvidia.com/v1`, 3 keys), `ollama` (`ollama.com/v1` — NOTE: OmniRoute says Ollama cloud free tier ended 2026-11-09; verify that account's plan/billing), `opencode` (`opencode.ai/inference/openai/v1`).

## B. TRANSLATE — worth adding (no OpenAI-compat; stable; needs integration)

| Tier | Provider | API shape / translation needed | Long-term stability (F2) | Notes |
|---|---|---|---|---|
| 1 | `agy` (Google Antigravity) | Private Cloud Code `v1internal` envelope (`project/model/request/requestType/userAgent/requestId`) + Google OAuth2 PKCE access/refresh; Gemini thought-signature/function encoding. Not the Gemini OpenAI-compat endpoint. | **Pass** — Google/Alphabet. | Unofficial/private; version-pinned; quota/offer can change (not vendor instability). |
| 1 | `kiro` (Amazon Kiro / CodeWhisperer-Q) | CodeWhisperer/Q streaming `GenerateAssistantResponse` (EventStream binary) on `q.*.amazonaws.com`/`codewhisperer.*`/`runtime.*.kiro.dev` + AWS OIDC/Bearer, profile-ARN/region/UA headers, token refresh. | **Pass** — Amazon/AWS. | Unofficial/private; host/model-set migration observed (CodeWhisperer→Q); credits modest. `amazon-q` (same family) excluded: new free signups stopped 2026-05-15. |
| 1 | `gigachat` (Sber) | Chat body is OpenAI-shaped, but **auth is not**: OAuth2 Basic→30-min access token (`ngw.devices.sberbank.ru:9443/api/v2/oauth`) + per-request `RqUID`/scope + RU MinTsifry root CA. airouter supports only bearer/raw/x-api-key. | **Pass** — Sber (state-linked, systemically important). | Integration = OAuth refresh + custom CA + RqUID (not chat-shape translation). RU KYC/sanctions/migration are operator facts, not vendor collapse. |
| 2 | `duckduckgo-web` (DuckDuckGo / duck.ai) | Unofficial web/chat surface (cookie/session/websocket-ish), no public API; needs scraper/translator. | **Pass** — DuckDuckGo (private, established). | Higher route-churn/anti-automation maintenance risk (engineering, not F2). |
| 2 | `muse-spark-web` (Meta AI) | Unofficial web wrapper, no public API; needs scraper/translator. | **Pass** — Meta. | Same durability caveat as above. |
| 3 (watch) | `t3-web`, `veoaifree-web`, `uncloseai`-class keyless web | Unofficial web/keyless wrappers; no public OpenAI-compat API; scraping required. | **Mixed/weak** (smaller operators, opaque) — not near-term-acquisition/bankruptcy evidence, but lower longevity confidence than Tier 1/2. | Best-effort/watch only; promote only if an official stable API appears.

**Excluded from B (non-compat but NOT worth adding):** `amazon-q` (same auth family as kiro, but new free signups stopped 2026-05-15 = near-term unavailable). No other non-compat source provider showed acquisition/bankruptcy/shutdown risk; the rest are either OpenAI-compat (C) or already ended (E).

## C. COMPAT — excluded from “worth adding” (OpenAI-compatible = already supported)

These expose an OpenAI-style chat/completions (or compatible) surface, so airouter can add them as zero-code custom providers (no translation). **Not a build target for this goal.** (Representative, not exhaustive of the full OmniRoute list.)

- `cohere` (`api.cohere.ai/compatibility/v1`), `groq`, `cloudflare-ai`, `sambanova`, `openrouter`, `baidu`, `tencent`, `zai`/`bigmodel`/`zhipu`, `siliconflow-cn`, `typhoon`, `sealion`, `opper`, `morph`, `iflytek`/`sparkdesk` (`spark-api-open.xf-yun.com/v1`), `aihorde` (`oai.aihorde.net/v1`), `xkiro` (`api.xkiro.com/v1`, unrelated to Amazon Kiro), `pollinations`, `modelscope`.
- Gateways/aggregators (long tail): `requesty`, `routeway`, `naga-ac`, `hanzo`, `meganova-ai`, `bazaarlink`, `jamaibase`, `septor`, `zylo-api`, `meldport`, `onomeo`, `inferbase`, `kenari`, `kiosapi`, `dgrid`, `synap`, `lucidity`, `bee-heossi`, `plugsky`, `dreamprompting`, `free-ai`, `rewind`, `miapi`, `aihubmix`, `anyapi`, `empiriolabs`, `infron`, `llm-kiwi`, `merkium`, `mixlayer`, `tokenharbor`, `zro`, `aion`, `gonka-broker`, `gizmo`, `zylo`, `nabh-cloud`, `nara`, `navy`, etc.
- Also compat-but-not-recurring-free (trial/signup/one-time): `agentrouter`, `ai21`, `alibaba`/`alibaba-cn`, `baichuan`, `baseten`, `byteplus`, `cerebras`, `crazyrouter`, `dahl`, `deepinfra`, `deepseek`, `doubao`, `fireworks`, `freemodel-dev`, `friendliai`, `gonkarouter`, `hyperbolic`, `monsterapi`, `nebius`, `nomic`, `nous-research`, `novita`, `publicai`, `qoder`, `regolo`, `scaleway`, `sensenova`, `siliconflow` (static free removed), `together`, `vertex`, `voyage-ai`, `gitlawb-gmi`.

## D. NOT APPLICABLE / ENDED (excluded)

- **Not chat-completion fallback (different API category):** `exa-search`, `tavily-search`, `brave-search`, `serper-search`, `jina-reader`, `firecrawl`, `searxng-search`, `comfyui`, `sdwebui`, `dify` (self-host), `liquid` (no hosted API).
- **Ended/shut/paused/unavailable (F2 exclude, not resurrected by ignoring ToS):** `phind` (shut 2026-01), `logfare` (shut 2026-12-17), `puter` (removed), `poolside` (direct inference shut 2026-10-31), `predibase` (discontinued), `ollama-cloud` free (ended 2026-11-09), `chutes` (free ended 2026-03), `kluster` (sunset → MITO 2026-06-09), `mistral` free API (ended 2026-11-23), `amazon-q` (new free signups stopped 2026-05-15), `longcat` preview (ended), `huggingface`/`huggingchat` (free inference credits ended), `featherless-ai` (no free tier), `aimlapi` (free paused 2026-06-18), `yi` (retired), `stepfun` (free LLM ended), `ainative` (paid after trial), `arcee-ai` (direct paid-only), `chat-oripe` (host 530), `naga-ai` (dup), `dxnt`, `chipotle` (widget 404), `llm7`/`bluesminds` (no confirmed free quota).

## E. VERIFY (not confirmed)
`nlpcloud` (native REST vs compat), `blackbox`/`coze` (harness, not clean chat API), `modal`, `inference-net`, `reka`, `360ai` (application-gated), `bytez` (4-week credit refresh; no published token allowance). Confirm protocol + longevity before adding; if OpenAI-compat, it belongs in C (zero-code), not B.

---

### Notes
- airouter upstream surfaces (code): OpenAI Chat Completions (default), OpenAI Responses, `commandcode` — no native Antigravity/GigaChat/Kiro translator; auth is static bearer/raw/x-api-key only (no OAuth refresh, no custom CA, no per-request RqUID).
- "COMPAT" = OpenAI-style surface exists → zero-code add, not a translation target. Verify base URL/key/model/quota at add time.
- Name traps: Kilo Code (`api.kilo.ai`, integrated) ≠ Amazon Kiro (`kiro`, B/Tier 1) ≠ xKiro (`xkiro.com`, compat gateway).
- Non-compat worth-adding (goal answer): **Tier 1** `agy`, `kiro`, `gigachat` (auth glue); **Tier 2** `duckduckgo-web`, `muse-spark-web`; **Tier 3 watch** `t3-web`, `veoaifree-web`, `uncloseai`-class.
