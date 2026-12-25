# Free-tier / free-quota provider catalog (airouter)

Date: 2026-12-25. Source: [OmniRoute FREE_TIERS.md v3.8.57](https://github.com/cheaper-inference/OmniRoute/blob/release/v3.8.57/docs/reference/FREE_TIERS.md#how-we-count) (catalog audited 2026-12-16 + Removed ledger + ToS/freeNote), cross-checked against airouter code/config and primary provider docs. ToS/avoid **not** used as an exclusion; KYC/phone/real-name/credit gates and proxy/resale terms are operator acceptance, not translation work.

Use this as a registration shortlist: **COMPAT** entries can be added as zero-code custom providers (OpenAI-style endpoint + key). **INTEGRATED** are already wired. **TRANSLATE** need protocol/auth work in airouter first.

**Legend**
- **INTEGRATED** — already in airouter `config.yaml`.
- **COMPAT** — OpenAI-style `/v1/chat/completions` (or Responses) surface, or an OpenAI-compatible gateway; **zero-code custom-provider add, no translator**. Verify exact base URL / key env / model ids at add time.
- **TRANSLATE** — non-compat private/web protocol or special auth glue (needs code/auth work in airouter).
- **ENDED** — free tier ended / service shut / removed (F2). ToS removal does not resurrect.
- **SEARCH/MEDIA/SELF-HOST** — not chat completions; separate API category or self-hosted, out of chat-fallback scope.
- **VERIFY** — protocol, free status, or longevity not confirmed this pass.

---

## A. INTEGRATED (airouter `config.yaml`)
`commandcode` (custom `commandcode` protocol), `gemini` (`generativelanguage.googleapis.com/v1beta/openai`, 5 keys), `kilo-gateway` / `kilocode` (`api.kilo.ai`, `x-api-key`), `nvidia` (`integrate.api.nvidia.com/v1`, 3 keys), `ollama` (`ollama.com/v1` — NOTE: OmniRoute says Ollama cloud free tier ended 2026-11-09; verify that account's plan/billing), `opencode` (`opencode.ai/inference/openai/v1`).

## B. TRANSLATE / special integration (non-compat; needs code/auth work)
Tier 1: `agy`, `kiro`, `gigachat` (OAuth2 30-min token + `RqUID` + custom RU root CA; body is OpenAI-shaped but auth is not zero-code).
Tier 2 web wrappers: `duckduckgo-web`, `muse-spark-web`.
Tier 3 best-effort/watch web & keyless wrappers: `t3-web`, `veoaifree-web`, `uncloseai`-class long-tail.

## C. COMPAT — zero-code add (OpenAI-compatible; no implementation needed)

**Major first-party / cloud / regional:**
`cohere` (`api.cohere.ai/compatibility/v1`), `groq`, `cloudflare-ai`, `cerebras`, `sambanova`, `openrouter`, `scaleway`, `vertex` (Google; OpenAI-compat + already have gemini), `byteplus` / `doubao` (Volcano/Ark), `alibaba` / `alibaba-cn` / `modelscope` (DashScope-compatible; regional/real-name), `baidu` (Qianfan; ERNIE free), `tencent` (Hunyuan), `zai` / `bigmodel` / `zhipu` (Z.AI/GLM; phone gate), `siliconflow` / `siliconflow-cn`, `deepseek`, `fireworks`, `together`, `friendliai`, `nebius`, `novita`, `hyperbolic`, `deepinfra`, `baseten`, `typhoon` (`api.opentyphoon.ai/v1`), `sealion`, `opper`, `morph`, `sensenova` (beta), `iflytek` / `sparkdesk` (`spark-api-open.xf-yun.com/v1`, Bearer APIPassword, Lite free), `aihorde` (`oai.aihorde.net/v1`, Bearer or anonymous `0000000000`; volunteer capacity/latency), `xkiro` (`api.xkiro.com/v1`; unrelated to Amazon Kiro), `pollinations` (keyless compat text endpoint), `nous-research` (portal; `:free` models), `baichuan` (trial credit), `nomic` / `voyage-ai` (embeddings).

**OpenAI-compatible gateways / resellers / aggregators (long tail; base URL + key at add time):**
`requesty`, `routeway`, `naga-ac`, `hanzo`, `meganova-ai`, `bazaarlink`, `jamaibase`, `septor`, `zylo-api`, `meldport`, `onomeo`, `inferbase`, `kenari`, `kiosapi`, `dgrid`, `synap`, `lucidity`, `bee-heossi`, `plugsky`, `dreamprompting`, `free-ai`, `rewind`, `miapi`, `aihubmix`, `anyapi`, `empiriolabs`, `infron`, `llm-kiwi`, `merkium`, `mixlayer`, `tokenharbor`, `zro`, `gonkarouter`, `dahl`, `regolo`, `agentrouter`, `crazyrouter`, `publicai`, `gitlawb` / `gitlawb-gmi` (free narrowed to promo Nemotron), `aion`, `gonka-broker`, `gizmo`, `zylo`, `bytez`, `monsterapi`, `freemodel-dev`, `nabh-cloud`.
(Duplicate IDs above are harmless cross-listing from the catalog's quota/uncapped/signup tables; the canonical set is the OmniRoute per-provider table.)

## D. SEARCH / READER / MEDIA / SELF-HOST (not chat-completion fallback)
`exa-search`, `tavily-search`, `brave-search`, `serper-search`, `jina-reader`, `firecrawl`, `searxng-search`, `comfyui`, `sdwebui`, `dify` (self-host platform; multi-tenant terms), `liquid` (open weights; no hosted API to proxy). These have their own units (results/characters/images) and are not `/v1/chat/completions` fallback endpoints.

## E. ENDED / SHUT / free-tier paused or unconfirmed (F2 — do not add; ToS ignored does not resurrect)
`phind` (shut 2026-01), `logfare` (shut + removed 2026-12-17), `puter` (removed at owner request), `poolside` (direct inference shut 2026-10-31), `predibase` (product discontinued), `ollama-cloud` (free tier ended 2026-11-09), `chutes` (free ended 2026-03), `kluster` (sunset → MITO 2026-06-09), `mistral` (free API access ended 2026-11-23), `llm7` (no published free quota), `nara` (free plan lists no models 2026-11-23; row lingers behind Telegram), `navy` (no free quota confirmed 2026-11-23; Discord gate), `bluesminds` (removed-ledger: paid-only after credit; conflicting older freeNote), `amazon-q` (new free signups stopped 2026-05-15), `longcat` (preview ended; one-time KYC credit only), `huggingface` / `huggingchat` (free inference credits ended; buy/PRO), `featherless-ai` (no current free tier; invite-only), `aimlapi` (free tier paused 2026-06-18), `yi` (Yi-Light retired; pay-as-you-go), `stepfun` (free LLM tier ended; paid), `ainative` (paid after 3-day trial), `arcee-ai` (direct paid-only; Trinity free via OpenRouter `:free`), `chat-oripe` (host 530), `naga-ai` (duplicate of naga.ac), `dxnt` (signup bonus accepted by no model), `chipotle` (widget 404), `360ai` (application-gated/paid; promo expired).

## F. VERIFY (protocol, free status, or longevity not confirmed this pass)
`nlpcloud` (native REST vs compat; proxy-resale ToS ignored), `ai21` (7-day trial; compat surface unconfirmed; business uncertainty), `qoder`, `blackbox`, `coze` (IDE/agent harnesses, not clean public chat APIs), `modal`, `inference-net`, `reka`, `sensenova`, `bytez`, `monsterapi`, `freemodel-dev` ($ trial credit; unknown), `nabh-cloud`, `gizmo`, `aion`, `gonka-broker`, `360ai`. Check official docs + live `/v1/models` before adding; if a stable compat endpoint is confirmed, move to group C.

---

### Notes
- "COMPAT" is a protocol classification from the OmniRoute catalog + known provider APIs + airouter codebase; it means an OpenAI-style chat/responses surface or compat gateway exists, so airouter needs no translator. It is not a live availability or billing guarantee — re-verify base URL, key env, model ids, and current free quota at add time (the OmniRoute doc itself is an estimate, audited 2026-11/12).
- Already integrated in airouter and therefore not "new": `gemini`, `nvidia`, `kilo`/`kilocode`, `opencode`, `ollama`, `commandcode`.
- Non-compat translation candidates (the actual "build" list) are only: `agy`, `kiro`, `gigachat` (auth glue), `duckduckgo-web`, `muse-spark-web`, and the Tier-3 `t3-web` / `veoaifree-web` / `uncloseai` wrapper long tail. Detail/protocol notes (local analysis): `agy` = Google Antigravity Cloud Code `v1internal` + Google OAuth2 PKCE; `kiro` = Amazon Kiro/CodeWhisperer-Q EventStream + AWS OIDC; `gigachat` = Sber, OpenAI-shaped body but OAuth2 30-min token + `RqUID` + RU MinTsifry root CA (auth glue, not zero-code). Tier 2/3 are unofficial web/keyless wrappers (higher breakage/maintenance).
