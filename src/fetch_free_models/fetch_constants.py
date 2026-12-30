"""Constants and provider URLs for the free-model fetch/sync pipeline."""

from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parent.parent.parent

# ── Provider endpoints ───────────────────────────────────────────────────────
KILO_ENDPOINT = "https://api.kilo.ai/api/gateway/v1/models"
OPENCODE_ENDPOINT = "https://opencode.ai/zen/v1"
OPENCODE_MODELS_URL = OPENCODE_ENDPOINT + "/models"
GOOGLE_AI_STUDIO_ENDPOINT = "https://generativelanguage.googleapis.com/v1beta/models"
NVIDIA_NIM_ENDPOINT = "https://integrate.api.nvidia.com/v1/models"
# NVIDIA NIM context length: the dedicated model page on the NVIDIA NIM
# website (https://build.nvidia.com/<org>/<model>) is the authoritative source.
# The NIM listing itself reports a context window for only a handful of models
# (as `context_window`, a field the normalizer used not to read at all), so
# everything else fell to a hard-coded table that understated the fleet.
# Read from the page itself, not from an API in front of it.
NVIDIA_NIM_MODELS_MD = "https://build.nvidia.com/models.md"
NVIDIA_NIM_MODEL_MD = "https://build.nvidia.com/qc69jvmznzxy/{artifact}.md"
NVIDIA_NIM_MODELS_MD_MAX_PAGES = 10
# A browser UA: the site sits behind a WAF that answers the default urllib one.
NVIDIA_NIM_HEADERS = {
    "User-Agent": "Mozilla/5.0 (X11; Linux x86_64)",
    "Accept": "text/plain, text/markdown;q=0.9, */*;q=0.5",
}
NVIDIA_NIM_SPEC_CACHE_FILE = _REPO_ROOT / "nim-spec-cache.json"
NVIDIA_NIM_SPEC_CACHE_TTL_HOURS = 24
COMMANDCODE_ENDPOINT = "https://api.commandcode.ai/provider/v1/models"
AIHUBMIX_ENDPOINT = "https://aihubmix.com/v1/models"

# Artificial Analysis (V2 free endpoint, paginated).
ARTIFICIAL_ANALYSIS_ENDPOINT = "https://artificialanalysis.ai/api/v2/language/models/free"

# arena.ai code leaderboard snapshot (archived mirror).
ARENA_CODE_LEADERBOARD = "https://arena.ai/leaderboard/code"
ARENA_CODE_LATEST_URL = (
    "https://raw.githubusercontent.com/oolong-tea-2026/arena-ai-leaderboards/main/data/latest.json"
)
ARENA_CODE_DATA_URL = (
    "https://raw.githubusercontent.com/oolong-tea-2026/arena-ai-leaderboards/main/data/{date}/code.json"
)
ARENA_CODE_TREE_URL = (
    "https://api.github.com/repos/oolong-tea-2026/arena-ai-leaderboards/git/trees/main?recursive=1"
)
ARENA_CACHE_FILE = _REPO_ROOT / "arena-code-cache.json"
ARENA_CACHE_TTL_HOURS = 24

# Telperion Capabilities Index (static HF Space). Fallback intelligence signal.
TELPERION_ENDPOINT = "https://telperionai-capabilities-index.static.hf.space/data/v03.json"
TELPERION_CACHE_FILE = _REPO_ROOT / "telperion-cache.json"
TELPERION_CACHE_TTL_HOURS = 24

# ── External capability-registry endpoints ──────────────────────────────────
MODELS_DEV_ENDPOINT = "https://models.dev/api.json"
MODELS_DEV_CACHE_FILE = _REPO_ROOT / "models-dev-cache.json"
MODELS_DEV_CACHE_TTL_HOURS = 24

LITELLM_ENDPOINT = (
    "https://raw.githubusercontent.com/BerriAI/litellm/main/"
    "model_prices_and_context_window.json"
)
LITELLM_CACHE_FILE = _REPO_ROOT / "litellm-cache.json"
LITELLM_CACHE_TTL_HOURS = 24

OPENROUTER_ENDPOINT = "https://openrouter.ai/api/v1/models"
OPENROUTER_CACHE_FILE = _REPO_ROOT / "openrouter-cache.json"
OPENROUTER_CACHE_TTL_HOURS = 24

GENAI_PRICES_ENDPOINT = (
    "https://raw.githubusercontent.com/pydantic/genai-prices/main/"
    "prices/new_data/v2/data.json"
)
GENAI_PRICES_CACHE_FILE = _REPO_ROOT / "genai-prices-cache.json"
GENAI_PRICES_CACHE_TTL_HOURS = 24

MODELS_DEV_PROVIDER_ALIASES = {
    "kilocode": ("kilo",),
    "opencode": ("opencode", "opencode-go"),
    "google-ai-studio": ("google", "google-vertex"),
    "nvidia-nim": ("nvidia",),
    "commandcode": ("commandcode",),
}

# Arena fallback / normalization
ARENA_FALLBACK_MAX_AGE_DAYS = 45
ELO_BASE = 1200.0
ELO_TO_INTELLIGENCE = 63.0 / 500.0

# Floors / defaults
SMART_FLOOR = 10.0
STEALTH_FLOOR = 30.0
STEWALT_NEON_FLOOR = STEALTH_FLOOR
STEALTH_DEFAULT_INTELLIGENCE = STEALTH_FLOOR
STEALTH_MODEL_INTELLIGENCE = STEALTH_FLOOR
DEFAULT_STEALTH_INTELLIGENCE = STEALTH_FLOOR
STEALTH_INTELLIGENCE = STEALTH_FLOOR

# First-seen cache
FIRST_SEEN_CACHE_FILE = _REPO_ROOT / "first-seen-cache.json"
INTELLIGENCE_GUESS_CACHE_FILE = _REPO_ROOT / "intelligence-guess-cache.json"
BENCHMARK_GUESS_CACHE_FILE = INTELLIGENCE_GUESS_CACHE_FILE
MODEL_INTELLIGENCE_GUESS_CACHE_FILE = INTELLIGENCE_GUESS_CACHE_FILE
INTELLIGENCE_CACHE_FILE = INTELLIGENCE_GUESS_CACHE_FILE
BENCHMARKS_CACHE_FILE = INTELLIGENCE_GUESS_CACHE_FILE
GUESS_CACHE_FILE = INTELLIGENCE_GUESS_CACHE_FILE
FIRST_SEEN_TTL_HOURS = 24 * 365
FIRST_SEEN_MISSING_DAYS = 30

# Meta-router / exclusion
META_ROUTER_MODELS: set[str] = {"big-pickle"}
UNSCORED_EXCLUDE: set[str] = {
    "openrouter/free",
    "nvidia/nemotron-3.5-content-safety:free",
    "jev-1.13-free",
    "mimo-v2.5-free",
    "meta/llama2-70b",
    "nvidia/llama-3.1-nemotron-70b-instruct",
    "deepseek-ai/deepseek-coder-6.7b-instruct",
    "ibm/granite-3.0-3b-a800m-instruct",
    "ibm/granite-3.0-8b-instruct",
    "poolside/laguna-xs-2.1",
    "gemma-4-9b-it",
}

BLACKLISTED_MODEL_PATTERNS: tuple[str, ...] = (
    "llama2",
    "granite",
    "nemotron-3.5-bolt-e4b",
    "deepseek-coder-6.7b-instruct",
    "ocr",
    "imagine",
    "text-to-image",
    "text2image",
    "imagegen",
    "seedance",
    "seedream",
    "veo-",
    "sora",
    "(?<!in)kling",
    "pika",
    "runway",
    "luma",
    "wan2",
    "text-to-video",
    "tts",
    "speech",
    "audio",
    "voice",
    "transcri",
    "translat",
    "gliner",
    "pii",
    "gpt-live",
    "kilo-auto/free",
)
BLACKLISTED_MODEL_REGEXES = tuple(__import__("re").compile(p, __import__("re").IGNORECASE) for p in BLACKLISTED_MODEL_PATTERNS)
BLACKLIST_PATTERNS = BLACKLISTED_MODEL_PATTERNS
HIDDEN_MODEL_PATTERNS = BLACKLISTED_MODEL_PATTERNS
EXCLUDE_MODEL_PATTERNS = BLACKLISTED_MODEL_PATTERNS
BLACKLIST_REGEXES = BLACKLISTED_MODEL_REGEXES

TOOL_ONLY_REQUEST_PARAMS = frozenset({"tools", "tool_choice"})
CONSTRAINED_TOOL_DECODER_PHRASES = (
    "constrained decoding model",
    "constrained to the provided tools",
    "only for the provided tools",
    "no free-text",
    "tool call only",
    "tool-call only",
)
TOOL_ONLY_METADATA_HINTS = CONSTRAINED_TOOL_DECODER_PHRASES

TIMEOUT = 30
MAX_RETRIES = 3
BACKOFF_BASE = 2

GOOGLE_AI_STUDIO_FREE_PREFIXES = (
    "gemma-3-27b-it",
    "gemma-3-12b-it",
    "gemma-3-4b-it",
    "gemma-3-1b-it",
    "gemma-3n",
    "gemma-4-",
)
_GOOGLE_VERSION = r"(\d+(?:\.\d+)*)"
GOOGLE_LATEST_ALIASES = {
    "gemini-flash-lite-latest": __import__("re").compile(rf"^gemini-{_GOOGLE_VERSION}-flash-lite(?:-preview.*)?$"),
}
GOOGLE_LATEST_FALLBACK = {
    "gemini-flash-lite-latest": "gemini-3.5-flash-lite",
}
GOOGLE_AI_STUDIO_PAID_PATTERNS = (
    "pro",
    "ultra",
    "imagen",
    "veo",
    "lyria",
    "computer-use",
    "deep-research",
    "nano-banana",
    "robotics",
    "thinking",
    "customtools",
    "tts",
    "aqa",
)

OPENCODE_FREE_MODELS: set[str] = set()
OPENCODE_FREE_MODELS_CTX = {
    "big-pickle":               131_072,
    "beam-free":                131_072,
    "gpt-5-nano":               400_000,
    "mimo-v2-pro-free":         1_000_000,
    "mimo-v2-omni-free":        262_144,
    "nemotron-3-super-free":    256_000,
    "minimax-m2.5-free":        204_800,
    "minimax-m2.7-free":        204_800,
}

GOOGLE_AI_STUDIO_FREE_MODELS_CTX = {
    "gemini-flash-lite-latest":   1_048_576,
    "gemini-3.1-flash-lite-preview": 1_048_576,
    "gemma-3-27b-it":            131_072,
    "gemma-3-12b-it":            131_072,
    "gemma-3-4b-it":             131_072,
    "gemma-3-1b-it":             32_768,
}
GOOGLE_AI_STUDIO_FREE_MODELS = {
    "gemini-flash-lite-latest",
    "gemini-3.1-flash-lite-preview",
    "gemma-3-27b-it",
    "gemma-3-12b-it",
    "gemma-3-4b-it",
    "gemma-3-1b-it",
}

NVIDIA_NIM_CTX = {
    "nemotron-3-ultra": 1_000_000,
    "nemotron-3-super": 262_144,
    "nemotron-3-nano":  262_144,
    "glm-5.2": 1_048_576,
    "mistral-large-4": 131_072,
    "minimax-m2.7": 204_800,
    "moonshotai/kimi-k2.6": 262_144,
    "qwen": 262_144,
    "gemma": 131_072,
    "llama": 131_072,
    "phi": 131_072,
    "mistral": 131_072,
    "mixtral": 131_072,
    "deepseek": 131_072,
    "gpt-oss": 131_072,
    "kimi": 131_072,
    "minimax": 204_800,
    "step-3.5-flash": 256_000,
    "nemotron": 131_072,
    "nvidia": 131_072,
    "stepfun-ai/step-3.5-flash": 256_000,
    "stepfun-ai/step-3.7-flash": 256_000,
    "nvidia/nemotron-3-super-120b-a12b": 262_144,
    "nvidia/nemotron-3-nano-30b-a3b": 262_144,
    "z-ai/glm5": 1_000_000,
    "moonshotai/kimi-k2.5": 262_144,
    "mistralai/mistral-large-3-675b-instruct-2512": 131_072,
    "bytedance/seed-oss-36b-instruct": 262_144,
    "deepseek-ai/deepseek-v3.2": 131_072,
    "minimaxai/minimax-m2.1": 204_800,
    "qwen/qwen3-next-80b-a3b-instruct": 262_144,
    "qwen/qwen3-coder-480b-a35b-instruct": 262_144,
    "mistralai/devstral-2-123b-instruct-2512": 262_144,
    "mistralai/ministral-14b-instruct-2512": 262_144,
    "nvidia/nemotron-content-safety-reasoning-4b": 131_072,
    "gemma-3-27b": 131_072,
    "gemma-3-12b": 131_072,
    "gemma-3-4b": 131_072,
}

HEADERS = {
    "User-Agent": "fetch-free-models/1.0 (+https://github.com/defnlnotme/models)",
    "Accept": "application/json",
}

INTELLIGENCE_OVERRIDES: dict[str, float] = {
    "poolside/laguna-xs-2.1": 10.0,
    "nvidia/nemotron-3-nano-omni-30b-a3b-reasoning": 5.0,
    "nvidia/nemotron-3-nano-omni-30b-a3b-reasoning:free": 5.0,
    "big-pickle": 5.0,
}

NVIDIA_NIM_RELEASE_DATES: dict[str, str] = {
    "nvidia/nemotron-3-nano-30b-a3b": "2025-12",
    "nvidia/nemotron-3-super-120b-a12b": "2026-03",
    "nvidia/nemotron-3-ultra-550b-a55b": "2026-06",
    "google/gemma-4-31b-it": "2026-03",
    "google/gemma-4-26b-a4b-it": "2026-03",
    "01-ai/yi-large": "2024-05",
    "baai/bge-m3": "2024-01",
    "bigcode/starcoder2-15b": "2024-02",
    "google/deplot": "2023-01",
    "ibm/granite-34b-code-instruct": "2024-04",
    "ibm/granite-8b-code-instruct": "2024-04",
    "meta/llama-guard-4-12b": "2024-04",
    "microsoft/phi-3-vision-128k-instruct": "2024-04",
    "microsoft/phi-3.5-moe-instruct": "2024-08",
    "mistralai/mistral-7b-instruct-v0.3": "2024-05",
    "mistralai/mistral-nemotron": "2024-07",
    "nvidia/llama3-chatqa-1.5-70b": "2024-06",
    "poolside/laguna-xs-2.1": "2026-07",
    "z-ai/glm-5.2": "2026-06",
    "zyphra/zamba2-7b-instruct": "2024-05",
    "deepseek-ai/deepseek-v4-flash": "2026-04",
    "deepseek-ai/deepseek-v4-pro": "2026-04",
    "google/gemma-3-12b-it": "2025-03",
    "google/gemma-3-4b-it": "2025-03",
    "google/codegemma-1.1-7b": "2024-04",
    "google/codegemma-7b": "2024-04",
    "meta/llama-3.1-70b-instruct": "2024-07",
    "meta/llama-3.1-8b-instruct": "2024-07",
    "meta/llama-3.2-11b-vision-instruct": "2024-09",
    "meta/llama-3.2-1b-instruct": "2024-09",
    "meta/llama-3.2-3b-instruct": "2024-09",
    "meta/llama-3.2-90b-vision-instruct": "2024-09",
    "meta/llama-3.3-70b-instruct": "2024-12",
    "meta/codellama-70b": "2024-01",
    "mistralai/codestral-22b-instruct-v0.1": "2024-05",
    "mistralai/mistral-large": "2024-02",
    "mistralai/mistral-large-2-instruct": "2024-07",
    "mistralai/mistral-medium-3.5-128b": "2026-03",
    "mistralai/mixtral-8x22b-v0.1": "2024-04",
    "moonshotai/kimi-k2.6": "2026-04",
    "nv-mistralai/mistral-nemo-12b-instruct": "2024-07",
    "nvidia/llama-3.1-nemotron-51b-instruct": "2024-10",
    "nvidia/llama-3.1-nemotron-70b-instruct": "2024-10",
    "nvidia/llama-3.1-nemotron-nano-8b-v1": "2024-10",
    "nvidia/llama-3.1-nemotron-nano-vl-8b-v1": "2024-10",
    "nvidia/llama-3.1-nemotron-ultra-253b-v1": "2024-10",
    "nvidia/llama-3.3-nemotron-super-49b-v1": "2024-12",
    "nvidia/llama-3.3-nemotron-super-49b-v1.5": "2025-01",
    "nvidia/mistral-nemo-minitron-8b-8k-instruct": "2024-07",
    "nvidia/nemotron-3-nano-omni-30b-a3b-reasoning": "2026-04",
    "nvidia/nemotron-4-340b-instruct": "2024-06",
    "nvidia/nemotron-mini-4b-instruct": "2024-06",
    "nvidia/nemotron-nano-12b-v2-vl": "2024-10",
    "nvidia/nemotron-nano-3-30b-a3b": "2024-10",
    "nvidia/nemotron-parse": "2024-10",
    "nvidia/nvidia-nemotron-nano-9b-v2": "2024-10",
    "openai/gpt-oss-120b": "2024-08",
    "openai/gpt-oss-20b": "2024-08",
    "stepfun-ai/step-3.7-flash": "2026-10",
    "thinkingmachines/inkling": "2026-07",
}

AUTO_PROBE_TARGETS = (
    ("kilocode", "https://api.kilo.ai/api/gateway", "minimax/minimax-m2.7:free", "KILOCODE_API_KEY", None),
    ("opencode", "https://opencode.ai/zen/v1", "big-pickle", "OPENCODE_API_KEY", None),
)
PROBE_DEAD_STATUSES = frozenset({400, 401, 402, 403, 404})
PROBE_TIMEOUT = 20
OPENCODE_UA = "opencode/latest/2.4.1/cli"
OPENCODE_DIST_TAGS_URL = "https://registry.npmjs.org/-/package/opencode-ai/dist-tags"
OPENCODE_CORE_TOOLS = ("bash", "read")
OPENCODE_PROBE_BUDGET = 240.0
OPENCODE_CANDIDATE_PAUSE = 1.0
OPENCODE_PROBE_TIMEOUT = 20
OPENCODE_PROBE_CACHE_FILE = _REPO_ROOT / "opencode-probe-cache.json"
OPENCODE_RATE_LIMITED_WINDOW_MINUTES = 60
OPENCODE_PERMANENT_VERDICTS = frozenset({"ok", "freetier", "error"})
PROBE_PATH_PROTOCOLS = {
    "/chat/completions": "chat",
    "/responses": "responses",
}
COMMANDCODE_FREE_PREFIXES = ("stealth/",)
_COMMANDCODE_CREDIT_MARKERS = (
    "insufficient credit",
    "insufficient balance",
    "no credits",
    "out of credits",
)
_COMMANDCODE_PAID_MARKERS = (
    "payment required",
    "upgrade to",
    "billing",
)
NIM_CONTEXT_LINE = __import__("re").compile(
    r"^\s*-\s*\*{0,2}(?:Context\s+Length|Maximum\s+Sequence\s+Length)\s*:\*{0,2}\s*([^\n]+)",
    __import__("re").IGNORECASE | __import__("re").MULTILINE,
)
STEALTH_PREFIXES = ("stealth/",)
