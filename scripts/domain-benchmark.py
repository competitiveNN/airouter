#!/usr/bin/env python3
"""Multi-domain benchmark: compare model generation across code and prose.

Domains:
  structured-code  - syntax correctness, logical consistency, spec adherence
  creative-prose   - semantic coherence, stylistic nuance, linguistic diversity

Outputs: table (default), json, markdown, csv.
Measures token generation performance via streaming SSE (TTFT, tokens/sec).

Usage:
  scripts/domain-benchmark.py --model smart
  scripts/domain-benchmark.py --model work --domains code prose --format json
  scripts/domain-benchmark.py --model fast --dry-run --format markdown
  scripts/domain-benchmark.py --base http://localhost:9090 --api-key $K --runs 2

Security: code-domain scoring executes model-generated Python in a child process
with a CPU and wall-clock bound. It is a benchmark harness, not a sandbox; run it
only against trusted/local gateway output (use --dry-run for reference code).
"""
from __future__ import annotations

import argparse
import ast
import csv
import io
import json
import math
import multiprocessing
import os
import re
import statistics
import sys
import time
import urllib.error
import urllib.request
from dataclasses import asdict, dataclass, field
from typing import Any, Callable

DONE = "data: [DONE]"
DEFAULT_URL = "http://localhost:9090/v1/chat/completions"
DOMAINS = ("code", "prose")
CODE_EXEC_TIMEOUT_SECONDS = 5.0


# ---------- data model ----------

@dataclass
class Task:
    id: str
    domain: str
    name: str
    prompt: str
    spec: dict[str, Any]
    max_tokens: int = 512


@dataclass
class Perf:
    ttft_ms: float | None = None
    total_ms: float = 0.0
    output_tokens: int = 0
    tokens_per_sec: float = 0.0
    prompt_tokens: int = 0
    completion_tokens: int = 0


@dataclass
class EvalResult:
    task_id: str
    domain: str
    model: str
    output: str
    metrics: dict[str, float]
    perf: Perf
    passed: bool
    notes: list[str] = field(default_factory=list)


@dataclass
class DomainAggregate:
    domain: str
    runs: int
    metrics: dict[str, float]
    perf: dict[str, float]


# ---------- task definitions ----------

def code_tasks() -> list[Task]:
    return [
        Task(
            id="code-fizzbuzz",
            domain="code",
            name="FizzBuzz function",
            prompt=(
                "Write a Python function named `fizzbuzz(n)` that returns a list of strings "
                "for numbers 1..n (inclusive). For multiples of 3 use 'Fizz', for multiples "
                "of 5 use 'Buzz', for multiples of both use 'FizzBuzz', otherwise the number "
                "as a string. Return only the function definition, no explanation."
            ),
            spec={
                "function": "fizzbuzz",
                "cases": [
                    {"args": [5], "expect": ["1", "2", "Fizz", "4", "Buzz"]},
                    {"args": [15], "expect": [
                        "1", "2", "Fizz", "4", "Buzz", "Fizz", "7", "8", "Fizz", "Buzz",
                        "11", "Fizz", "13", "14", "FizzBuzz"]},
                    {"args": [1], "expect": ["1"]},
                ],
            },
            max_tokens=300,
        ),
        Task(
            id="code-json-transform",
            domain="code",
            name="JSON transform",
            prompt=(
                "Write a Python function named `normalize_user(record)` that takes a dict "
                "with keys 'first_name', 'last_name', 'age' (age may be a string) and returns "
                "a dict with keys 'name' (string 'first_name last_name', stripped), "
                "'age' (int), and 'adult' (bool, True if age >= 18). "
                "Return only the function definition, no explanation."
            ),
            spec={
                "function": "normalize_user",
                "cases": [
                    {"args": [{"first_name": "Ada", "last_name": "Lovelace", "age": "36"}],
                     "expect": {"name": "Ada Lovelace", "age": 36, "adult": True}},
                    {"args": [{"first_name": "  Grace ", "last_name": "Hopper", "age": 17}],
                     "expect": {"name": "Grace Hopper", "age": 17, "adult": False}},
                ],
            },
            max_tokens=300,
        ),
        Task(
            id="code-bugfix",
            domain="code",
            name="Bug fix (is_prime)",
            prompt=(
                "Fix the bug in this Python function so it correctly returns True for prime "
                "numbers and False otherwise. Return only the corrected function definition.\n\n"
                "def is_prime(n):\n"
                "    if n <= 1:\n"
                "        return False\n"
                "    for i in range(2, n):\n"
                "        if n % i == 0:\n"
                "            return True\n"
                "    return False\n"
            ),
            spec={
                "function": "is_prime",
                "cases": [
                    {"args": [2], "expect": True},
                    {"args": [3], "expect": True},
                    {"args": [4], "expect": False},
                    {"args": [17], "expect": True},
                    {"args": [1], "expect": False},
                    {"args": [25], "expect": False},
                ],
            },
            max_tokens=300,
        ),
    ]


def prose_tasks() -> list[Task]:
    return [
        Task(
            id="prose-microstory",
            domain="prose",
            name="Constrained micro-story",
            prompt=(
                "Write a micro-story (90-140 words) about a lighthouse keeper who finds a "
                "message in a bottle. Requirements: include the words 'copper', 'tide', and "
                "'whisper'; use at least one short sentence (<= 6 words); end with a "
                "hopeful tone. Return only the story."
            ),
            spec={
                "required_words": ["copper", "tide", "whisper"],
                "min_words": 80,
                "max_words": 170,
                "max_short_sentence_words": 6,
                "tone_markers": ["hope", "hopeful", "tomorrow", "dawn", "new", "light", "begin", "again"],
            },
            max_tokens=350,
        ),
        Task(
            id="prose-scene",
            domain="prose",
            name="Descriptive scene",
            prompt=(
                "Describe a rainy night market in 100-160 words. Requirements: mention at "
                "least 3 senses (sight, sound, smell, taste, touch); include one metaphor; "
                "avoid repeating any content word more than 4 times. Return only the description."
            ),
            spec={
                "min_words": 90,
                "max_words": 190,
                "sense_groups": {
                    "sight": ["glow", "neon", "color", "bright", "dim", "shadow", "light", "lantern", "shimmer", "gleam"],
                    "sound": ["sizzle", "shout", "hum", "patter", "drip", "clatter", "music", "buzz", "splash", "chatter"],
                    "smell": ["aroma", "scent", "smell", "spice", "steam", "fragrant", "smoky"],
                    "taste": ["sweet", "salty", "sour", "bitter", "taste", "flavor", "savory"],
                    "touch": ["warm", "cold", "wet", "damp", "slick", "sticky", "soft", "rough", "rain"],
                },
                "metaphor_markers": [" like ", " as ", "river", "ocean", "blanket", "curtain", "mirror"],
            },
            max_tokens=350,
        ),
        Task(
            id="prose-persuasion",
            domain="prose",
            name="Structured argument",
            prompt=(
                "Write a persuasive paragraph (100-150 words) arguing that public libraries "
                "should stay open late. Requirements: include a clear claim in the first "
                "sentence, give at least two supporting reasons, and end with a call to action. "
                "Return only the paragraph."
            ),
            spec={
                "min_words": 90,
                "max_words": 180,
                "claim_markers": ["should", "must", "need to", "important"],
                "reason_markers": ["because", "since", "for example", "also", "another", "second", "first"],
                "cta_markers": ["support", "visit", "call", "ask", "demand", "join", "urge", "contact", "let"],
            },
            max_tokens=350,
        ),
    ]


def tasks_for(domains: list[str]) -> list[Task]:
    out: list[Task] = []
    if "code" in domains:
        out.extend(code_tasks())
    if "prose" in domains:
        out.extend(prose_tasks())
    return out

# ---------- code evaluation ----------

def extract_python_code(text: str) -> str:
    """Pull python code from fences or return stripped text."""
    m = re.search(r"```(?:python)?\s*\n(.*?)```", text, re.DOTALL | re.IGNORECASE)
    if m:
        return m.group(1).strip()
    # fallback: take from first def onward
    i = text.find("def ")
    if i >= 0:
        return text[i:].strip()
    return text.strip()


def score_code_syntax(code: str) -> tuple[float, list[str]]:
    try:
        ast.parse(code)
        return 1.0, []
    except SyntaxError as e:
        return 0.0, [f"syntax error: {e.msg} at line {e.lineno}"]


def _code_case_worker(code: str, fn_name: str, cases: list[dict[str, Any]], conn) -> None:
    """Child process: compile and run generated code with a wall-clock bound."""
    notes: list[str] = []
    try:
        try:
            import resource

            resource.setrlimit(resource.RLIMIT_CPU, (int(CODE_EXEC_TIMEOUT_SECONDS + 1), int(CODE_EXEC_TIMEOUT_SECONDS + 2)))
        except (ImportError, ValueError, OSError):
            pass
        env: dict[str, Any] = {}
        exec(compile(code, "<benchmark>", "exec"), {"__builtins__": __builtins__}, env)
        fn = env.get(fn_name)
        if not callable(fn):
            conn.send((0, [f"missing function {fn_name!r}"]))
            return
        passed = 0
        for i, case in enumerate(cases):
            args = case.get("args", [])
            expect = case.get("expect")
            try:
                got = fn(*args)
            except Exception as e:  # noqa: BLE001 - report any case failure
                notes.append(f"case {i + 1}: raised {type(e).__name__}: {e}")
                continue
            if got == expect:
                passed += 1
            else:
                notes.append(f"case {i + 1}: expected {expect!r}, got {got!r}")
        conn.send((passed, notes))
    except BaseException as e:  # noqa: BLE001 - report worker failure to parent
        conn.send((0, [f"exec failed: {type(e).__name__}: {e}"]))
    finally:
        try:
            conn.close()
        except Exception:
            pass


def _run_cases(code: str, spec: dict[str, Any]) -> tuple[float, list[str]]:
    fn_name = spec["function"]
    cases = spec.get("cases", [])
    if not cases:
        return 0.0, ["no test cases"]
    ctx = multiprocessing.get_context("fork")
    parent_conn, child_conn = ctx.Pipe(duplex=False)
    process = ctx.Process(target=_code_case_worker, args=(code, fn_name, cases, child_conn))
    process.start()
    process.join(CODE_EXEC_TIMEOUT_SECONDS)
    if process.is_alive():
        process.terminate()
        process.join(1)
        if process.is_alive():
            process.kill()
            process.join()
        try:
            parent_conn.close()
        except Exception:
            pass
        return 0.0, [f"code evaluation timed out after {CODE_EXEC_TIMEOUT_SECONDS:g}s"]
    try:
        passed, notes = parent_conn.recv()
    except (EOFError, OSError):
        return 0.0, [f"code evaluation worker exited with status {process.exitcode}"]
    finally:
        try:
            parent_conn.close()
        except Exception:
            pass
    return passed / len(cases), notes


def evaluate_code(task: Task, output: str) -> tuple[dict[str, float], list[str], bool]:
    code = extract_python_code(output)
    notes: list[str] = []
    syntax, syntax_notes = score_code_syntax(code)
    notes.extend(syntax_notes)
    if syntax == 0.0:
        metrics = {
            "syntax_correctness": 0.0,
            "spec_adherence": 0.0,
            "logical_consistency": 0.0,
            "overall": 0.0,
        }
        return metrics, notes, False
    spec_ok = 1.0 if f"def {task.spec['function']}(" in code else 0.0
    if spec_ok == 0.0:
        notes.append(f"missing required signature def {task.spec['function']}(")
    consistency, case_notes = _run_cases(code, task.spec)
    notes.extend(case_notes)
    overall = round((syntax + spec_ok + consistency) / 3, 4)
    metrics = {
        "syntax_correctness": round(syntax, 4),
        "spec_adherence": round(spec_ok, 4),
        "logical_consistency": round(consistency, 4),
        "overall": overall,
    }
    return metrics, notes, overall >= 0.999

# ---------- prose evaluation ----------

_WORD_RE = re.compile(r"[A-Za-z']+")
_SENTENCE_RE = re.compile(r"[^.!?]+[.!?]?")

STOPWORDS = {
    "the", "a", "an", "and", "or", "but", "to", "of", "in", "on", "for", "with", "at", "by",
    "from", "as", "is", "was", "were", "be", "been", "it", "its", "that", "this", "these",
    "those", "into", "their", "there", "they", "he", "she", "his", "her", "them", "you", "we",
    "i", "had", "have", "has", "not", "so", "than", "then", "up", "down", "out", "over", "under",
}


def _words(text: str) -> list[str]:
    return [w.lower() for w in _WORD_RE.findall(text)]


def _sentences(text: str) -> list[str]:
    parts = [p.strip() for p in _SENTENCE_RE.findall(text) if p.strip()]
    return [p for p in parts if re.search(r"[A-Za-z]", p)]


def _clamp01(x: float) -> float:
    return max(0.0, min(1.0, x))


def score_semantic_coherence(task: Task, text: str) -> tuple[float, list[str]]:
    words = _words(text)
    sents = _sentences(text)
    spec = task.spec
    notes: list[str] = []
    score = 0.0
    parts = 0

    # length fitness
    n = len(words)
    parts += 1
    lo, hi = spec.get("min_words", 0), spec.get("max_words", 10**6)
    if lo <= n <= hi:
        score += 1.0
    else:
        dist = (lo - n) if n < lo else (n - hi)
        score += _clamp01(1.0 - dist / max(lo, 1))
        notes.append(f"word count {n} outside [{lo},{hi}]")

    # required words / structural markers present
    required = spec.get("required_words", [])
    if required:
        parts += 1
        found = sum(1 for w in required if re.search(rf"\b{re.escape(w)}\b", text, re.IGNORECASE))
        score += found / len(required)
        missing = [w for w in required if not re.search(rf"\b{re.escape(w)}\b", text, re.IGNORECASE)]
        if missing:
            notes.append(f"missing required words: {missing}")

    # sentence structure sanity
    parts += 1
    if sents:
        avg = n / len(sents)
        # coherent range: 6..35 words/sentence
        if 6 <= avg <= 35:
            score += 1.0
        else:
            score += _clamp01(1.0 - min(abs(avg - 20), 20) / 20)
            notes.append(f"avg sentence length {avg:.1f} out of comfort range")
    else:
        notes.append("no sentences detected")

    # task-specific structural markers (claim/reasons/cta)
    for key in ("claim_markers", "reason_markers", "cta_markers"):
        markers = spec.get(key, [])
        if not markers:
            continue
        parts += 1
        if key == "claim_markers":
            first = sents[0].lower() if sents else text.lower()[:120]
            ok = any(m in first for m in markers)
        elif key == "cta_markers":
            last = sents[-1].lower() if sents else text.lower()[-120:]
            ok = any(m in last for m in markers)
        else:
            low = text.lower()
            hits = sum(1 for m in markers if m in low)
            ok = hits >= 2
        score += 1.0 if ok else 0.0
        if not ok:
            notes.append(f"missing {key.replace('_', ' ')}")

    return round(score / max(parts, 1), 4), notes


def score_stylistic_nuance(task: Task, text: str) -> tuple[float, list[str]]:
    spec = task.spec
    words = _words(text)
    sents = _sentences(text)
    notes: list[str] = []
    score = 0.0
    parts = 0

    # sentence length variation (nuance signal)
    parts += 1
    lens = [len(_words(s)) for s in sents if _words(s)]
    if len(lens) >= 2:
        stdev = statistics.pstdev(lens)
        # some variation is good; 2..12 is healthy for short prose
        score += _clamp01(stdev / 5.0)
        if stdev < 1.5:
            notes.append("low sentence-length variation")
    else:
        notes.append("too few sentences for style variation")

    # short sentence requirement
    max_short = spec.get("max_short_sentence_words")
    if max_short:
        parts += 1
        ok = any(len(_words(s)) <= max_short for s in sents)
        score += 1.0 if ok else 0.0
        if not ok:
            notes.append(f"no short sentence <= {max_short} words")

    # metaphor / figurative markers
    metaphor_markers = spec.get("metaphor_markers", [])
    if metaphor_markers:
        parts += 1
        low = " " + text.lower() + " "
        hits = sum(1 for m in metaphor_markers if m.lower() in low)
        score += 1.0 if hits >= 1 else 0.0
        if hits == 0:
            notes.append("no metaphor/figurative marker detected")

    # tone markers
    tone_markers = spec.get("tone_markers", [])
    if tone_markers:
        parts += 1
        low = text.lower()
        hits = sum(1 for m in tone_markers if re.search(rf"\b{re.escape(m)}\b", low))
        score += _clamp01(hits / 2)  # 2+ markers = full credit
        if hits == 0:
            notes.append("no tone markers detected")

    # sensory coverage
    sense_groups = spec.get("sense_groups", {})
    if sense_groups:
        parts += 1
        low = text.lower()
        covered = 0
        for sense, markers in sense_groups.items():
            if any(re.search(rf"\b{re.escape(m)}\b", low) for m in markers):
                covered += 1
        score += _clamp01(covered / 3)  # 3 senses = full credit
        if covered < 3:
            notes.append(f"only {covered} sensory categories detected")

    # lexical richness proxy
    parts += 1
    content = [w for w in words if w not in STOPWORDS and len(w) > 2]
    if content:
        ttr = len(set(content)) / len(content)
        score += _clamp01((ttr - 0.35) / 0.35)  # 0.35..0.70 scales up
    else:
        notes.append("no content words")

    return round(score / max(parts, 1), 4), notes


def score_linguistic_diversity(task: Task, text: str) -> tuple[float, list[str]]:
    words = _words(text)
    notes: list[str] = []
    if not words:
        return 0.0, ["empty output"]

    content = [w for w in words if w not in STOPWORDS and len(w) > 2]
    if not content:
        return 0.0, ["no content words"]

    ttr = len(set(content)) / len(content)
    # repetition penalty: max frequency of any content word
    freq: dict[str, int] = {}
    for w in content:
        freq[w] = freq.get(w, 0) + 1
    max_rep = max(freq.values())
    rep_ratio = max_rep / len(content)
    rep_penalty = _clamp01(1.0 - max(0.0, rep_ratio - 0.08) / 0.25)

    # hapax ratio (words seen once) as nuance signal
    hapax = sum(1 for v in freq.values() if v == 1)
    hapax_ratio = hapax / len(freq) if freq else 0.0

    score = 0.45 * _clamp01(ttr / 0.7) + 0.35 * rep_penalty + 0.20 * _clamp01(hapax_ratio / 0.8)
    if max_rep > 4:
        top = [w for w, c in freq.items() if c == max_rep][:3]
        notes.append(f"high repetition: {top} x{max_rep}")
    if ttr < 0.45:
        notes.append(f"low type-token ratio {ttr:.2f}")
    return round(_clamp01(score), 4), notes


def evaluate_prose(task: Task, output: str) -> tuple[dict[str, float], list[str], bool]:
    text = output.strip()
    notes: list[str] = []
    if not text:
        return {
            "semantic_coherence": 0.0,
            "stylistic_nuance": 0.0,
            "linguistic_diversity": 0.0,
            "overall": 0.0,
        }, ["empty output"], False

    coherence, n1 = score_semantic_coherence(task, text)
    nuance, n2 = score_stylistic_nuance(task, text)
    diversity, n3 = score_linguistic_diversity(task, text)
    notes.extend(n1 + n2 + n3)
    overall = round((coherence + nuance + diversity) / 3, 4)
    metrics = {
        "semantic_coherence": coherence,
        "stylistic_nuance": nuance,
        "linguistic_diversity": diversity,
        "overall": overall,
    }
    # pass threshold is intentionally moderate: this is a comparative benchmark.
    return metrics, notes, overall >= 0.55

# ---------- runner ----------

def _load_api_key(explicit: str | None) -> str:
    if explicit:
        return explicit
    return os.environ.get("AIROUTER_API_KEY", "")


def stream_once(url: str, api_key: str, model: str, prompt: str, max_tokens: int,
                timeout: float, system: str | None = None) -> tuple[str, Perf]:
    messages = []
    if system:
        messages.append({"role": "system", "content": system})
    messages.append({"role": "user", "content": prompt})
    payload = json.dumps({
        "model": model,
        "max_tokens": max_tokens,
        "stream": True,
        "messages": messages,
    }).encode()
    headers = {"Content-Type": "application/json"}
    if api_key:
        headers["Authorization"] = f"Bearer {api_key}"
    req = urllib.request.Request(url, data=payload, headers=headers)

    started = time.perf_counter()
    ttft: float | None = None
    chunks: list[dict] = []
    usage: dict[str, Any] = {}

    with urllib.request.urlopen(req, timeout=timeout) as resp:
        if resp.status != 200:
            raise RuntimeError(f"HTTP {resp.status}")
        for raw in resp:
            line = raw.decode("utf-8", "replace").strip()
            if not line.startswith("data:"):
                continue
            data = line[6:].strip()
            if data == "[DONE]":
                break
            try:
                obj = json.loads(data)
            except json.JSONDecodeError:
                continue
            if obj.get("usage"):
                usage = obj["usage"]
            for choice in obj.get("choices") or []:
                delta = choice.get("delta") or {}
                if (delta.get("content") or delta.get("reasoning_content") or delta.get("reasoning")) and ttft is None:
                    ttft = (time.perf_counter() - started) * 1000
            chunks.append(obj)

    total_ms = (time.perf_counter() - started) * 1000
    text = _content_of(chunks)
    # estimate output tokens when usage missing
    completion_tokens = int(usage.get("completion_tokens") or 0)
    prompt_tokens = int(usage.get("prompt_tokens") or 0)
    out_tokens = completion_tokens or max(1, len(text) // 4)
    decode_window_s = max((total_ms - (ttft or 0.0)) / 1000.0, 0.001)
    tps = out_tokens / decode_window_s if out_tokens else 0.0
    perf = Perf(
        ttft_ms=round(ttft, 2) if ttft is not None else None,
        total_ms=round(total_ms, 2),
        output_tokens=out_tokens,
        tokens_per_sec=round(tps, 2),
        prompt_tokens=prompt_tokens,
        completion_tokens=completion_tokens,
    )
    return text, perf


def _content_of(chunks: list[dict]) -> str:
    out: list[str] = []
    for c in chunks:
        for choice in c.get("choices") or []:
            delta = choice.get("delta") or {}
            out.append(delta.get("content") or "")
    return "".join(out)


def evaluate_task(task: Task, output: str, perf: Perf, model: str) -> EvalResult:
    if task.domain == "code":
        metrics, notes, passed = evaluate_code(task, output)
    elif task.domain == "prose":
        metrics, notes, passed = evaluate_prose(task, output)
    else:
        raise ValueError(f"unknown domain: {task.domain}")
    return EvalResult(
        task_id=task.id,
        domain=task.domain,
        model=model,
        output=output,
        metrics=metrics,
        perf=perf,
        passed=passed,
        notes=notes,
    )


def dry_run_output(task: Task) -> str:
    """Deterministic placeholder outputs for --dry-run."""
    if task.id == "code-fizzbuzz":
        return (
            "def fizzbuzz(n):\n"
            "    out = []\n"
            "    for i in range(1, n+1):\n"
            "        if i % 15 == 0:\n"
            "            out.append('FizzBuzz')\n"
            "        elif i % 3 == 0:\n"
            "            out.append('Fizz')\n"
            "        elif i % 5 == 0:\n"
            "            out.append('Buzz')\n"
            "        else:\n"
            "            out.append(str(i))\n"
            "    return out\n"
        )
    if task.id == "code-json-transform":
        return (
            "def normalize_user(record):\n"
            "    name = (record['first_name'].strip() + ' ' + record['last_name'].strip()).strip()\n"
            "    age = int(record['age'])\n"
            "    return {'name': name, 'age': age, 'adult': age >= 18}\n"
        )
    if task.id == "code-bugfix":
        return (
            "def is_prime(n):\n"
            "    if n <= 1:\n"
            "        return False\n"
            "    for i in range(2, n):\n"
            "        if n % i == 0:\n"
            "            return False\n"
            "    return True\n"
        )
    if task.id == "prose-microstory":
        return (
            "The lighthouse keeper found a bottle wedged against the copper rail at dawn. "
            "Inside, a salt-stained note asked for forgiveness across the tide and the long years. "
            "He read it twice, then held it close and smiled in the quiet room. Wait. "
            "The whisper of waves carried the sender's name back to him through the dark, "
            "and he felt hope rise like new light over the water, certain that tomorrow would "
            "bring a gentle beginning again for both of them."
        )
    if task.id == "prose-scene":
        return (
            "Rain draped the night market like a dark curtain, and neon lanterns cast a "
            "shimmer across slick pavement. Vendors shouted over the clatter of woks while "
            "oil began to sizzle and steam rose in fragrant clouds. The aroma of spice and "
            "smoky skewers mixed with sweet fruit, and warm buns tasted savory in the damp air. "
            "I brushed a wet rail, felt its cold bite, and listened as patter and chatter "
            "wove a humming song through the glowing stalls. Soft puddles mirrored every color, "
            "and the buzz of the crowd felt alive around me."
        )
    if task.id == "prose-persuasion":
        return (
            "Public libraries should stay open late because they give people a safe, quiet "
            "place to learn after work or school. For example, students who share crowded "
            "homes can study there, and adults can use computers to apply for jobs or complete "
            "important forms. Also, late hours support shift workers whose schedules do not "
            "match daytime services, giving them equal access to books and tools. "
            "Keeping the doors open longer shows that a city values knowledge, opportunity, and "
            "community for everyone. Join your neighbors and urge local leaders to extend library "
            "hours now."
        )
    return ""


def run_benchmark(model: str, domains: list[str], url: str, api_key: str, *,
                  runs: int = 1, timeout: float = 120.0, dry_run: bool = False,
                  system: str | None = None) -> list[EvalResult]:
    results: list[EvalResult] = []
    selected = tasks_for(domains)
    for _ in range(runs):
        for task in selected:
            if dry_run:
                output = dry_run_output(task)
                perf = Perf(ttft_ms=5.0, total_ms=20.0, output_tokens=max(1, len(output) // 4),
                            tokens_per_sec=200.0)
            else:
                output, perf = stream_once(url, api_key, model, task.prompt, task.max_tokens, timeout, system)
            results.append(evaluate_task(task, output, perf, model))
    return results

# ---------- aggregation & reporting ----------

def _mean(values: list[float]) -> float:
    if not values:
        return 0.0
    return round(statistics.fmean(values), 4)


def aggregate(results: list[EvalResult]) -> list[DomainAggregate]:
    by_domain: dict[str, list[EvalResult]] = {}
    for r in results:
        by_domain.setdefault(r.domain, []).append(r)
    aggs: list[DomainAggregate] = []
    for domain, rows in by_domain.items():
        metric_keys = sorted({k for r in rows for k in r.metrics})
        metrics = {k: _mean([r.metrics.get(k, 0.0) for r in rows]) for k in metric_keys}
        perf = {
            "ttft_ms_mean": _mean([r.perf.ttft_ms for r in rows if r.perf.ttft_ms is not None]),
            "total_ms_mean": _mean([r.perf.total_ms for r in rows]),
            "output_tokens_mean": _mean([float(r.perf.output_tokens) for r in rows]),
            "tokens_per_sec_mean": _mean([r.perf.tokens_per_sec for r in rows]),
        }
        aggs.append(DomainAggregate(domain=domain, runs=len(rows), metrics=metrics, perf=perf))
    return aggs


def compare_domains(aggs: list[DomainAggregate]) -> dict[str, Any]:
    by = {a.domain: a for a in aggs}
    out: dict[str, Any] = {"domains": list(by.keys())}
    if "code" in by and "prose" in by:
        out["overall_delta_code_minus_prose"] = round(
            by["code"].metrics.get("overall", 0.0) - by["prose"].metrics.get("overall", 0.0), 4
        )
        out["tokens_per_sec_delta_code_minus_prose"] = round(
            by["code"].perf.get("tokens_per_sec_mean", 0.0) - by["prose"].perf.get("tokens_per_sec_mean", 0.0), 4
        )
    return out


def format_table(results: list[EvalResult], aggs: list[DomainAggregate]) -> str:
    lines: list[str] = []
    lines.append("Per-task results")
    header = f"{'domain':<8} {'task':<22} {'overall':>8} {'ttft_ms':>9} {'tok/s':>8} {'pass':>5}  notes"
    lines.append(header)
    lines.append("-" * len(header))
    for r in results:
        ttft = "" if r.perf.ttft_ms is None else f"{r.perf.ttft_ms:.0f}"
        note = "; ".join(r.notes[:2])
        lines.append(
            f"{r.domain:<8} {r.task_id:<22} {r.metrics.get('overall', 0):>8.3f} "
            f"{ttft:>9} {r.perf.tokens_per_sec:>8.1f} {str(r.passed):>5}  {note}"
        )
    lines.append("")
    lines.append("Domain aggregates")
    for a in aggs:
        lines.append(f"[{a.domain}] runs={a.runs}")
        for k, v in a.metrics.items():
            lines.append(f"  {k}: {v:.4f}")
        for k, v in a.perf.items():
            lines.append(f"  {k}: {v:.2f}")
    comp = compare_domains(aggs)
    if len(comp) > 1:
        lines.append("")
        lines.append("Cross-domain comparison")
        for k, v in comp.items():
            if k != "domains":
                lines.append(f"  {k}: {v}")
    return "\n".join(lines)


def format_markdown(results: list[EvalResult], aggs: list[DomainAggregate]) -> str:
    lines: list[str] = []
    lines.append("# Domain Benchmark Report")
    lines.append("")
    lines.append("## Per-task results")
    lines.append("")
    lines.append("| domain | task | overall | ttft_ms | tok/s | pass | notes |")
    lines.append("|---|---|---:|---:|---:|---:|---|")
    for r in results:
        ttft = "" if r.perf.ttft_ms is None else f"{r.perf.ttft_ms:.0f}"
        notes = "; ".join(r.notes[:2]).replace("|", "/")
        lines.append(
            f"| {r.domain} | {r.task_id} | {r.metrics.get('overall', 0):.3f} | "
            f"{ttft} | {r.perf.tokens_per_sec:.1f} | {r.passed} | {notes} |"
        )
    lines.append("")
    lines.append("## Domain aggregates")
    lines.append("")
    for a in aggs:
        lines.append(f"### {a.domain} (runs={a.runs})")
        lines.append("")
        lines.append("| metric | value |")
        lines.append("|---|---:|")
        for k, v in a.metrics.items():
            lines.append(f"| {k} | {v:.4f} |")
        for k, v in a.perf.items():
            lines.append(f"| {k} | {v:.2f} |")
        lines.append("")
    comp = compare_domains(aggs)
    if len(comp) > 1:
        lines.append("## Cross-domain comparison")
        lines.append("")
        lines.append("| metric | value |")
        lines.append("|---|---:|")
        for k, v in comp.items():
            if k != "domains":
                lines.append(f"| {k} | {v} |")
    return "\n".join(lines)


def format_json(results: list[EvalResult], aggs: list[DomainAggregate]) -> str:
    payload = {
        "results": [
            {
                "task_id": r.task_id,
                "domain": r.domain,
                "model": r.model,
                "metrics": r.metrics,
                "perf": asdict(r.perf),
                "passed": r.passed,
                "notes": r.notes,
                "output": r.output,
            }
            for r in results
        ],
        "aggregates": [
            {"domain": a.domain, "runs": a.runs, "metrics": a.metrics, "perf": a.perf}
            for a in aggs
        ],
        "comparison": compare_domains(aggs),
    }
    return json.dumps(payload, indent=2, ensure_ascii=False)


def format_csv(results: list[EvalResult]) -> str:
    buf = io.StringIO()
    metric_keys = sorted({k for r in results for k in r.metrics})
    fieldnames = ["domain", "task_id", "model", "passed", "ttft_ms", "total_ms", "output_tokens", "tokens_per_sec", *metric_keys, "notes"]
    w = csv.DictWriter(buf, fieldnames=fieldnames)
    w.writeheader()
    for r in results:
        row = {
            "domain": r.domain,
            "task_id": r.task_id,
            "model": r.model,
            "passed": r.passed,
            "ttft_ms": r.perf.ttft_ms,
            "total_ms": r.perf.total_ms,
            "output_tokens": r.perf.output_tokens,
            "tokens_per_sec": r.perf.tokens_per_sec,
            "notes": " | ".join(r.notes),
        }
        for k in metric_keys:
            row[k] = r.metrics.get(k)
        w.writerow(row)
    return buf.getvalue()


def render(fmt: str, results: list[EvalResult], aggs: list[DomainAggregate]) -> str:
    if fmt == "json":
        return format_json(results, aggs)
    if fmt == "markdown":
        return format_markdown(results, aggs)
    if fmt == "csv":
        return format_csv(results)
    if fmt == "table":
        return format_table(results, aggs)
    raise ValueError(f"unknown format: {fmt}")

# ---------- CLI ----------

def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--model", "-m", default="work", help="Model/profile name (default: work)")
    p.add_argument("--base", default=os.environ.get("AIROUTER_URL", DEFAULT_URL), help="Chat completions URL")
    p.add_argument("--api-key", default=None, help="Bearer token (default: $AIROUTER_API_KEY)")
    p.add_argument("--domains", nargs="+", default=list(DOMAINS), choices=list(DOMAINS), help="Domains to run")
    p.add_argument("--format", "-f", default="table", choices=["table", "json", "markdown", "csv"], help="Output format")
    p.add_argument("--runs", type=int, default=1, help="Runs per task (default: 1)")
    p.add_argument("--timeout", type=float, default=120.0, help="Per-request timeout seconds")
    p.add_argument("--system", default=None, help="Optional system message")
    p.add_argument("--dry-run", action="store_true", help="Use deterministic sample outputs (no network)")
    p.add_argument("--out", default=None, help="Write report to file instead of stdout")
    p.add_argument("--list-tasks", action="store_true", help="List tasks and exit")
    return p


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    domains = list(dict.fromkeys(args.domains))  # preserve order, dedupe

    if args.list_tasks:
        for t in tasks_for(domains):
            print(f"{t.domain}\t{t.id}\t{t.name}")
        return 0

    api_key = _load_api_key(args.api_key)
    if not args.dry_run and not api_key:
        # allow unauthenticated local gateways, but warn
        print("warning: AIROUTER_API_KEY not set; sending request without auth", file=sys.stderr)

    try:
        results = run_benchmark(
            model=args.model,
            domains=domains,
            url=args.base,
            api_key=api_key,
            runs=max(1, args.runs),
            timeout=args.timeout,
            dry_run=args.dry_run,
            system=args.system,
        )
    except (urllib.error.URLError, OSError, RuntimeError, ValueError) as e:
        print(f"benchmark failed: {e}", file=sys.stderr)
        return 1

    aggs = aggregate(results)
    report = render(args.format, results, aggs)

    if args.out:
        with open(args.out, "w", encoding="utf-8") as f:
            f.write(report)
            if not report.endswith("\n"):
                f.write("\n")
        print(f"wrote {args.out}", file=sys.stderr)
    else:
        print(report)

    # non-zero if every task failed (helps CI/smoke detect total failure)
    if results and not any(r.passed for r in results):
        return 2
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
