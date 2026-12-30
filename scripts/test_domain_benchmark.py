"""Tests for scripts/domain-benchmark.py multi-domain benchmark framework."""

from __future__ import annotations

import importlib.util
import io
import json
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parent.parent
SCRIPT = REPO / "scripts" / "domain-benchmark.py"


def _load():
    spec = importlib.util.spec_from_file_location("domain_benchmark", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    # dataclasses expects the module to be registered in sys.modules during exec.
    sys.modules[spec.name] = mod
    spec.loader.exec_module(mod)
    return mod


db = _load()


# ---------- task/registry ----------

def test_tasks_cover_both_domains():
    tasks = db.tasks_for(["code", "prose"])
    domains = {t.domain for t in tasks}
    assert domains == {"code", "prose"}
    assert len([t for t in tasks if t.domain == "code"]) >= 3
    assert len([t for t in tasks if t.domain == "prose"]) >= 3


def test_task_ids_unique():
    tasks = db.tasks_for(["code", "prose"])
    ids = [t.id for t in tasks]
    assert len(ids) == len(set(ids))


# ---------- code evaluation ----------

def test_code_eval_accepts_correct_fizzbuzz():
    task = [t for t in db.code_tasks() if t.id == "code-fizzbuzz"][0]
    out = db.dry_run_output(task)
    metrics, notes, passed = db.evaluate_code(task, out)
    assert passed is True
    assert metrics["syntax_correctness"] == 1.0
    assert metrics["spec_adherence"] == 1.0
    assert metrics["logical_consistency"] == 1.0
    assert metrics["overall"] == 1.0
    assert notes == []


def test_code_eval_catches_syntax_error():
    task = [t for t in db.code_tasks() if t.id == "code-fizzbuzz"][0]
    metrics, notes, passed = db.evaluate_code(task, "def fizzbuzz(n)\n  return [")
    assert passed is False
    assert metrics["syntax_correctness"] == 0.0
    assert metrics["overall"] == 0.0
    assert any("syntax error" in n.lower() for n in notes)


def test_code_eval_catches_wrong_logic():
    task = [t for t in db.code_tasks() if t.id == "code-bugfix"][0]
    # the buggy version from the prompt
    buggy = (
        "def is_prime(n):\n"
        "    if n <= 1:\n"
        "        return False\n"
        "    for i in range(2, n):\n"
        "        if n % i == 0:\n"
        "            return True\n"
        "    return False\n"
    )
    metrics, notes, passed = db.evaluate_code(task, buggy)
    assert metrics["syntax_correctness"] == 1.0
    assert metrics["spec_adherence"] == 1.0
    assert metrics["logical_consistency"] < 1.0
    assert passed is False
    assert any("case" in n for n in notes)


def test_code_eval_requires_function_name():
    task = [t for t in db.code_tasks() if t.id == "code-fizzbuzz"][0]
    out = "def wrong(n):\n    return []\n"
    metrics, notes, passed = db.evaluate_code(task, out)
    assert metrics["spec_adherence"] == 0.0
    assert passed is False
    assert any("missing" in n.lower() for n in notes)


def test_extract_python_code_from_fence():
    text = "Here you go:\n```python\ndef f():\n    return 1\n```\nThanks"
    assert db.extract_python_code(text) == "def f():\n    return 1"


# ---------- prose evaluation ----------

def test_prose_eval_accepts_good_microstory():
    task = [t for t in db.prose_tasks() if t.id == "prose-microstory"][0]
    out = db.dry_run_output(task)
    metrics, notes, passed = db.evaluate_prose(task, out)
    assert passed is True
    assert metrics["semantic_coherence"] > 0.6
    assert metrics["stylistic_nuance"] > 0.4
    assert metrics["linguistic_diversity"] > 0.4
    assert metrics["overall"] >= 0.55


def test_prose_eval_flags_missing_constraints():
    task = [t for t in db.prose_tasks() if t.id == "prose-microstory"][0]
    out = "He found a bottle. It was nice. The end."
    metrics, notes, passed = db.evaluate_prose(task, out)
    assert passed is False
    assert metrics["semantic_coherence"] < 0.8
    assert any("missing required words" in n.lower() for n in notes)


def test_prose_eval_empty_output():
    task = db.prose_tasks()[0]
    metrics, notes, passed = db.evaluate_prose(task, "")
    assert passed is False
    assert metrics["overall"] == 0.0
    assert notes


def test_prose_diversity_penalizes_repetition():
    task = db.prose_tasks()[0]
    repetitive = "word " * 120
    diverse = db.dry_run_output([t for t in db.prose_tasks() if t.id == "prose-scene"][0])
    r_score, _ = db.score_linguistic_diversity(task, repetitive)
    d_score, _ = db.score_linguistic_diversity(task, diverse)
    assert d_score > r_score


# ---------- runner / aggregation / formats ----------

def test_dry_run_benchmark_produces_results_for_all_tasks():
    results = db.run_benchmark("fake-model", ["code", "prose"], db.DEFAULT_URL, "", dry_run=True)
    assert len(results) == len(db.tasks_for(["code", "prose"]))
    assert all(r.model == "fake-model" for r in results)
    assert {r.domain for r in results} == {"code", "prose"}
    # dry-run reference outputs should pass
    assert all(r.passed for r in results)


def test_aggregate_computes_per_domain_means():
    results = db.run_benchmark("m", ["code", "prose"], db.DEFAULT_URL, "", dry_run=True)
    aggs = db.aggregate(results)
    by = {a.domain: a for a in aggs}
    assert set(by) == {"code", "prose"}
    for a in aggs:
        assert a.runs > 0
        assert 0.0 <= a.metrics["overall"] <= 1.0
        assert "tokens_per_sec_mean" in a.perf
        assert "ttft_ms_mean" in a.perf


def test_compare_domains_reports_deltas():
    results = db.run_benchmark("m", ["code", "prose"], db.DEFAULT_URL, "", dry_run=True)
    aggs = db.aggregate(results)
    comp = db.compare_domains(aggs)
    assert "overall_delta_code_minus_prose" in comp
    assert "tokens_per_sec_delta_code_minus_prose" in comp


def test_format_json_round_trips():
    results = db.run_benchmark("m", ["code", "prose"], db.DEFAULT_URL, "", dry_run=True)
    aggs = db.aggregate(results)
    payload = json.loads(db.format_json(results, aggs))
    assert "results" in payload and "aggregates" in payload and "comparison" in payload
    assert len(payload["results"]) == len(results)
    domains = {a["domain"] for a in payload["aggregates"]}
    assert domains == {"code", "prose"}
    # per-result has domain-specific metrics
    code = [r for r in payload["results"] if r["domain"] == "code"][0]
    prose = [r for r in payload["results"] if r["domain"] == "prose"][0]
    assert "syntax_correctness" in code["metrics"]
    assert "semantic_coherence" in prose["metrics"]


def test_format_markdown_has_sections():
    results = db.run_benchmark("m", ["code", "prose"], db.DEFAULT_URL, "", dry_run=True)
    aggs = db.aggregate(results)
    md = db.format_markdown(results, aggs)
    assert "# Domain Benchmark Report" in md
    assert "## Per-task results" in md
    assert "## Domain aggregates" in md
    assert "## Cross-domain comparison" in md
    assert "syntax_correctness" in md
    assert "semantic_coherence" in md


def test_format_csv_has_header_and_rows():
    results = db.run_benchmark("m", ["code", "prose"], db.DEFAULT_URL, "", dry_run=True)
    out = db.format_csv(results)
    lines = [l for l in out.strip().splitlines() if l.strip()]
    assert lines[0].startswith("domain,task_id,model,")
    assert len(lines) == 1 + len(results)
    assert "syntax_correctness" in lines[0]
    assert "semantic_coherence" in lines[0]


def test_format_table_contains_domains():
    results = db.run_benchmark("m", ["code", "prose"], db.DEFAULT_URL, "", dry_run=True)
    aggs = db.aggregate(results)
    table = db.format_table(results, aggs)
    assert "Per-task results" in table
    assert "Domain aggregates" in table
    assert "[code]" in table
    assert "[prose]" in table


# ---------- CLI ----------

def test_cli_dry_run_json(capsys):
    rc = db.main(["--model", "demo", "--dry-run", "--format", "json"])
    assert rc == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["comparison"]["domains"] == ["code", "prose"]


def test_cli_list_tasks(capsys):
    rc = db.main(["--list-tasks", "--domains", "code"])
    assert rc == 0
    out = capsys.readouterr().out
    assert "code-fizzbuzz" in out
    assert "prose-microstory" not in out


def test_cli_unknown_format_rejected():
    with pytest.raises(SystemExit):
        db.main(["--format", "xml"])


def test_cli_dry_run_markdown_to_file(tmp_path, capsys):
    out = tmp_path / "report.md"
    rc = db.main(["--dry-run", "--format", "markdown", "--out", str(out)])
    assert rc == 0
    text = out.read_text()
    assert "Domain Benchmark Report" in text
    err = capsys.readouterr().err
    assert "wrote" in err
