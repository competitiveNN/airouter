"""Output formatting for fetched model records."""

from __future__ import annotations

import csv
import json
import sys
from datetime import UTC, datetime
from pathlib import Path


def output_json(data: list[dict], path: str | None) -> None:
    out = json.dumps(data, indent=2)
    if path:
        Path(path).write_text(out)
        print(f"Saved {len(data)} records to {path}", file=sys.stderr)
    else:
        print(out)


def output_csv(data: list[dict], path: str | None) -> None:
    if not data:
        return

    flat = []
    for d in data:
        caps = d.get("capabilities", {})
        pricing = d.get("pricing", {})
        row = {
            "id": d.get("id"),
            "provider": d.get("provider"),
            "context_length": d.get("context_length"),
            "intelligence": d.get("intelligence"),
            "intelligence_source": d.get("intelligence_source"),
            "intelligence_note": d.get("intelligence_note"),
            "released": d.get("released"),
            "elo": d.get("elo"),
            "elo_votes": d.get("elo_votes"),
            "pricing_input": pricing.get("input"),
            "pricing_output": pricing.get("output"),
            "pricing_cache_read": pricing.get("cache_read"),
            "pricing_cache_write": pricing.get("cache_write"),
            "reasoning": caps.get("reasoning"),
            "vision": caps.get("vision"),
            "modalities": "|".join(caps.get("modalities", [])) if caps.get("modalities") else "",
            "tool_calling": caps.get("tool_calling"),
            "capability_source": caps.get("capability_source"),
            "open_weights": caps.get("open_weights"),
            "source": d.get("source"),
            "fetched_at": d.get("fetched_at"),
        }
        flat.append(row)

    fieldnames = list(flat[0].keys())
    out_io = sys.stdout if path is None else open(path, "w", newline="")
    try:
        writer = csv.DictWriter(out_io, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(flat)
        if path:
            print(f"Saved {len(data)} records to {path}", file=sys.stderr)
    finally:
        if path:
            out_io.close()


def output_table(data: list[dict]) -> None:
    if not data:
        print("No records")
        return

    # Dynamically size the id column from the actual model slugs,
    # with the provider column as the next widest.
    id_width = max(len(d.get("id", "")) for d in data)
    id_width = max(id_width, len("id"))  # at least header width
    cols = [
        ("id", id_width),
        ("provider", 16),
        ("released", 12),
        ("intelligence", 12),
        ("elo", 8),
        ("ctx", 10),
        ("reason", 6),
        ("vision", 6),
        ("modalities", 18),
        ("cap_src", 20),
    ]

    header = " | ".join(f"{name:<{w}}" for name, w in cols)
    print(header)
    print("-" * len(header))

    for d in data:
        caps = d.get("capabilities", {})
        ctx_val = d.get("context_length", 0) or 0
        ctx_disp = f"{ctx_val:,}" if ctx_val else "-"

        release_val = d.get("released")
        if release_val is not None:
            # Unix timestamps (Kilo/OpenCode carry full precision) -> YYYY-MM-DD.
            # Strings pass through unchanged ("YYYY-MM" for NVIDIA NIM marklists,
            # "YYYY-MM-DD" for AA enrichment).
            if isinstance(release_val, (int, float)) and release_val > 0:
                try:
                    dt = datetime.fromtimestamp(release_val, tz=UTC)
                    release_disp = dt.strftime("%Y-%m-%d")
                except (ValueError, OSError):
                    release_disp = str(release_val)
            else:
                release_disp = str(release_val)
        else:
            release_disp = "-"

        intelligence_val = d.get("intelligence")
        intelligence_disp = f"{intelligence_val:.1f}" if intelligence_val is not None else "-"

        elo_val = d.get("elo")
        elo_disp = f"{elo_val:.0f}" if elo_val is not None else "-"

        modalities = caps.get("modalities") or []
        mod_disp = "|".join(modalities) if modalities else "-"
        if len(mod_disp) > 18:
            mod_disp = mod_disp[:15] + "..."

        cap_src = caps.get("capability_source", "-")
        if len(cap_src) > 20:
            cap_src = cap_src[:17] + "..."

        row = [
            d.get("id", ""),
            d.get("provider", ""),
            release_disp,
            intelligence_disp,
            elo_disp,
            ctx_disp,
            "Y" if caps.get("reasoning") else "N",
            "Y" if caps.get("vision") else "N",
            mod_disp,
            cap_src,
        ]
        print(" | ".join(f"{v:<{w}}" for (_, w), v in zip(cols, row, strict=True)))
