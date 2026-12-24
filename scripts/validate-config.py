#!/usr/bin/env python3
"""Validate airouter config.yaml structure after a model sync."""

import math
import re
import sys

import yaml


def _bad_protocol(ep: dict) -> bool:
    """Whether an endpoint declares a `protocol:` the router would not honour.

    Presence, not truthiness: `protocol:` with no value parses to None, which is
    indistinguishable from an absent field by value alone, and a field with no
    value is a claim with no content. config.go's protocolFor maps anything it
    does not recognise to chat, so both a typo and an empty value produce a file
    that says one thing and routes another.

    The Command Code spellings are legal only on a commandcode provider: the
    router posts them to the provider's /v1/generate envelope, so a chat
    provider declaring one would ship that envelope to a host that never asked
    for it. Provider-gated here (and in check-rules.py) so the two checks agree.
    """
    if "protocol" not in ep:
        return False
    value = ep.get("protocol")
    if value is None:
        return True
    v = str(value).strip().lower()
    if v in ("chat", "responses"):
        return False
    provider = str(ep.get("provider", ""))
    return not (provider.startswith("commandcode")
                and v in ("commandcode", "command-code", "cc"))


def main() -> int:
    try:
        with open("config.yaml") as f:
            cfg = yaml.safe_load(f)
    except (OSError, yaml.YAMLError) as e:
        print(f"FAIL: cannot read/parse config.yaml: {e}")
        return 1

    providers = cfg.get("providers", {})
    models = cfg.get("models", {})
    problems: list[str] = []
    warnings: list[str] = []

    if not providers:
        problems.append("no providers configured")

    # The gateway's LogicalModels is exactly [smart work fast large]. A key
    # outside that set parses fine but is permanently unroutable —
    # /v1/chat/completions answers "Unknown model". The nightly maki sync
    # added a `test:` profile this way before it was caught, so reject any
    # extra profile at the validation step, where it is cheap to fix.
    extra = set(models) - {"smart", "work", "fast", "large"}
    if extra:
        problems.append(
            f"unroutable profile(s) {sorted(extra)}: models may only contain "
            "smart/work/fast/large (see LogicalModels in config.go)"
        )

    # Models that the opencode key provably cannot serve, with the reason each
    # one fails. Listing such a model in a chain costs a guaranteed round trip
    # per request that reaches it.
    #
    # MEASURED 2026-10-02 with an AGENT-SHAPED request -- stream:true, a tools
    # array carrying both `bash` and `read`, and the full client-attribution
    # header set. The shape matters, and getting it wrong is exactly how this
    # list came to be wrong in the first place.
    #
    # The previous version held 11 models, justified by "verified 2026-09-29:
    # 11 of 12 return 403 FreeTierError". That verification used a BARE probe
    # -- no stream, no tools -- and a bare probe is rejected by opencode's
    # free-tier gate REGARDLESS of whether the model is entitled. Re-measured
    # with the correct shape, 6 of those 11 answer HTTP 200:
    #
    #   big-pickle, mimo-v2.5-free, mimo-v2.6-flash-free,
    #   longcat-2.5-preview-free, nemotron-3-ultra-free, nemotron-3.5-lightning-free
    #
    # They were being blocked out of every chain, and because the generator
    # keeps emitting them (correctly -- they ARE available) the nightly sync
    # then failed validation and restored the previous config, so the model list
    # could never update at all. One wrong list froze the whole pipeline.
    #
    # The same bare-probe defect was fixed in fetch-free-models.py by 8edfffb;
    # this copy of it survived there.
    #
    # Note the failures below are NOT all 403. Three refuse the protocol
    # outright and one has been removed upstream, so the reason is recorded per
    # model rather than asserted as a blanket FreeTierError.
    # Only models that refuse BOTH shapes are dead. The gateway speaks
    # /chat/completions and /responses and switches between them on an explicit
    # "does not support this protocol" refusal, so a model that answers on
    # either one is usable and must not be blocked.
    OPENCODE_DEAD_MODELS = {
        "jev-1.13-free": "400 ModelProtocolUnsupported on both",
        "deepseek-v4-flash-free": "400 Model is unavailable on both",
        "ling-3.0-flash-fin-free": "404 on chat; 400 ProtocolUnsupported on /responses",
        "fledge-alpha-free": "403, not available in this region, on both",
    }
    for name, mc in models.items():
        for i, ep in enumerate((mc or {}).get("chain") or []):
            if str(ep.get("provider", "")).startswith("opencode"):
                reason = OPENCODE_DEAD_MODELS.get(ep.get("model"))
                if reason:
                    problems.append(
                        f"{name}[{i}]: opencode/{ep['model']} answers {reason} "
                        "and can never serve traffic"
                    )

    # models.*.chain[].priority_boost mirrors config.go's per-endpoint
    # validation: a fixed offset added to the live score, 0/omitted is
    # neutral, range [-1000, 1000], finite. The daemon refuses a bad value
    # at load; this mirror keeps the sync gate refusing the same file first.
    MAX_PRIORITY_BOOST = 1000.0
    for name, mc in models.items():
        for i, ep in enumerate((mc or {}).get("chain") or []):
            pb = ep.get("priority_boost")
            if pb is None:
                continue
            if isinstance(pb, bool) or not isinstance(pb, (int, float)):
                problems.append(
                    f"{name}[{i}] priority_boost must be a number, got {pb!r}")
            elif not math.isfinite(pb) or pb < -MAX_PRIORITY_BOOST or pb > MAX_PRIORITY_BOOST:
                problems.append(
                    f"{name}[{i}] priority_boost {pb!r} is out of range "
                    f"[{int(-MAX_PRIORITY_BOOST)}, {int(MAX_PRIORITY_BOOST)}]"
                )

    # Provider groups: models from these sources must appear on every provider
    # in their group (same model id, consecutive entries) so a rate-limited
    # key falls through to the next key on the same model.
    provider_groups: dict[str, tuple[str, ...]] = {
        "nvidia-nim": ("nvidia", "nvidia2", "nvidia3"),
        "google-ai-studio": ("gemini", "gemini2", "gemini3", "gemini4",
                             "gemini5"),
        "commandcode": ("commandcode", "commandcode2"),
    }

    for name in ("smart", "work", "fast", "large"):
        if name not in models:
            problems.append(f"missing profile {name}")
            continue
        chain = models[name].get("chain") or []
        if not chain:
            problems.append(f"{name}: empty chain")
            continue
        for i, ep in enumerate(chain):
            provider = ep.get("provider")
            if provider not in providers:
                problems.append(f"{name}[{i}]: unknown provider {provider!r}")
            if not ep.get("model"):
                problems.append(f"{name}[{i}]: missing model")
            vision = ep.get("vision")
            if vision is not None and not isinstance(vision, bool):
                problems.append(f"{name}[{i}]: vision must be a boolean, got {vision!r}")
            # The wire shape. Not a style rule: config.go's protocolFor maps
            # anything it does not recognise to chat, so a typo here is a file
            # that says `responses` while the router posts to /chat/completions.
            if _bad_protocol(ep):
                problems.append(
                    f"{name}[{i}]: protocol must be 'chat' or 'responses' -- or "
                    f"'commandcode' on a commandcode provider -- got "
                    f"{ep.get('protocol')!r} (config.go falls back to chat for "
                    f"anything else, so the file would claim a shape the router "
                    f"ignores)"
                )

        last_model = chain[-1].get("model")
        # Only the `work` profile carries an auto-router as its trailing entry;
        # the others exhaust their concrete endpoints and fall through to another
        # profile, so their last entry is an ordinary model. In particular `fast`
        # holds small models only and must never terminate on the router.
        if name == "work" and last_model not in ("big-pickle"):
            problems.append(
                f"{name}: last chain entry must be big-pickle, got {last_model!r}"
            )
        elif name != "work" and last_model in ("big-pickle"):
            problems.append(
                f"{name}: last chain entry is big-pickle, which belongs to the work "
                f"profile only"
            )

        # Enforce provider-group completeness: if a model from a grouped
        # source appears on any provider in the group, it must appear on
        # ALL providers in that group (same model id) so rate-limit
        # fallback has a sibling key to fall through to.
        for source, group in provider_groups.items():
            active = tuple(p for p in group if p in providers)
            if len(active) <= 1:
                continue
            # Map provider -> set of model ids used in this chain
            prov_models: dict[str, set[str]] = {p: set() for p in active}
            for ep in chain:
                prov = ep.get("provider", "")
                if prov in prov_models:
                    mid = ep.get("model", "")
                    if mid not in ("big-pickle"):
                        prov_models[prov].add(mid)
            # Union of all model ids across the group
            all_models: set[str] = set()
            for mids in prov_models.values():
                all_models.update(mids)
            if not all_models:
                continue
            # Every active provider in the group must carry the full set
            for prov, mids in prov_models.items():
                missing = all_models - mids
                if missing:
                    problems.append(
                        f"{name}: {source} provider {prov} missing model(s) "
                        f"{sorted(missing)} present on other {source} provider(s)"
                    )

    # preferences.max_label_cardinality bounds the metrics label registry.
    # Out of range is rejected here, at config time, because the Go loader
    # silently falls back to the default — a mistyped cap would otherwise look
    # like it took effect while the per-endpoint series quietly aggregate into
    # __overflow__ (or, worse, stay at the default and the operator concludes the
    # setting is broken). Keep these bounds in sync with minLabelValues /
    # maxAllowedLabels in metrics.go; TestValidateConfigRangeMatchesGo asserts it.
    MIN_LABEL_CARDINALITY = 16
    MAX_LABEL_CARDINALITY = 65536
    prefs = cfg.get("preferences") or {}
    cap = prefs.get("max_label_cardinality")
    if cap is not None:
        if not isinstance(cap, int) or isinstance(cap, bool):
            problems.append(
                f"preferences.max_label_cardinality must be an integer, got {cap!r}"
            )
        elif not (MIN_LABEL_CARDINALITY <= cap <= MAX_LABEL_CARDINALITY):
            problems.append(
                f"preferences.max_label_cardinality must be between "
                f"{MIN_LABEL_CARDINALITY} and {MAX_LABEL_CARDINALITY}, got {cap}"
            )

    # preferences.top_k_jitter is the width of the elite tier a brand-new
    # session's first pick is spread across. TopKJitterValue clamps anything
    # outside [minTopK, maxTopK], so a copy-paste typo (0, 99, or a string)
    # would silently route differently from the file while looking honoured;
    # reject it at config time instead. Keep these bounds in sync with
    # minTopK / maxTopK in priority.go.
    MIN_TOP_K_JITTER = 1
    MAX_TOP_K_JITTER = 16
    top_k = prefs.get("top_k_jitter")
    if top_k is not None:
        if not isinstance(top_k, int) or isinstance(top_k, bool):
            problems.append(
                f"preferences.top_k_jitter must be an integer, got {top_k!r}"
            )
        elif not (MIN_TOP_K_JITTER <= top_k <= MAX_TOP_K_JITTER):
            problems.append(
                f"preferences.top_k_jitter must be between "
                f"{MIN_TOP_K_JITTER} and {MAX_TOP_K_JITTER}, got {top_k}"
            )

    # providers[].max_interruption shortens that provider's interruption
    # window but can never widen it past maxSessionInterruption (60s), the
    # hard client contract. A value BELOW the 30s floor is NOT an error: the
    # value is an explicit operator ceiling ("give up on this provider
    # quickly"), it ends ONE attempt, and that attempt's deadline is never
    # shown to the client. Values are Go durations ("10s", "5m", ...).
    _DUR = re.compile(r"^(\d+)(\.\d+)?(ns|us|µs|ms|s|m|h)$")
    _DUR_COMPOUND = re.compile(
        r"^(?:(\d+)(\.\d+)?(ns|us|µs|ms|s|m|h))+$")
    MAX_INTER_SECONDS = 60.0
    _UNIT_MULT = {"ns": 1e-9, "us": 1e-6, "µs": 1e-6, "ms": 1e-3, "s": 1.0,
                  "m": 60.0, "h": 3600.0}


    def _dur_seconds(v):
        if not isinstance(v, str):
            return None, "must be a string duration (e.g. \"10s\")"
        s = v.strip()
        if s == "0":
            return 0.0, None
        m = _DUR.match(s)
        if m:
            num = float(m.group(1)) + (float(m.group(2)) if m.group(2) else 0.0)
            return num * _UNIT_MULT[m.group(3)], None
        # Go durations compound ("1m30s", "1h0m0s"): the daemon's
        # time.ParseDuration accepts them and the generated config emits
        # them (1m0s), so the mirror must too.
        if _DUR_COMPOUND.match(s):
            total = 0.0
            for mm in re.finditer(r"(\d+)(\.\d+)?(ns|us|µs|ms|s|m|h)", s):
                num = float(mm.group(1)) + (float(mm.group(2)) if mm.group(2) else 0.0)
                total += num * _UNIT_MULT[mm.group(3)]
            return total, None
        return None, f"invalid Go duration {v!r}"


    for pname, p in providers.items():
        mi = p.get("max_interruption")
        if mi is None:
            continue
        if isinstance(mi, (int, float)):
            mi = f"{int(mi)}s"
        secs, err = _dur_seconds(mi)
        if err is not None:
            problems.append(f"providers.{pname}.max_interruption {err}")
        elif secs < 0:
            problems.append(
                f"providers.{pname}.max_interruption must not be negative, got {mi!r}"
            )
        elif secs > MAX_INTER_SECONDS:
            problems.append(
                f"providers.{pname}.max_interruption {mi!r} exceeds the gateway "
                f"ceiling {MAX_INTER_SECONDS}s (maxSessionInterruption)"
            )

    # providers[].priority_modifier is the static multiplier on a provider's
    # priority score (config.go ProviderConfig.PriorityModifier): below 1
    # demotes, above 1 promotes, 0 or omitted is neutral. The daemon refuses
    # a negative, non-finite or oversized value at load (config.go validate,
    # maxPriorityModifier = 10); this mirrors it so the sync gate refuses the
    # same file for the same reason instead of shipping a config the daemon
    # will not start on. A string is a mistake, not a duration: the value is
    # a plain number.
    MAX_PRIORITY_MODIFIER = 10.0
    for pname, p in providers.items():
        pm = p.get("priority_modifier")
        if pm is None:
            continue
        if isinstance(pm, bool) or not isinstance(pm, (int, float)):
            problems.append(
                f"providers.{pname}.priority_modifier must be a number, got {pm!r}"
            )
        elif not math.isfinite(pm) or pm < 0:
            problems.append(
                f"providers.{pname}.priority_modifier must be a positive "
                f"finite number, got {pm!r}"
            )
        elif pm > MAX_PRIORITY_MODIFIER:
            problems.append(
                f"providers.{pname}.priority_modifier {pm!r} exceeds the "
                f"maximum {MAX_PRIORITY_MODIFIER}"
            )

    # Opencode free-tier proxy/Tor warning. The gateway does not rewrite or
    # ignore proxy settings, but proxy/Tor egress for opencode-family providers
    # is unsupported and may be refused. Emit a non-fatal WARN so validation
    # surfaces the risky configuration without blocking a reload or sync.
    # Keep the family fold in sync with isOpencodeProxyProvider in config.go.
    OPENCODE_PROXY_PREFIXES = ("opencode", "opencode-go", "opencode-zen")

    def _is_opencode_proxy_provider(name) -> bool:
        return str(name).rstrip("0123456789") in OPENCODE_PROXY_PREFIXES

    for pname, p in providers.items():
        if not _is_opencode_proxy_provider(pname):
            continue
        pr = (p or {}).get("proxies") or {}
        retries = pr.get("retries") or 0
        mandatory = pr.get("mandatory_index") or 0
        r_on = isinstance(retries, (int, float)) and not isinstance(retries, bool) and retries > 0
        m_on = isinstance(mandatory, (int, float)) and not isinstance(mandatory, bool) and mandatory > 0
        if r_on or m_on:
            warnings.append(
                f"providers.{pname}: opencode free-tier proxy/Tor egress is "
                f"unsupported and may be refused; proxies.retries={retries} "
                f"mandatory_index={mandatory} (prefer direct or api_key_envs key rotation)"
            )

    for name, mc in models.items():
        for i, ep in enumerate((mc or {}).get("chain") or []):
            if not _is_opencode_proxy_provider(ep.get("provider", "")):
                continue
            proxy = ep.get("proxy") or 0
            if isinstance(proxy, (int, float)) and not isinstance(proxy, bool) and proxy > 0:
                warnings.append(
                    f"models.{name}.chain[{i}]: opencode/{ep.get('model')} sets "
                    f"proxy={proxy}; free-tier proxy/Tor egress is unsupported "
                    f"and may be refused (prefer direct or api_key_envs key rotation)"
                )

    for w in warnings:
        print(f"WARN: {w}")

    if problems:
        for p in problems:
            print(f"FAIL: {p}")
        return 1

    print(f"OK: {len(models)} profiles validated")
    return 0


if __name__ == "__main__":
    sys.exit(main())
