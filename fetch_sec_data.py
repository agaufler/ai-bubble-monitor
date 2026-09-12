#!/usr/bin/env python3
"""
fetch_sec_data.py

DATA SOURCE 1 of the AI Infrastructure Bubble Monitor pipeline:

    SEC EDGAR (data.sec.gov XBRL Company Facts API)
        -> this script (download, normalize, quarterize, calculate)
        -> ai_bubble_dataset.json
        -> dashboard loadData() / reshapeData()

WHAT THIS SCRIPT DOES
    1. Downloads the full XBRL Company Facts JSON for each configured CIK
       (https://data.sec.gov/api/xbrl/companyfacts/CIK##########.json),
       with a proper descriptive User-Agent header, and caches the raw
       response to disk so re-runs don't hammer SEC's servers.
    2. For each company, resolves each required metric to the XBRL concept
       (from sec_concept_mapping.json) that has the most usable RECENT
       data — not merely the first concept that exists anywhere in the
       company's history. Never assumes a concept exists or is current.
    3. Deduplicates DURATION facts (key = start+end) and INSTANT
       balance-sheet facts (key = end only — instant facts have no start)
       with separate logic, so instant facts are never discarded for
       lacking a start date.
    4. Converts SEC's cumulative fiscal-year-to-date facts into true
       standalone quarters (Q2 = H1-Q1, Q3 = 9mo-H1, Q4 = FY-9mo) using
       each fact's own start/end dates and fiscal-year-start grouping —
       applied uniformly to cash-flow AND income-statement metrics (so
       Q4 revenue, which is rarely reported as a discrete fact, is
       correctly derived as FY-9mo rather than silently dropped).
    5. Calculates derived metrics (free cash flow, FCF margin, capex/OCF,
       YoY growth for revenue/capex/OCF/D&A/FCF) and tags them
       reported_or_estimated = "calculated". YoY matching is fiscal-
       quarter-aware (same ticker, same metric, same fiscal quarter,
       prior fiscal year) — never a raw "4 positions back" index compare.
    6. Metrics SEC does not standardize (Nvidia Data Center revenue,
       Micron HBM revenue) are emitted through a dedicated
       not_disclosed_record() helper: value=null,
       reported_or_estimated="not_disclosed" — never "calculated".
    7. Writes:
         - ai_bubble_dataset.json      (flat, schema-conformant records)
         - data_quality_report.json    (per-company, per-metric detail:
           selected concept, candidates considered, evaluation of each
           candidate, most recent period, observation counts, missing
           fiscal quarters, fallback reasoning)
    8. NEVER fabricates a number. Anything that cannot be reliably
       derived from SEC data is emitted as value: null,
       reported_or_estimated: "not_disclosed", or simply omitted from
       calculations whose inputs are missing.

USAGE
    python3 fetch_sec_data.py \\
        --user-agent "Your Name / Org contact@example.com" \\
        --out-dir ./data

    The --user-agent flag is REQUIRED. SEC blocks requests with generic or
    missing User-Agent headers. Use your own name/org and a real contact
    email, per SEC's fair-access guidelines:
    https://www.sec.gov/os/webmaster-faq#developers

NETWORK NOTE
    This script must be run from an environment with outbound internet
    access to data.sec.gov. It will not run inside network-sandboxed
    environments that block that host.
"""

import argparse
import gzip
import json
import os
import sys
import time
import urllib.request
import urllib.error
import zlib
from datetime import datetime, date, timezone
from collections import defaultdict

SEC_COMPANYFACTS_URL = "https://data.sec.gov/api/xbrl/companyfacts/CIK{cik10}.json"
SEC_SUBMISSIONS_URL = "https://data.sec.gov/submissions/CIK{cik10}.json"
REQUEST_DELAY_SECONDS = 0.35   # polite pacing between SEC requests
QUARTER_TARGET_DAYS = 91.25
DAY_TOLERANCE = 20             # +/- days tolerance when classifying a fact's duration in quarters
LOOKBACK_QUARTERS = 8          # dashboard shows a trailing-8-quarter window
RECENT_LOOKBACK_DAYS = 900     # ~2.5 years — a concept must have data at least this recent to be "usable"
MIN_RECENT_OBSERVATIONS = 4    # a concept needs at least this many distinct recent period-ends to be preferred

PHASE1_COMPANIES = [
    {"company": "Microsoft",         "ticker": "MSFT",  "cik": "0000789019"},
    {"company": "Alphabet",          "ticker": "GOOGL", "cik": "0001652044"},
    {"company": "Amazon",            "ticker": "AMZN",  "cik": "0001018724"},
    {"company": "Meta Platforms",    "ticker": "META",  "cik": "0001326801"},
    {"company": "Nvidia",            "ticker": "NVDA",  "cik": "0001045810"},
    {"company": "Micron Technology", "ticker": "MU",    "cik": "0000723125"},
]

METRIC_TO_OUTPUT_NAME = {
    "revenue": "revenue",
    "operating_cash_flow": "operating_cash_flow_quarterly",
    "capex": "capex_quarterly",
    "depreciation_amortization": "depreciation_amortization_quarterly",
    "ppe_net": "ppe_net",
    "gross_profit": "gross_profit",
    "cost_of_revenue": "cost_of_revenue_quarterly",
    "operating_income": "operating_income_quarterly",
    "inventory": "inventory",
    "accounts_receivable": "accounts_receivable",
}


# ---------------------------------------------------------------------------
# HTTP
# ---------------------------------------------------------------------------

def _maybe_decompress(raw_bytes, content_encoding):
    """
    ISSUE 5 fix: we do not send a custom Accept-Encoding request header (see
    fetch_json below) — Python's urllib does not transparently decode gzip
    responses the way e.g. `requests` does, and a server or intervening
    proxy can in rare setups compress a response even without an explicit
    client request. As a defensive second layer, if the response DOES come
    back with a Content-Encoding of gzip/deflate, decompress it explicitly
    before handing bytes to json.loads(); otherwise a compressed body would
    be passed to json.loads() and fail (or silently misparse). If no
    Content-Encoding header is present, bytes pass through unchanged.
    """
    if not content_encoding:
        return raw_bytes
    enc = content_encoding.lower()
    if "gzip" in enc:
        return gzip.decompress(raw_bytes)
    if "deflate" in enc:
        try:
            return zlib.decompress(raw_bytes)
        except zlib.error:
            return zlib.decompress(raw_bytes, -zlib.MAX_WBITS)  # raw deflate fallback
    return raw_bytes


def fetch_json(url, user_agent, cache_path=None, force=False):
    if cache_path and os.path.exists(cache_path) and not force:
        with open(cache_path, "r") as f:
            return json.load(f)

    # NOTE (ISSUE 5): deliberately NOT sending a custom Accept-Encoding
    # header. urllib.request does not auto-decompress gzip/deflate bodies
    # the way `requests` does, so requesting compression here would risk
    # passing compressed bytes straight into json.loads(). We still guard
    # defensively via _maybe_decompress() in case a server compresses
    # unprompted.
    req = urllib.request.Request(
        url,
        headers={
            "User-Agent": user_agent,
            "Host": "data.sec.gov",
        },
    )
    try:
        with urllib.request.urlopen(req, timeout=30) as resp:
            raw = resp.read()
            content_encoding = resp.headers.get("Content-Encoding")
            raw = _maybe_decompress(raw, content_encoding)
            data = json.loads(raw)
    except urllib.error.HTTPError as e:
        raise RuntimeError(f"HTTP {e.code} fetching {url}: {e.reason}")
    except urllib.error.URLError as e:
        raise RuntimeError(f"Network error fetching {url}: {e.reason}")

    if cache_path:
        os.makedirs(os.path.dirname(cache_path) or ".", exist_ok=True)
        with open(cache_path, "w") as f:
            json.dump(data, f)
    time.sleep(REQUEST_DELAY_SECONDS)
    return data


# ---------------------------------------------------------------------------
# Concept resolution (ISSUE 4: prefer concepts with usable RECENT data)
# ---------------------------------------------------------------------------

def parse_date(s):
    return datetime.strptime(s, "%Y-%m-%d").date()


def _evaluate_concept(units, as_of):
    """Given a concept's units dict (e.g. {"USD": [...]}), return an
    evaluation dict describing whether it has enough usable recent data."""
    if not units or "USD" not in units:
        return {"available": False, "usable_recent": False,
                "reason": "concept not present or has no USD-unit facts"}

    usd_facts = [f for f in units["USD"] if f.get("end") and f.get("val") is not None]
    qualified = [f for f in usd_facts if f.get("form") in ("10-Q", "10-K")]
    if not qualified:
        return {"available": True, "usable_recent": False,
                "reason": "no 10-Q/10-K observations (only other form types present)"}

    distinct_ends = sorted(set(f["end"] for f in qualified))
    most_recent_end = distinct_ends[-1]
    age_days = (as_of - parse_date(most_recent_end)).days
    obs_count = len(distinct_ends)

    if age_days > RECENT_LOOKBACK_DAYS:
        return {"available": True, "usable_recent": False,
                "most_recent_period_end": most_recent_end, "age_days": age_days,
                "distinct_period_ends": obs_count,
                "reason": f"stale — most recent period_end {most_recent_end} is {age_days}d old (> {RECENT_LOOKBACK_DAYS}d threshold)"}
    if obs_count < MIN_RECENT_OBSERVATIONS:
        return {"available": True, "usable_recent": False,
                "most_recent_period_end": most_recent_end, "age_days": age_days,
                "distinct_period_ends": obs_count,
                "reason": f"insufficient distinct recent periods ({obs_count} < {MIN_RECENT_OBSERVATIONS})"}
    return {"available": True, "usable_recent": True,
            "most_recent_period_end": most_recent_end, "age_days": age_days,
            "distinct_period_ends": obs_count, "reason": None}


def resolve_concept(company_facts, taxonomy, candidates, as_of=None):
    """
    Evaluate every candidate concept (in priority order) for RECENT usable
    data, not merely historical existence. Returns:
        (selected_concept_or_None, units_dict_or_None, evaluations_list)
    evaluations_list has one entry per candidate: {concept, available,
    usable_recent, most_recent_period_end, distinct_period_ends, reason}.

    Selection rule: the first candidate (by priority) that is
    usable_recent=True wins. If none qualify as recent, fall back to
    whichever available candidate has the most distinct recent
    observations (better than nothing, but flagged clearly in the
    evaluation log so it's visible in data_quality_report.json).
    """
    if as_of is None:
        as_of = date.today()
    facts_ns = company_facts.get("facts", {}).get(taxonomy, {})
    evaluations = []
    first_usable = None

    for concept in candidates:
        units = facts_ns.get(concept, {}).get("units")
        ev = _evaluate_concept(units, as_of)
        ev["concept"] = concept
        evaluations.append(ev)
        if ev["usable_recent"] and first_usable is None:
            first_usable = concept

    if first_usable:
        return first_usable, facts_ns[first_usable]["units"], evaluations

    # No candidate has recent usable data — fall back to best available
    available = [e for e in evaluations if e["available"]]
    if not available:
        return None, None, evaluations
    available.sort(key=lambda e: e.get("distinct_period_ends", 0), reverse=True)
    fallback_concept = available[0]["concept"]
    for e in evaluations:
        if e["concept"] == fallback_concept:
            e["selected_as_stale_fallback"] = True
    return fallback_concept, facts_ns[fallback_concept]["units"], evaluations


def get_candidates(mapping, metric, ticker):
    override = mapping.get("company_overrides", {}).get(ticker, {}).get(metric)
    if override:
        return override
    return mapping["metrics"][metric]["concepts"]


# ---------------------------------------------------------------------------
# Duration classification & quarter normalization
# ---------------------------------------------------------------------------

def duration_in_quarters(start, end):
    days = (parse_date(end) - parse_date(start)).days
    q = days / QUARTER_TARGET_DAYS
    nearest = round(q)
    if nearest < 1:
        return None
    expected_days = nearest * QUARTER_TARGET_DAYS
    if abs(days - expected_days) > DAY_TOLERANCE:
        return None  # doesn't cleanly match N quarters; skip rather than guess
    return nearest


def dedupe_duration_facts(raw_facts):
    """DURATION facts: key = (start, end). Both fields are required — a
    duration fact without a start is malformed and is skipped."""
    best = {}
    for f in raw_facts:
        if "start" not in f or "end" not in f or f.get("val") is None:
            continue
        key = (f["start"], f["end"])
        current = best.get(key)
        if current is None:
            best[key] = f
            continue
        cur_form_ok = current.get("form") in ("10-Q", "10-K")
        new_form_ok = f.get("form") in ("10-Q", "10-K")
        if new_form_ok and not cur_form_ok:
            best[key] = f
        elif new_form_ok == cur_form_ok and f.get("filed", "") > current.get("filed", ""):
            best[key] = f
    return list(best.values())


def dedupe_instant_facts(raw_facts):
    """
    ISSUE 1 fix: INSTANT balance-sheet facts (InventoryNet,
    AccountsReceivableNetCurrent, PropertyPlantAndEquipmentNet, ...) are
    point-in-time and have an `end` date but often NO `start` date at all.
    Requiring "start" (as the duration dedupe does) silently discards every
    valid instant observation. Key on `end` alone here.
    """
    best = {}
    for f in raw_facts:
        if "end" not in f or f.get("val") is None:
            continue
        key = f["end"]
        current = best.get(key)
        if current is None:
            best[key] = f
            continue
        cur_form_ok = current.get("form") in ("10-Q", "10-K")
        new_form_ok = f.get("form") in ("10-Q", "10-K")
        if new_form_ok and not cur_form_ok:
            best[key] = f
        elif new_form_ok == cur_form_ok and f.get("filed", "") > current.get("filed", ""):
            best[key] = f
    return list(best.values())


def build_standalone_quarters(raw_facts):
    """
    Returns a sorted list of dicts, one per resolved standalone quarter:
      {end, start, val, fy, fp, form, accn, filed, derivation, source_ends}
    derivation is "reported" (a directly disclosed ~1-quarter fact) or
    "calculated" (this script subtracted two cumulative facts sharing the
    same fiscal-year-start anchor).

    ISSUE 2 fix: this now runs the SAME hybrid logic for every duration
    metric, income-statement or cash-flow. Direct ~1-quarter facts are
    always preferred (this already covers most Q1/Q2/Q3 revenue, which
    companies typically report as a discrete "three months ended" figure).
    Where a quarter has no direct fact — most commonly Q4, since 10-Ks
    report full-year revenue with no separate discrete Q4 line, and ALL
    cash-flow items are cumulative-only — it is derived as
    (this cumulative period) - (previous cumulative period), using facts
    that share the exact same period `start` date (i.e. the same fiscal
    year), so a discrete quarter fact is never subtracted from an
    unrelated annual fact from a different fiscal year.
    """
    facts = dedupe_duration_facts(raw_facts)
    for f in facts:
        f["_dur_q"] = duration_in_quarters(f["start"], f["end"])

    standalone_by_end = {}   # end_date -> record, from directly-reported ~1-quarter facts
    for f in facts:
        if f["_dur_q"] == 1:
            standalone_by_end[f["end"]] = {
                "end": f["end"], "start": f["start"], "val": f["val"],
                "fy": f.get("fy"), "fp": f.get("fp"), "form": f.get("form"),
                "accn": f.get("accn"), "filed": f.get("filed"),
                "derivation": "reported", "source_ends": [f["end"]],
            }

    # Group cumulative (>1 quarter) facts by their fiscal-year start anchor.
    # Grouping strictly by shared `start` guarantees we only ever chain
    # facts from the SAME fiscal year — a discrete Q3 fact (whose own
    # `start` is Q3's own quarter start, not the fiscal-year start) can
    # never be mixed into a different year's annual figure.
    groups = defaultdict(list)
    for f in facts:
        if f["_dur_q"] and f["_dur_q"] > 1:
            groups[f["start"]].append(f)

    for start, group in groups.items():
        group.sort(key=lambda f: f["end"])
        q1_candidates = [f for f in facts if f["start"] == start and f["_dur_q"] == 1]
        q1 = None
        if q1_candidates:
            q1_end = min(f["end"] for f in q1_candidates)
            q1 = standalone_by_end.get(q1_end)

        prev_val, prev_end, prev_qn = (q1["val"], q1["end"], 1) if q1 else (None, None, None)

        for f in group:  # f["_dur_q"] in {2,3,4}
            qn = f["_dur_q"]
            if prev_val is None or prev_qn != qn - 1:
                # Missing an intermediate quarter's cumulative figure —
                # do NOT guess this quarter's standalone value. But do
                # keep this cumulative fact as the new "previous" anchor
                # so a LATER quarter in the same chain can still be
                # derived correctly (e.g. Q3 = 9mo - H1 even if Q2 itself
                # was never resolved).
                prev_val, prev_end, prev_qn = f["val"], f["end"], qn
                continue
            derived_val = f["val"] - prev_val
            derived_end = f["end"]
            if derived_end not in standalone_by_end:
                standalone_by_end[derived_end] = {
                    "end": f["end"], "start": prev_end, "val": derived_val,
                    "fy": f.get("fy"), "fp": f.get("fp"), "form": f.get("form"),
                    "accn": f.get("accn"), "filed": f.get("filed"),
                    "derivation": "calculated",
                    "source_ends": [prev_end, f["end"]],
                    "calc_note": f"{f['end']} cumulative ({f['val']}) minus {prev_end} cumulative ({prev_val})",
                }
            prev_val, prev_end, prev_qn = f["val"], f["end"], qn

    return sorted(standalone_by_end.values(), key=lambda r: r["end"])


def build_instant_series(raw_facts):
    facts = dedupe_instant_facts(raw_facts)
    out = []
    for f in facts:
        out.append({
            "end": f["end"], "start": None, "val": f["val"],
            "fy": f.get("fy"), "fp": f.get("fp"), "form": f.get("form"),
            "accn": f.get("accn"), "filed": f.get("filed"),
            "derivation": "reported", "source_ends": [f["end"]],
        })
    return sorted(out, key=lambda r: r["end"])


# ---------------------------------------------------------------------------
# Fiscal-quarter helpers & continuity-aware YoY (ISSUE 7 & 8)
# ---------------------------------------------------------------------------

def quarter_label(fp):
    if fp in ("Q1", "Q2", "Q3", "Q4"):
        return fp
    return "Q4"  # an "FY"-only fact (annual filer, no interim breakout) is treated as Q4 of that fiscal year


def qnum(label):
    return {"Q1": 1, "Q2": 2, "Q3": 3, "Q4": 4}.get(label, 4)


def compute_yoy(series):
    """
    ISSUE 8 fix: match strictly on (fiscal_year - 1, same fiscal quarter)
    for each entry — never a raw series[i-4] index offset, which silently
    breaks the moment any quarter is missing. If no same-fiscal-quarter
    observation exists exactly one fiscal year earlier, that entry
    produces NO YoY observation (never guessed, never mismatched).

    Returns a list of (current_entry, prior_entry, growth_pct) tuples.
    """
    out = []
    for entry in series:
        fy = entry.get("fy")
        if fy is None:
            continue
        label = quarter_label(entry.get("fp"))
        candidates = [
            s for s in series
            if s is not entry and s.get("fy") == fy - 1 and quarter_label(s.get("fp")) == label
        ]
        if not candidates:
            continue
        prior = candidates[0]
        if prior["val"] in (None, 0):
            continue
        growth = (entry["val"] - prior["val"]) / abs(prior["val"]) * 100
        out.append((entry, prior, growth))
    return out


# ---------------------------------------------------------------------------
# Filing provenance (ISSUE 6)
# ---------------------------------------------------------------------------

def build_filing_index_url(cik, accession_number):
    """
    Construct the EDGAR filing index page URL from a CIK + accession
    number, using SEC's own well-documented, deterministic URL scheme
    (not an invented or guessed link):
        https://www.sec.gov/Archives/edgar/data/{cik}/{accn-no-dashes}/{accn}-index.htm
    Returns None (never a fabricated guess) if we don't have an accession
    number to build from.
    """
    if not accession_number:
        return None
    try:
        cik_int = int(cik)
    except (TypeError, ValueError):
        return None
    accn_nodash = accession_number.replace("-", "")
    return f"https://www.sec.gov/Archives/edgar/data/{cik_int}/{accn_nodash}/{accession_number}-index.htm"


# ---------------------------------------------------------------------------
# Record builders
# ---------------------------------------------------------------------------

def _now_iso():
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def make_record(company, metric_key, series_entry, api_source_url, unit, concept):
    filing_url = build_filing_index_url(company["cik"], series_entry.get("accn"))
    rec = {
        "company": company["company"],
        "ticker": company["ticker"],
        "cik": company["cik"],
        "quarter": quarter_label(series_entry.get("fp")),
        "fiscal_year": series_entry.get("fy"),
        "period_start": series_entry.get("start"),
        "period_end": series_entry["end"],
        "metric": METRIC_TO_OUTPUT_NAME[metric_key],
        "value": series_entry["val"],
        "unit": unit,
        "source": "SEC EDGAR XBRL Company Facts",
        "source_url": api_source_url,          # kept for backward-compat with the documented flat schema
        "api_source_url": api_source_url,      # the companyfacts endpoint actually queried
        "filing_source_url": filing_url,       # the specific filing index page, when derivable
        "accession_number": series_entry.get("accn"),
        "form": series_entry.get("form"),
        "filed_date": series_entry.get("filed"),
        "reported_or_estimated": "reported" if series_entry["derivation"] == "reported" else "calculated",
        "last_updated": _now_iso(),
        "xbrl_concept": concept,
    }
    if series_entry["derivation"] == "calculated":
        rec["derivation_note"] = series_entry.get("calc_note")
    return rec


def calc_record(company, metric_name, value, fiscal_year, quarter, period_end, note=None):
    is_ratio = ("margin" in metric_name or "pct" in metric_name or "growth" in metric_name)
    return {
        "company": company["company"], "ticker": company["ticker"], "cik": company["cik"],
        "quarter": quarter, "fiscal_year": fiscal_year,
        "period_start": None, "period_end": period_end,
        "metric": metric_name, "value": value,
        "unit": "percent" if is_ratio else "USD",
        "source": "Calculated from SEC EDGAR XBRL Company Facts",
        "source_url": None, "api_source_url": None, "filing_source_url": None,
        "accession_number": None, "form": None, "filed_date": None,
        "reported_or_estimated": "calculated",
        "last_updated": _now_iso(),
        "xbrl_concept": None,
        "derivation_note": note,
    }


def not_disclosed_record(company, metric_name, note):
    """
    ISSUE 3 fix: metrics SEC does not standardize (Nvidia Data Center
    revenue, Micron HBM revenue, ...) get their own record shape —
    reported_or_estimated is explicitly "not_disclosed", never
    "calculated". Nothing was calculated; nothing is available at all.
    """
    return {
        "company": company["company"], "ticker": company["ticker"], "cik": company["cik"],
        "quarter": None, "fiscal_year": None, "period_start": None, "period_end": None,
        "metric": metric_name, "value": None, "unit": None,
        "source": None, "source_url": None, "api_source_url": None, "filing_source_url": None,
        "accession_number": None, "form": None, "filed_date": None,
        "reported_or_estimated": "not_disclosed",
        "last_updated": _now_iso(),
        "xbrl_concept": None,
        "derivation_note": note,
    }


# ---------------------------------------------------------------------------
# Missing-quarter detection for the quality report
# ---------------------------------------------------------------------------

def missing_fiscal_quarters(series, n=LOOKBACK_QUARTERS):
    have = {(s.get("fy"), qnum(quarter_label(s.get("fp")))) for s in series if s.get("fy") is not None}
    if not have:
        return []
    fy, q = max(have)
    expected = []
    for _ in range(n):
        expected.append((fy, q))
        q -= 1
        if q == 0:
            q, fy = 4, fy - 1
    return [f"FY{fy}Q{q}" for (fy, q) in expected if (fy, q) not in have]


# ---------------------------------------------------------------------------
# Main per-company pipeline
# ---------------------------------------------------------------------------

def process_company(company, mapping, user_agent, cache_dir):
    ticker = company["ticker"]
    cik10 = company["cik"].zfill(10)
    quality = {
        "ticker": ticker, "metrics_retrieved": [], "missing_metrics": [],
        "concepts_selected": {}, "fallbacks_used": [], "duplicate_facts_collapsed": 0,
        "quarter_normalization_adjustments": 0, "warnings": [], "metric_detail": {},
    }

    companyfacts_url = SEC_COMPANYFACTS_URL.format(cik10=cik10)
    cache_path = os.path.join(cache_dir, f"companyfacts_{ticker}.json")
    try:
        company_facts = fetch_json(companyfacts_url, user_agent, cache_path=cache_path)
    except RuntimeError as e:
        quality["warnings"].append(f"FAILED to download companyfacts: {e}")
        metric_keys = mapping["company_metrics"].get(ticker, [])
        quality["missing_metrics"] = list(metric_keys)
        for mk in metric_keys:
            quality["metric_detail"][mk] = {
                "selected_concept": None,
                "candidates_considered": get_candidates(mapping, mk, ticker),
                "concept_evaluations": [],
                "reason_not_evaluated": "companyfacts download failed — see warnings",
            }
        return [], quality

    metric_keys = mapping["company_metrics"].get(ticker, [])
    series_by_metric = {}
    concept_by_metric = {}
    today = date.today()

    for metric_key in metric_keys:
        metric_def = mapping["metrics"][metric_key]
        candidates = get_candidates(mapping, metric_key, ticker)
        concept, units, evaluations = resolve_concept(company_facts, metric_def["taxonomy"], candidates, as_of=today)

        detail = {
            "selected_concept": concept,
            "candidates_considered": candidates,
            "concept_evaluations": evaluations,
        }

        if concept is None:
            quality["missing_metrics"].append(metric_key)
            series_by_metric[metric_key] = []
            detail["reason_rejected"] = "no candidate concept had any usable data"
            quality["metric_detail"][metric_key] = detail
            continue

        preferred = candidates[0]
        fallback_used = concept != preferred
        if fallback_used:
            preferred_eval = next((e for e in evaluations if e["concept"] == preferred), None)
            quality["fallbacks_used"].append({
                "metric": metric_key, "used": concept, "preferred": preferred,
                "why_preferred_was_rejected": (preferred_eval or {}).get("reason"),
            })
            detail["fallback_used"] = True
            detail["why_preferred_was_rejected"] = (preferred_eval or {}).get("reason")
        else:
            detail["fallback_used"] = False

        quality["concepts_selected"][metric_key] = concept
        concept_by_metric[metric_key] = concept
        quality["metrics_retrieved"].append(metric_key)

        raw_facts = units.get("USD", [])
        if metric_def["period_type"] == "instant":
            series = build_instant_series(raw_facts)
        else:
            series = build_standalone_quarters(raw_facts)
            calculated_count = sum(1 for s in series if s["derivation"] == "calculated")
            quality["quarter_normalization_adjustments"] += calculated_count

        windowed = series[-LOOKBACK_QUARTERS:]
        series_by_metric[metric_key] = windowed

        detail["most_recent_period_available"] = windowed[-1]["end"] if windowed else None
        detail["usable_quarterly_observations"] = len(windowed)
        detail["calculated_quarters"] = sum(1 for s in windowed if s["derivation"] == "calculated")
        detail["reported_quarters"] = sum(1 for s in windowed if s["derivation"] == "reported")
        detail["missing_fiscal_quarters"] = missing_fiscal_quarters(windowed)
        quality["metric_detail"][metric_key] = detail

    # Emit reported/calculated base records
    records = []
    for metric_key, series in series_by_metric.items():
        metric_def = mapping["metrics"][metric_key]
        concept = concept_by_metric.get(metric_key)
        for entry in series:
            records.append(make_record(company, metric_key, entry, companyfacts_url, metric_def["unit"], concept))

    # Explicitly flag known SEC-unavailable metrics — never fabricated, never "calculated"
    if ticker == "NVDA":
        records.append(not_disclosed_record(
            company, "datacenter_revenue_quarterly",
            "Not available as a standardized us-gaap XBRL concept comparable across periods. "
            "Requires a Phase-2 earnings-release source."))
        quality["missing_metrics"].append("datacenter_revenue (not standardized in XBRL)")
    if ticker == "MU":
        records.append(not_disclosed_record(
            company, "hbm_revenue_quarterly",
            "Not available as a standardized us-gaap XBRL concept. "
            "Requires a Phase-2 earnings-release source."))
        quality["missing_metrics"].append("hbm_revenue (not standardized in XBRL)")

    # ---- Derived calculations (only where both inputs exist for the same period_end) ----
    def index_by_end(metric_key):
        return {e["end"]: e for e in series_by_metric.get(metric_key, [])}

    ocf_idx = index_by_end("operating_cash_flow")
    capex_idx = index_by_end("capex")
    rev_idx = index_by_end("revenue")

    fcf_series = []  # ISSUE 7: built so FCF can get its own fiscal-quarter-aware YoY series
    for end, ocf_entry in ocf_idx.items():
        capex_entry = capex_idx.get(end)
        if capex_entry is None:
            continue
        fcf = ocf_entry["val"] - capex_entry["val"]
        fy, q = ocf_entry.get("fy"), quarter_label(ocf_entry.get("fp"))
        fcf_series.append({"end": end, "val": fcf, "fy": fy, "fp": ocf_entry.get("fp")})
        records.append(calc_record(company, "free_cash_flow_quarterly", fcf, fy, q, end,
                                    f"OCF ({ocf_entry['val']}) minus capex ({capex_entry['val']})"))
        rev_entry = rev_idx.get(end)
        if rev_entry and rev_entry["val"]:
            records.append(calc_record(company, "fcf_margin", fcf / rev_entry["val"] * 100, fy, q, end,
                                        "FCF / revenue * 100"))
        if ocf_entry["val"]:
            records.append(calc_record(company, "capex_pct_ocf", capex_entry["val"] / ocf_entry["val"] * 100, fy, q, end,
                                        "capex / OCF * 100"))

    # ---- YoY growth (ISSUE 7 & 8: fiscal-quarter-aware matching, every duration metric incl. FCF) ----
    def yoy_growth_records(series, out_name):
        for entry, prior, growth in compute_yoy(series):
            records.append(calc_record(
                company, out_name, growth, entry.get("fy"), quarter_label(entry.get("fp")), entry["end"],
                f"FY{entry.get('fy')}{quarter_label(entry.get('fp'))} ({entry['end']}, val {entry['val']}) vs "
                f"FY{prior.get('fy')}{quarter_label(prior.get('fp'))} ({prior['end']}, val {prior['val']})"
            ))

    yoy_growth_records(series_by_metric.get("revenue", []), "revenue_yoy_growth")
    yoy_growth_records(series_by_metric.get("capex", []), "capex_yoy_growth")
    yoy_growth_records(series_by_metric.get("operating_cash_flow", []), "operating_cash_flow_yoy_growth")
    yoy_growth_records(series_by_metric.get("depreciation_amortization", []), "depreciation_yoy_growth")
    yoy_growth_records(fcf_series, "free_cash_flow_yoy_growth")

    return records, quality


def main():
    parser = argparse.ArgumentParser(description="Fetch & normalize SEC EDGAR XBRL data for the AI Bubble Monitor.")
    parser.add_argument("--user-agent", required=True, help='e.g. "Jane Doe jane@example.com"')
    parser.add_argument("--out-dir", default=".", help="Directory for ai_bubble_dataset.json / data_quality_report.json")
    parser.add_argument("--cache-dir", default="./.sec_cache", help="Directory to cache raw companyfacts responses")
    parser.add_argument("--mapping", default="sec_concept_mapping.json")
    args = parser.parse_args()

    with open(args.mapping) as f:
        mapping = json.load(f)

    os.makedirs(args.out_dir, exist_ok=True)
    os.makedirs(args.cache_dir, exist_ok=True)

    all_records = []
    all_quality = []
    for company in PHASE1_COMPANIES:
        print(f"[fetch_sec_data] Processing {company['ticker']} ...", file=sys.stderr)
        records, quality = process_company(company, mapping, args.user_agent, args.cache_dir)
        all_records.extend(records)
        all_quality.append(quality)

    dataset_path = os.path.join(args.out_dir, "ai_bubble_dataset.json")
    with open(dataset_path, "w") as f:
        json.dump(all_records, f, indent=2, default=str)

    report_path = os.path.join(args.out_dir, "data_quality_report.json")
    with open(report_path, "w") as f:
        json.dump({
            "generated_at": _now_iso(),
            "companies": all_quality,
            "total_records": len(all_records),
        }, f, indent=2, default=str)

    print(f"[fetch_sec_data] Wrote {len(all_records)} records to {dataset_path}", file=sys.stderr)
    print(f"[fetch_sec_data] Wrote quality report to {report_path}", file=sys.stderr)


if __name__ == "__main__":
    main()
