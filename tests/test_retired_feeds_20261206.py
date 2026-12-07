"""QuiverQuant and Twelve Data are cut: nothing in GRID calls either API again.

Owner decision 2026-12-06 (Anik): "cut quiver, turn off both pullers, make sure
to cancel the services". ``ingestion/retired_feeds.py`` declares both feeds;
these tests pin every place that used to call them:

* the SmartScheduler registry holds ``quiverquant`` and ``congressional``;
* the QuiverQuant fetch paths (the 10-endpoint puller, the congressional
  puller's QuiverQuant leg, the bulk-download script) make no request;
* money-flow nodes built from the cut feed carry no value and say "retired";
* no scheduled script, and no manual script outside the hash-pinned
  price-admission probe, names the Twelve Data API or its key.

Local only: network calls are replaced by functions that fail the test.
"""

from __future__ import annotations

import ast
import re
import warnings
from datetime import date
from pathlib import Path
from typing import Any

import pytest

from ingestion import retired_feeds as rf

ROOT = Path(__file__).resolve().parents[1]


def _no_network(*_a: Any, **_k: Any) -> Any:
    raise AssertionError("a retired feed made a network call")


@pytest.fixture
def no_network(monkeypatch):
    import requests

    for name in ("get", "post", "request"):
        monkeypatch.setattr(requests, name, _no_network)
    monkeypatch.setattr(requests.Session, "request", _no_network)


# ── the declaration ────────────────────────────────────────────────────


def test_both_feeds_are_declared_retired_with_dated_reasons():
    assert rf.is_retired("quiverquant") and rf.is_retired("twelvedata")
    assert not rf.is_retired("tiingo")
    assert rf.QUIVERQUANT.reason == "cancelled 2026-12-06 (Anik); research family closed after the 11-15 FAIL"
    status = rf.QUIVERQUANT.status()
    assert status["status"] == "retired" and status["retired_on"] == "2026-12-06"
    assert status["history"] == "kept; no new rows arrive"


def test_source_types_and_catalog_names_map_to_their_feed():
    assert rf.feed_for_source_type("quiverquant:insider") is rf.QUIVERQUANT
    assert rf.feed_for_source_type("congressional") is rf.QUIVERQUANT
    assert rf.feed_for_source_type("insider") is None      # SEC Form 4 stays live
    assert rf.feed_for_source_type(None) is None
    names = rf.retired_catalog_names()
    assert {"quiverquant", "congress_trading", "twelvedata", "twelvedata_splits"} <= names
    assert "sec_insider" not in names and "tiingo" not in names


# ── QuiverQuant: scheduler holds ───────────────────────────────────────


@pytest.mark.parametrize("name", sorted(rf.QUIVERQUANT.registry_names))
def test_registry_entries_are_held_with_the_owner_reason(name):
    from ingestion.smart_scheduler import PULLER_REGISTRY, hold_reason_for

    entry = next(e for e in PULLER_REGISTRY if e["name"] == name)
    assert rf.QUIVERQUANT_REASON in entry["hold_reason"]
    assert rf.QUIVERQUANT_REASON in (hold_reason_for(name) or "")


# ── QuiverQuant: fetch paths make no request ───────────────────────────


def test_quiverquant_pull_all_and_pull_endpoint_skip_without_a_request(no_network, monkeypatch):
    from ingestion.altdata import quiverquant as qq

    monkeypatch.setenv("QUIVERQUANT_API_KEY", "synthetic")
    monkeypatch.setattr(qq, "_fetch_endpoint", _no_network)
    results = qq.pull_all(object())
    assert {r["endpoint"] for r in results} == set(qq.ENDPOINTS)
    assert all(r["status"] == "SKIPPED" and r["stored"] == 0 for r in results)
    assert all("2026-12-06" in r["skipped_reason"] for r in results)
    one = qq.pull_endpoint(object(), next(iter(qq.ENDPOINTS)))
    assert one["status"] == "SKIPPED" and one["stored"] == 0


def test_congressional_quiverquant_leg_returns_nothing_without_a_request(no_network):
    from ingestion.altdata.congressional import CongressionalTradingPuller

    puller = CongressionalTradingPuller.__new__(CongressionalTradingPuller)
    puller.qq_api_key = "synthetic"
    assert puller._fetch_quiverquant(days_back=7) == []


def test_bulk_download_script_refuses(no_network, monkeypatch, capsys):
    from scripts import quiver_bulk_download as qbd

    monkeypatch.setenv("QUIVERQUANT_API_KEY", "synthetic")
    monkeypatch.setattr(qbd, "get_engine", _no_network)
    assert qbd.main() == 1
    assert "retired 2026-12-06" in capsys.readouterr().out


# ── QuiverQuant: readers say retired ───────────────────────────────────


def test_money_flow_node_from_the_cut_feed_carries_no_value():
    from analysis.money_flow_engine.helpers import retire_cut_feed_node
    from analysis.money_flow_engine.types import FlowNode

    live = FlowNode(id="qq_insider", label="Insider", layer="institutional", value=12.5,
                    confidence="confirmed", unit="usd", source="signal_sources:quiverquant:insider")
    node = retire_cut_feed_node(live)
    assert node.value is None and node.id == "qq_insider" and node.source == live.source
    assert node.metadata["feed_status"] == "retired" and node.metadata["retired_on"] == "2026-12-06"

    other = FlowNode(id="aaii", label="AAII", layer="retail", value=1.0, confidence="confirmed",
                     unit="pct", source="signal_sources:aaii")
    assert retire_cut_feed_node(other) is other


def test_stale_source_alert_skips_the_retired_catalog_rows():
    from alerts import cadence

    for name in ("quiverquant", "CONGRESS_TRADING", "TWELVEDATA", "TWELVEDATA_STATS"):
        assert cadence.is_excluded(name) is True, name


# ── Twelve Data: no caller left ────────────────────────────────────────

# Manual and hash-pinned (the VS1 price-admission probe's code_file_sha256 in
# its frozen pre-registrations): editing them would void those studies. They
# fail closed without the key, which is removed from the hosts' env files with
# the cancellation.
_PINNED_TWELVE_DATA_PROBE = {
    "analysis/price_admission_fetch.py",
    "scripts/run_price_admission_probe.py",
}


def _code_without_docstrings(path: Path) -> str:
    """The file's source with docstrings blanked (they may describe the history)."""
    source = path.read_text(encoding="utf-8")
    with warnings.catch_warnings():
        warnings.simplefilter("ignore", SyntaxWarning)
        tree = ast.parse(source)
    lines = source.splitlines()
    for node in ast.walk(tree):
        body = getattr(node, "body", None)
        if isinstance(body, list) and body and isinstance(body[0], ast.Expr) \
                and isinstance(getattr(body[0], "value", None), ast.Constant) \
                and isinstance(body[0].value.value, str):
            for i in range(body[0].lineno - 1, body[0].end_lineno):
                lines[i] = ""
    return "\n".join(lines)


def _python_files() -> list[Path]:
    out: list[Path] = []
    for top in ("ingestion", "scripts", "analysis", "api", "alerts", "store", "intelligence"):
        out.extend(p for p in (ROOT / top).rglob("*.py") if "__pycache__" not in p.parts)
    return out


# Reading the key from the environment or from settings. Naming it in a list of
# secrets to redact (api/routers/system.py) is not a read.
_TWELVE_KEY_READ = re.compile(
    r"""(getenv|environ\.get|environ\[|getattr\(\s*settings\s*,)\s*\(?\s*["']TWELVEDATA_API_KEY"""
    r"""|settings\.TWELVEDATA_API_KEY"""
)


def test_no_code_outside_the_pinned_probe_calls_twelve_data_or_reads_its_key():
    offenders = []
    for path in _python_files():
        rel = path.relative_to(ROOT).as_posix()
        if rel in _PINNED_TWELVE_DATA_PROBE:
            continue
        code = _code_without_docstrings(path)
        if "api.twelvedata.com" in code or _TWELVE_KEY_READ.search(code):
            offenders.append(rel)
    assert offenders == []


def test_quiverquant_api_host_appears_only_in_the_guarded_fetchers():
    guarded = {"ingestion/altdata/quiverquant.py", "ingestion/altdata/congressional.py",
               "scripts/quiver_bulk_download.py"}
    found = {p.relative_to(ROOT).as_posix() for p in _python_files()
             if "quiverquant.com" in _code_without_docstrings(p)}
    assert found <= guarded, found - guarded
    for rel in guarded:
        assert "is_retired" in (ROOT / rel).read_text(encoding="utf-8"), rel


def test_manual_twelve_data_legs_are_gone(monkeypatch):
    monkeypatch.chdir(ROOT)  # full_universe_pull chdirs on import
    from scripts import full_universe_pull as fup
    from scripts import pull_surfacer_paid_sources as surf

    for name in ("twelve_splits", "twelve_statistics", "twelve_dividends", "_TWELVE_KEY"):
        assert not hasattr(fup, name), name
    assert "2026-12-06" in fup.SPLITS_RETIRED_NOTE
    for name in ("run_twelve_data", "run_quiver"):
        assert not hasattr(surf, name), name
    args = surf._parse_args(["--skip-twelve", "--skip-quiver"])   # old command lines still parse
    assert args.skip_twelve and args.skip_quiver


def test_retired_on_is_the_owner_decision_date():
    assert {f.retired_on for f in rf.RETIRED_FEEDS} == {date(2026, 12, 6)}
