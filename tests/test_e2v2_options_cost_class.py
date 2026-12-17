"""E2 v2 (``evals/e2v2``): the ``us_equity_option_0dte`` cost class, and proof that live e2-v1 is unchanged.

* **Parity.** The class reproduces, on synthetic rows only, the fly-shadow/1 grader's own ``grade_day``
  (credit, X2 = the 15:55 quoted close, X3 = the intrinsic proxy) and edge6's ``price()``.
* **Units.** Per share, per leg-side, per contract (x100), and the fee count for each exit.
* **Rules.** Bid/ask fills only (never the mid), MODELED_BBO on every result, EXCLUDED_INPUT
  never scored as zero, the missing-exit-quote rule (exclude by default, fe8318a's substitution
  only when named).
* **Live e2-v1 unchanged.** ``evals/e2`` is the released e2-v1 byte for byte. A v1 scoreboard run
  writes the same bytes whether or not e2v2 was imported and used. Scoring v1's streams with the
  v2 cost model gives identical metrics. The timer still runs ``evals.e2``. e2v2 has no ledger
  writer.

No ledger, quote file, D2 outcome or P&L is read.
"""

from __future__ import annotations

import ast
import hashlib
import json
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from evals import released
from evals.e2 import board
from evals.e2 import manifest as v1_manifest
from evals.e2 import scoring as v1_scoring
from evals.e2.adapters.gex_levels import GexLevelsAdapter
from evals.e2v2 import (
    BUILDS_ON_MANIFEST_SHA256,
    BUILDS_ON_VERSION,
    COST_MODEL_VERSION,
    VERSION,
    manifest,
    options,
    scoring,
)
from tests import e2_support as S

REPO = Path(__file__).resolve().parent.parent
FIXTURES = REPO / "tests" / "fixtures" / "e2_options"
FLY_FIXTURE = FIXTURES / "fly_shadow_parity_synthetic.json"
FLY_FIXTURE_SHA256 = "2afcd4a27652285cb2fdb9b297c817f308ccf08e3915e21c7210dc8011f69ad1"
EDGE6_FIXTURE = FIXTURES / "edge6_parity_synthetic.json"
EDGE6_FIXTURE_SHA256 = "b61f7d5144de6dac943ad1cdc3df75e6f172629dace11065348f25e6a18a6d2a"
GEX_FIXTURE = REPO / "tests" / "fixtures" / "e2" / "gex_levels_v1.jsonl"
V1_COST_MODEL_SHA256 = "9d56e2314257c47938364b7991b669294ddd39ff3feac9055264bdd81ee8062c"  # evals/e2/MANIFEST.sha256
WING = 5
FLY = "fly-shadow/1"


def _cm() -> dict:
    return scoring.load_cost_model()


def _load(path: Path) -> dict:
    return json.loads(path.read_text(encoding="utf-8"))


def _fly(case: dict, exit_kind: str) -> dict:
    exit_line = case.get("exit_1555") or {}
    return options.price_iron_fly(case["K"], WING, case["entry"]["quotes"], _cm(), exit_kind=exit_kind,
                                  exit_quotes=exit_line.get("quotes"), exit_spot=exit_line.get("spot"),
                                  settle=case["settle"], missing_exit_quote=FLY)


def _edge6_quotes(raw: dict, K: float) -> dict:
    by_key = {(k.split(":")[0], float(k.split(":")[1])): v for k, v in raw.items()}
    names = {"sc": ("C", K), "sp": ("P", K), "lc": ("C", K + WING), "lp": ("P", K - WING)}
    return {n: by_key[k] for n, k in names.items() if k in by_key}


# ------------------------------------------------------------------------------------- fixtures


def test_fixture_bytes_are_pinned():
    assert hashlib.sha256(FLY_FIXTURE.read_bytes()).hexdigest() == FLY_FIXTURE_SHA256
    assert hashlib.sha256(EDGE6_FIXTURE.read_bytes()).hexdigest() == EDGE6_FIXTURE_SHA256


def test_fly_fixture_is_synthetic_and_names_its_oracle_and_fee():
    data = _load(FLY_FIXTURE)
    assert data["synthetic"] is True and "8cfa03b1" in data["oracle"] and "fe8318a" in data["oracle"]
    spec = options.option_class(_cm())
    assert data["fee_per_share_per_leg_side"] == spec["fee_per_share_per_leg_side"]
    assert data["missing_short_pad"] == spec["missing_exit_quote"]["registered"][FLY]["short_pad"]
    assert data["wing"] == WING
    names = {c["name"] for c in data["cases"]}
    for needed in ("nonpositive_credit", "zero_credit_exact", "settle_on_short_strike_payoff_zero",
                   "exit_missing_itm_short_call_intrinsic_plus_pad", "exit_missing_wing_sold_for_zero",
                   "entry_missing_leg_skipped", "entry_short_bid_zero_skipped", "three_decimal_quotes"):
        assert needed in names


# ------------------------------------------------------------------------------------- parity


@pytest.mark.parametrize("case", _load(FLY_FIXTURE)["cases"], ids=lambda c: c["name"])
def test_quoted_close_and_proxy_match_the_fly_shadow_grader(case):
    want = case["fly_shadow"]
    x2, x3 = _fly(case, options.QUOTED_CLOSE), _fly(case, options.INTRINSIC_PROXY)
    if want["status"] == "skipped":
        for got in (x2, x3):
            assert got["status"] == options.EXCLUDED_INPUT and got["reason"] == want["reason"]
            assert got["net_cash_per_share"] is None and got["credit_per_share"] is None
        return
    assert x2["status"] == options.SCORED
    assert x2["credit_per_share"] == want["credit"] and x2["net_cash_per_share"] == want["x2"]
    if want["x3"] is None:
        assert x3["status"] == options.EXCLUDED_INPUT and x3["reason"] == "no_settle"
    else:
        assert x3["credit_per_share"] == want["credit"] and x3["net_cash_per_share"] == want["x3"]


@pytest.mark.parametrize("case", _load(EDGE6_FIXTURE)["cases"], ids=lambda c: c["name"])
def test_intrinsic_proxy_matches_edge6(case):
    got = options.price_iron_fly(case["K"], WING, _edge6_quotes(case["quotes"], case["K"]), _cm(),
                                 exit_kind=options.INTRINSIC_PROXY, settle=case["settle"])
    want = case["edge6"]
    if want is None:
        assert got["status"] == options.EXCLUDED_INPUT and got["net_cash_per_share"] is None
    else:
        assert (got["credit_per_share"], got["net_cash_per_share"]) == (want["credit"], want["fly"])


def test_substituted_exit_legs_are_listed():
    case = next(c for c in _load(FLY_FIXTURE)["cases"] if c["name"] == "exit_missing_all_four")
    assert _fly(case, options.QUOTED_CLOSE)["substituted_legs"] == ["sc", "sp", "lc", "lp"]
    full = next(c for c in _load(FLY_FIXTURE)["cases"] if c["name"] == "quoted_exit_settle_inside_wings")
    assert _fly(full, options.QUOTED_CLOSE)["substituted_legs"] == []


# ------------------------------------------------------------------------------------- units


def test_units_are_explicit_and_consistent():
    spec = options.option_class(_cm())
    assert spec["contract_multiplier"] == 100 and spec["contracts_per_leg"] == 1
    assert spec["fee_per_share_per_leg_side"] == 0.0003 and spec["fee_per_contract_per_leg_side"] == 0.03
    assert spec["half_spread"] == 0 and spec["slippage"] == 0
    assert set(spec["units"]) == {"quotes", "fee", "net", "contract_multiplier"}


def test_fly_fees_per_share_and_per_contract_for_each_exit():
    case = next(c for c in _load(FLY_FIXTURE)["cases"] if c["name"] == "quoted_exit_settle_inside_wings")
    x2, x3 = _fly(case, options.QUOTED_CLOSE), _fly(case, options.INTRINSIC_PROXY)
    assert (x2["fee_leg_sides"], x2["fees_per_share"], x2["fees_per_contract"]) == (8, 0.0024, 0.24)
    assert (x3["fee_leg_sides"], x3["fees_per_share"], x3["fees_per_contract"]) == (4, 0.0012, 0.12)
    for got in (x2, x3):
        assert got["contract_multiplier"] == 100
        assert got["net_cash_per_contract"] == round(got["net_cash_per_share"] * 100, 2)


def test_settle_on_the_short_strike_nets_credit_minus_four_fees():
    case = next(c for c in _load(FLY_FIXTURE)["cases"] if c["name"] == "settle_on_short_strike_payoff_zero")
    got = _fly(case, options.INTRINSIC_PROXY)
    assert got["exit_cash_per_share"] == 0.0
    assert got["net_cash_per_share"] == round(got["credit_per_share"] - 4 * 0.0003, 4)


def test_risk_is_recorded_beside_the_net_not_divided_into_it():
    case = next(c for c in _load(FLY_FIXTURE)["cases"] if c["name"] == "nonpositive_credit")
    got = _fly(case, options.QUOTED_CLOSE)
    assert got["credit_per_share"] < 0 and got["status"] == options.SCORED  # a losing credit stays a row
    assert got["risk_per_share"] == round(WING - got["credit_per_share"], 4)
    assert got["net_cash_per_share"] == case["fly_shadow"]["x2"]


# ------------------------------------------------------------------------------------- rules


ENTRY = {"sc": (2.10, 2.20), "sp": (2.00, 2.10), "lc": (0.30, 0.40), "lp": (0.20, 0.30)}
EXIT = {"sc": (1.00, 1.10), "sp": (0.50, 0.60), "lc": (0.05, 0.10), "lp": (0.01, 0.02)}


def test_fills_are_bid_and_ask_never_the_mid():
    got = options.price_iron_fly(500, WING, ENTRY, _cm(), exit_kind=options.QUOTED_CLOSE, exit_quotes=EXIT)
    assert got["credit_per_share"] == round(2.10 + 2.00 - 0.40 - 0.30, 4)       # shorts at bid, wings at ask
    assert got["exit_cash_per_share"] == pytest.approx(1.10 + 0.60 - 0.05 - 0.01)  # shorts at ask, wings at bid
    mid = {n: ((b + a) / 2, (b + a) / 2) for n, (b, a) in ENTRY.items()}
    at_mid = options.price_iron_fly(500, WING, mid, _cm(), exit_kind=options.QUOTED_CLOSE, exit_quotes=EXIT)
    assert at_mid["credit_per_share"] > got["credit_per_share"]  # a mid fill would be cheaper: never used


def test_every_result_is_labelled_modeled_bbo():
    scored = options.price_iron_fly(500, WING, ENTRY, _cm(), exit_kind=options.QUOTED_CLOSE, exit_quotes=EXIT)
    excluded = options.price_iron_fly(500, WING, {}, _cm(), exit_kind=options.QUOTED_CLOSE, exit_quotes=EXIT)
    proxy = options.price_iron_fly(500, WING, ENTRY, _cm(), exit_kind=options.INTRINSIC_PROXY, settle=501.0)
    for got in (scored, excluded, proxy):
        assert got["execution_label"] == "MODELED_BBO" and got["instrument_class"] == "us_equity_option_0dte"
        assert got["cost_model_version"] == COST_MODEL_VERSION
    assert scored["judged_exit"] is True and proxy["judged_exit"] is False


def test_missing_exit_quote_excludes_by_default_and_substitutes_only_when_named():
    partial = {n: q for n, q in EXIT.items() if n != "sc"}
    default = options.price_iron_fly(500, WING, ENTRY, _cm(), exit_kind=options.QUOTED_CLOSE,
                                     exit_quotes=partial, exit_spot=500.5)
    assert default["status"] == options.EXCLUDED_INPUT and default["reason"] == "missing_exit_leg:sc"
    assert default["net_cash_per_share"] is None
    named = options.price_iron_fly(500, WING, ENTRY, _cm(), exit_kind=options.QUOTED_CLOSE, exit_quotes=partial,
                                   exit_spot=500.5, missing_exit_quote=FLY)
    assert named["status"] == options.SCORED and named["substituted_legs"] == ["sc"]
    assert named["exit_cash_per_share"] == pytest.approx((0.5 + 0.05) + 0.60 - 0.05 - 0.01)
    no_spot = options.price_iron_fly(500, WING, ENTRY, _cm(), exit_kind=options.QUOTED_CLOSE, exit_quotes=partial,
                                     missing_exit_quote=FLY)
    assert no_spot["status"] == options.EXCLUDED_INPUT and no_spot["reason"] == "no_exit_spot"
    with pytest.raises(options.OptionCostError):
        options.price_iron_fly(500, WING, ENTRY, _cm(), exit_kind=options.QUOTED_CLOSE, exit_quotes=EXIT,
                               missing_exit_quote="mid")


@pytest.mark.parametrize("bad", [float("nan"), float("inf"), True, "2.1", None])
def test_unreadable_quotes_exclude_and_never_score_zero(bad):
    entry = dict(ENTRY, sc=(bad, 2.2))
    got = options.price_iron_fly(500, WING, entry, _cm(), exit_kind=options.QUOTED_CLOSE, exit_quotes=EXIT)
    assert got["status"] == options.EXCLUDED_INPUT and got["reason"] == "missing_leg:sc"
    assert got["net_cash_per_share"] is None and got["net_cash_per_contract"] is None


def test_malformed_cost_model_is_a_contract_break():
    cm = json.loads(json.dumps(_cm()))
    cm["classes"]["us_equity_option_0dte"]["fee_per_contract_per_leg_side"] = 0.3
    with pytest.raises(options.OptionCostError):
        options.option_class(cm)
    with pytest.raises(options.OptionCostError):
        options.option_class(v1_scoring.load_json("cost_model.json"))  # v1 has no options class
    with pytest.raises(options.OptionCostError):
        options.price_iron_fly(500, WING, ENTRY, _cm(), exit_kind="mid")


# ------------------------------------------------------------------------------------- v1 classes


def test_every_v1_class_is_copied_unchanged():
    v1, v2 = v1_scoring.load_json("cost_model.json"), _cm()
    assert v1["version"] == "e2-costs-v1" and v2["version"] == COST_MODEL_VERSION == "e2-costs-v2"
    assert set(v2["classes"]) == set(v1["classes"]) | {"us_equity_option_0dte"}
    for name, spec in v1["classes"].items():
        assert v2["classes"][name] == spec
    assert v2["principle"] == v1["principle"]


@pytest.mark.parametrize("cls", ["us_equity_etf_large", "us_equity_large_cap", "us_equity_small_cap",
                                 "crypto_major_spot", "not_tradable"])
def test_v2_bp_dispatch_equals_v1(cls):
    v1 = v1_scoring.load_json("cost_model.json")
    for side, entry, exit_ in ((1, 100.0, 110.0), (-1, 50.0, 49.5), (1, 700.12, 699.87)):
        assert scoring.net_return(side, entry, exit_, cls, _cm()) == v1_scoring.net_return(side, entry, exit_, cls, v1)
    assert scoring.cost_per_side_bps(cls, _cm()) == v1_scoring.cost_per_side_bps(cls, v1)


def test_options_class_has_no_bp_cost_or_return():
    with pytest.raises(TypeError):
        scoring.net_return(1, 1.0, 2.0, "us_equity_option_0dte", _cm())
    with pytest.raises(TypeError):
        scoring.cost_per_side_bps("us_equity_option_0dte", _cm())


# ------------------------------------------------------------------------------------- live e2-v1 unchanged


def test_live_e2_v1_package_is_the_released_one_byte_for_byte():
    info = v1_manifest.verify()
    assert info["version"] == BUILDS_ON_VERSION == "e2-v1"
    assert info["manifest_sha256"] == BUILDS_ON_MANIFEST_SHA256
    assert released.latest_entry("e2", path="evals/e2")["manifest_sha256"] == BUILDS_ON_MANIFEST_SHA256
    assert v1_manifest.file_sha256(v1_manifest.PACKAGE / "cost_model.json") == V1_COST_MODEL_SHA256
    assert manifest.verify_builds_on()["manifest_sha256"] == BUILDS_ON_MANIFEST_SHA256


def test_e2v2_is_its_own_released_version():
    info = manifest.verify()
    assert info["version"] == VERSION == "e2-v2"
    entry = released.latest_entry("e2", path="evals/e2v2")
    assert entry["version"] == VERSION and entry["manifest_sha256"] == info["manifest_sha256"]
    assert released.latest_entry("e2", path="evals/e2")["version"] == "e2-v1"


def test_the_timer_still_runs_e2_v1():
    unit = (REPO / "deploy" / "systemd" / "grid-e2-scoreboard.service.template").read_text(encoding="utf-8")
    assert "-m evals.e2 run" in unit and "e2v2" not in unit and "e2_scoreboard_e2-v1" in unit


def test_e2v2_has_no_ledger_writer():
    forbidden = {"evals.e2.chain", "evals.e2.board", "evals.e2.witness"}
    for path in manifest.PACKAGE.rglob("*.py"):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        for node in ast.walk(tree):
            mods: set[str] = set()
            if isinstance(node, ast.ImportFrom):
                mods = {node.module or ""} | {f"{node.module}.{a.name}" for a in node.names}
            elif isinstance(node, ast.Import):
                mods = {a.name for a in node.names}
            assert not mods & forbidden, f"{path.name} imports a ledger writer: {sorted(mods & forbidden)}"
            if isinstance(node, ast.Call) and getattr(node.func, "attr", None) in ("write_text", "write_bytes", "open"):
                raise AssertionError(f"{path.name} writes a file")
            if isinstance(node, ast.Name) and node.id == "open":
                raise AssertionError(f"{path.name} opens a file")
    assert "def run" not in (manifest.PACKAGE / "__main__.py").read_text(encoding="utf-8")


_RUN_V1 = r"""
import json, shutil, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
out, use_v2 = Path(sys.argv[2]), sys.argv[3] == "1"
if use_v2:
    from evals.e2v2 import manifest as m2, options as o, scoring as s2
    m2.verify(); m2.verify_builds_on()
    o.price_iron_fly(500, 5, {"sc": (2.1, 2.2), "sp": (2.0, 2.1), "lc": (0.3, 0.4), "lp": (0.2, 0.3)},
                     s2.load_cost_model(), exit_kind="intrinsic_proxy", settle=501.0)
    s2.net_return(1, 100.0, 101.0, "us_equity_etf_large", s2.load_cost_model())
from evals.e2 import board, scoring
from evals.e2.adapters.gex_levels import GexLevelsAdapter
from tests import e2_support as S
rules = S.rules()
log = out / "stream.jsonl"
S.write_chain(log, S.stream_records())
gex = out / "gex"
gex.mkdir()
shutil.copyfile(sys.argv[4], gex / "gex_levels_v1.jsonl")
adapters = [S.stream_adapter(log, rules, S.prices()), GexLevelsAdapter(gex, rules["streams"]["gex_levels_v1"])]
for now in (S.utc(2026, 10, 2, 15), S.utc(2026, 10, 2, 21, 30)):
    board.run(out / "board", adapters, now, rules=rules, cost_model=scoring.load_json("cost_model.json"),
              manifest_info=S.MANIFEST_INFO, code_sha=S.CODE_SHA)
"""


def test_a_v1_scoreboard_run_writes_the_same_bytes_with_or_without_e2v2(tmp_path):
    outputs = {}
    for use_v2 in ("0", "1"):
        out = tmp_path / f"run{use_v2}"
        out.mkdir()
        subprocess.run([sys.executable, "-c", _RUN_V1, str(REPO), str(out), use_v2, str(GEX_FIXTURE)],
                       check=True, cwd=REPO, timeout=300)
        files = sorted(p for p in (out / "board").iterdir() if p.is_file() and not p.name.startswith("."))
        outputs[use_v2] = {p.name: p.read_bytes() for p in files}
    assert set(outputs["0"]) >= {"e2_scoreboard_e2-v1.jsonl", "e2_scoreboard_e2-v1.anchors.jsonl",
                                 "latest_snapshot.json", "SCOREBOARD.md"}
    assert outputs["0"] == outputs["1"]


def test_v1_streams_score_identically_under_the_v2_cost_model(tmp_path):
    """The proposal's required check: v2's cost model over v1's inputs gives byte-identical metrics."""
    snaps, scores = {}, {}
    for name, cm in (("v1", v1_scoring.load_json("cost_model.json")), ("v2", _cm())):
        rules = S.rules()
        root = tmp_path / name
        root.mkdir()
        log = root / "stream.jsonl"
        S.write_chain(log, S.stream_records())
        gex = root / "gex"
        gex.mkdir()
        shutil.copyfile(GEX_FIXTURE, gex / "gex_levels_v1.jsonl")
        adapters = [S.stream_adapter(log, rules, S.prices()), GexLevelsAdapter(gex, rules["streams"]["gex_levels_v1"])]
        snaps[name] = board.run(root / "board", adapters, S.utc(2026, 10, 6, 1), rules=rules, cost_model=cm,
                                manifest_info=S.MANIFEST_INFO, code_sha=S.CODE_SHA, write_views=False)["snapshot"]
        from evals.e2.chain import Ledger

        scores[name] = [(r["unit"], json.dumps(r["metrics"], sort_keys=True))
                        for r in Ledger(root / "board", rules["version"]).read_all() if r["kind"] == "score"]
    assert scores["v1"] and scores["v1"] == scores["v2"]
    assert any("net_return" in m for _, m in scores["v1"])
    assert snaps["v1"]["aggregates_sha256"] == snaps["v2"]["aggregates_sha256"]
    assert snaps["v1"]["cost_model_sha256"] != snaps["v2"]["cost_model_sha256"]  # the model itself is v2
