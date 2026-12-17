"""D2-H2 / D2-H3 admission prep (#1129): the receipts are counts only and admit nothing."""

from __future__ import annotations

import hashlib
import importlib.util
import json
import re
from datetime import date
from pathlib import Path

from analysis import d0_admission as A
from analysis import d0_manifest as M

ROOT = Path(__file__).resolve().parents[1]
REC = "docs/research/d0-receipts/"
SCRIPT = ROOT / REC / "d2_forward_counts.py"
RESULT = ROOT / REC / "d2_forward_counts.result.json"
INPUT_KEYS = {"day", "half_day", "mids_minutes", "mids_src", "entry_1500", "exit_1550", "exit_1555", "bar_minutes",
              "bar_src", "bar_1529", "bar_1559", "regime_sample_1400", "regime_sample_1530"}


def _sha(rel: str) -> str:
    return hashlib.sha256((ROOT / rel).read_bytes()).hexdigest()


def _manifest() -> dict:
    return json.loads((ROOT / M.MANIFEST_PATH).read_text(encoding="utf-8"))


def _hyp(m: dict, hid: str) -> dict:
    return next(h for h in m["hypotheses"] if h["id"] == hid)


def test_manifest_still_validates_and_admits_nothing() -> None:
    m = _manifest()
    assert M.validate(m) == []
    assert not [h for h in m["hypotheses"] if h.get("status") == "ADMITTED"]
    assert not [i for i in m["inputs"] if i.get("admission_status") == "ADMITTED"]
    assert m["reviewer"]["signed"] is False and m["reviewer"]["session_id"] is None
    for hid in ("D2-H2", "D2-H3"):
        assert "admission" not in _hyp(m, hid)


def test_frozen_required_inputs_are_registered() -> None:
    m = _manifest()
    ids = {i["id"] for i in m["inputs"]}
    for hid in ("D2-H2", "D2-H3"):
        spec = A.frozen_hypothesis(hid)
        assert sorted(_hyp(m, hid)["required_inputs"]) == sorted(spec["required_inputs"])
        assert set(spec["required_inputs"]) <= ids


def test_receipts_match_their_files() -> None:
    m = _manifest()
    for iid in ("ledger.fly_shadow_1.fly_days", "live.schwab.chains_quotes_bars"):
        inp = next(i for i in m["inputs"] if i["id"] == iid)
        assert A.query_receipt_errors(inp["receipts"], ROOT, iid) == []
        assert A.file_receipt_errors(inp["clocks"]["first_availability_receipt"], ROOT, iid) == []
    for hid in ("D2-H2", "D2-H3"):
        rec = _hyp(m, hid)["coverage"]["receipt"]
        assert rec["sha256"] == _sha(rec["path"])


def test_interim_coverage_is_typed_but_cannot_admit() -> None:
    m = _manifest()
    for hid, floor in (("D2-H2", 100), ("D2-H3", 50)):
        cov = _hyp(m, hid)["coverage"]
        body = json.loads((ROOT / cov["receipt"]["path"]).read_text(encoding="utf-8"))
        assert body["interim"] is True and body["measured_n"] == cov["measured_n"] < floor
        errs = A.coverage_receipt_errors(hid, A.frozen_hypothesis(hid), cov, ROOT, date(2026, 12, 16), None)
        assert errs == [f"{hid}: coverage receipt: receipt count {cov['measured_n']} is below the frozen sample floor {floor}"]


def test_counts_script_reads_no_outcome_column() -> None:
    spec = importlib.util.spec_from_file_location("d2_forward_counts", SCRIPT)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    for sql in mod.LEDGER_SQL.values():
        cols = re.match(r"SELECT (.*?) FROM", sql).group(1).split(", ")
        assert cols == ["day", "version", "status", "reason", "graded_at"]
    source = SCRIPT.read_text(encoding="utf-8")
    assert "SELECT regime" not in source and "SELECT count(*) FROM level_snap_meta" in source


def test_counts_result_has_counts_only_and_no_host_paths() -> None:
    raw = RESULT.read_text(encoding="utf-8")
    out = json.loads(raw)
    assert out["query_sha256"] == _sha(REC + "d2_forward_counts.py")
    assert not re.search(r"/(data|home|etc|var)/", raw)
    for hid, key in (("D2-H2", "traded_sessions"), ("D2-H3", "qualifying_sessions")):
        part = out[hid]
        for row in part["rows"]:
            assert set(row) == {"day", "version", "status", "reason", "graded_at"}
        assert part[key] == sum(r["status"] == "traded" for r in part["rows"])
    for row in out["inputs_by_session"]:
        assert set(row) == INPUT_KEYS  # line timestamps and source tags only: no quote, spot or regime value
        for k in ("entry_1500", "exit_1550", "exit_1555"):
            assert set(row[k]) == {"minute", "src"}
    assert out["D2-H2"]["traded_sessions"] == 21 and out["D2-H3"]["qualifying_sessions"] == 0


def test_excluded_input_causes_cover_exactly_the_excluded_sessions() -> None:
    prep = _hyp(_manifest(), "D2-H2")["admission_prep"]
    excluded = [s.split(" ", 1)[0] for s in prep["excluded_input_sessions"]]
    causes = prep["excluded_input_causes"]
    assert sorted(causes) == sorted(excluded)  # one cause per excluded session, none for any other day
    rows = {r["day"]: r for r in json.loads(RESULT.read_text(encoding="utf-8"))["D2-H2"]["rows"]}
    for day, why in causes.items():
        assert date.fromisoformat(day).weekday() < 5 and rows[day]["status"] != "traded"
        assert why.strip()
