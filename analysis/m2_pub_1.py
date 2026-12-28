"""M2-PUB-1: publication claim outcomes, the study registered on 2026-12-17 (#960, #1129).

The registered record is ``docs/research/m2-pub-1-registration.json``, pinned by ``tests/test_m2_pub_1_registration.py``.
This module is its study code, registration path step 4. Its tree sha256 is recorded in
``docs/research/m2-pub-1-code.json`` before W0. A code change after W0 abandons the study, and abandonment counts as a
failure (M2 S1).

It runs once, at R (``scripts/m2_pub_1_study.py``), and reads nothing before then. The parts:

- **Read and witness** (:func:`read_at_r`), the registered ``read_and_witness`` with §2.2's witness timing:
  - a *witness read*: a ``REPEATABLE READ READ ONLY`` snapshot on the primary, acquired at or before R. The
    ``run_id`` and ``review_sha256`` of every cohort-day run it returns are positive witnesses timed at or before R.
  - the *registered read*: one ``REPEATABLE READ READ ONLY`` snapshot on the primary, acquired at or after R, in two
    steps. Step 1 lists the cohort days' runs again (complete, so a run missing from it is negative evidence). It
    selects each day's head run among the runs witnessed by R and reads the claim identities of those heads. Those
    identities are written and hashed as the frozen run and claim set **before** step 2 reads verdict, evidence and
    root cause for exactly that set.

  A run first seen after R is never witnessed and never enters the frozen set. It is counted as
  ``VISIBILITY_UNKNOWN``.
- **Day selection** (:func:`select_days`): the head of each day's supersession chain among witnessed runs; two heads
  make ``DAY_FORKED``. A day is eligible only when the producer's ``receipt.json`` exists and the grader receipt
  (``WRITTEN`` or ``UNCHANGED``) carries an ``ingest_confirmation`` bound to the head run; else ``DAY_INELIGIBLE``.
- **States** (:mod:`analysis.m2_outcome_states`): M2 §2.2 at R for every frozen row. ``DUPLICATE_CLAIM`` counts a
  repeated ``claim_sha256`` within one publication once.
- **Cells** C1a, C1b, C2, C3 and the ``UNMEASURABLE`` counts, the S5 uncertainty, the S6 regimes, the S4 budget and
  the first-match GO / HOLD / RETIRE list, all as registered.

Everything after the read is pure and runs on fixtures in ``tests/test_m2_pub_1.py``.
"""

from __future__ import annotations

import hashlib
import json
import math
import re
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from statistics import NormalDist
from typing import Any
from zoneinfo import ZoneInfo

import numpy as np
import pandas as pd
from sqlalchemy import text

from analysis import m2_d1_custody as CUST
from analysis import m2_outcome_states as ST
from analysis.factory_session_calendar import PINS as CALENDAR_PINS
from analysis.offline_research_proof import bh_adjusted
from evals.e2.scoring import wilson_interval
from ingestion.market_calendar import MANIFEST_ROOT

ROOT = Path(__file__).resolve().parents[1]
RECORD_PATH = ROOT / "docs" / "research" / "m2-pub-1-registration.json"
#: The registered record's pin (tests/test_m2_pub_1_registration.py). The study refuses any other record.
RECORD_SHA256 = "0eb00f8b58661f1b2b2358bf30a6f68d98053469b44a0559e37b94c27a3a785f"
STUDY = "M2-PUB-1"
NY = ZoneInfo("America/New_York")

# ── registered constants (each is checked against the record by the tests) ───────────────────────────────────────
R = datetime(2027, 7, 15, 12, 0, tzinfo=UTC)
W0 = date(2027, 1, 4)
COHORT_FROM, COHORT_TO = date(2027, 1, 4), date(2027, 6, 30)
CHANNELS = ("thesis_snapshots", "market_briefings", "market_diary")
GRADER_VERSION = "grid/grade_publication_review-v3-range-pairing"
EXTRACTION_VERSION = "extract-v3"
C1_CHANNEL, C1_INSTRUMENT = "thesis_snapshots", "SPY"
SCORE = {"CONFIRMED": 1.0, "PARTIAL": 0.5, "REFUTED": 0.0, "UNAVAILABLE": 0.0}
SCORE_PARTIAL_ZERO = {**SCORE, "PARTIAL": 0.0}
VERDICT_SCORE = {"confirmed": 1.0, "partially_confirmed": 0.5, "refuted": 0.0}
DIRECTION_BAND_PCT = 0.5          # the grader's band (scripts/grade_publication_review.py), checked by a test
COST_BP, COST_SENSITIVITY_BP, C1B_GO_BP = 6, 12, 15
B, SEEDS = 10_000, {"C1a": 20270104, "C1b": 20270105}
BH_Q = 0.05
FLOORS = {"C1a": (100, 20), "C1b": (100, 20)}            # (days, ISO weeks)
C2_CELLS = ("^VIX", "^GSPC", "^VIX9D", "^VIX3M", "^IXIC", "T10Y2Y", "DGS2", "OTHER", "C2-ALL")
C2_FLOOR_CLAIMS, C2_FLOOR_DAYS, C2_UNKNOWN_HOLD, C2_REFUTED_LIMIT = 500, 60, 0.10, 0.05
C2_Z = NormalDist().inv_cdf(1 - 0.025 / 9)
C3_CHANNELS, C3_TYPES, C3_FLOOR = ("market_briefings", "market_diary"), ("direction", "level"), 100
EXCLUSION_LIMIT, UNKNOWN_LIMIT = 0.10, 0.01
BUDGET = {"run_rows": 700, "claim_rows": 6500, "spy_bars": 130, "market_state_records": 180, "receipt_files": 360,
          "runtime_min": 10, "output_mb": 30}
CLAIM_ROWS_CAP = 15_000
WITNESS_STATES = ("VISIBLE", "NOT_VISIBLE", "VISIBILITY_UNKNOWN")
_PCT = re.compile(r"^([+-]?[0-9]+(?:\.[0-9]+)?)% ")


class StudyError(RuntimeError):
    """The study cannot run as registered (wrong record, a read outside its timing rule, a broken input)."""


class LookaheadError(ValueError):
    """An input dated after the instant it was used at."""


class BudgetExceeded(Exception):
    """A read found more rows than the S4 budget allows; the look ends as ``HOLD_BUDGET`` (rule 0), never an abort.

    Raised before any verdict is read and before the frozen set is written; ``used`` holds the counts."""

    def __init__(self, used: Mapping[str, float], why: str) -> None:
        super().__init__(why)
        self.used, self.why = dict(used), why


# ── record and calendar ──────────────────────────────────────────────────────────────────────────────────────────

def load_record(path: Path = RECORD_PATH) -> dict[str, Any]:
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != RECORD_SHA256:
        raise StudyError("the registration record differs from its pin: this is not the registered M2-PUB-1")
    rec = json.loads(raw)
    if rec.get("status") != "REGISTERED" or rec.get("id") != STUDY:
        raise StudyError("the record is not the REGISTERED M2-PUB-1")
    return rec


@dataclass(frozen=True)
class Calendar:
    """Pinned XNYS sessions (date -> close instant, UTC)."""

    closes: Mapping[date, datetime]

    @property
    def sessions(self) -> list[date]:
        return sorted(self.closes)

    def baseline_session(self, at: datetime) -> date:
        """The last session whose close was complete at ``at``."""
        done = [d for d, c in self.closes.items() if c <= at]
        if not done:
            raise StudyError(f"no completed session before {at}")
        return max(done)

    def entry_session(self, stated_at: datetime) -> date:
        """The first session whose close is strictly after ``stated_at`` (C1b's entry)."""
        later = [d for d, c in self.closes.items() if c > stated_at]
        if not later:
            raise StudyError(f"no session close after {stated_at}")
        entry = min(later)
        if self.closes[entry] <= stated_at:  # pragma: no cover - guarded by the filter above
            raise LookaheadError("C1b entry at a close at or before stated_at")
        return entry


def load_calendar(root: Path = MANIFEST_ROOT) -> Calendar:
    """The registered forward manifest, checked against its pin."""
    name, sha = CALENDAR_PINS[2]
    raw = (root / name).read_bytes()
    if hashlib.sha256(raw).hexdigest() != sha:
        raise StudyError(f"calendar manifest {name} differs from its pin")
    doc = json.loads(raw)
    return Calendar({date.fromisoformat(s["key"].split(":")[1]): datetime.fromisoformat(s["closes"])
                     for s in doc["sessions"]})


def ny_date(ts: datetime) -> date:
    return ts.astimezone(NY).date()


def iso_week(d: date) -> str:
    y, w, _ = d.isocalendar()
    return f"{y}-W{w:02d}"


def canonical(obj: Any) -> bytes:
    return json.dumps(obj, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=str).encode("utf-8")


# ── inputs ───────────────────────────────────────────────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class Run:
    run_id: int
    publication_day: date
    review_sha256: str
    packet_sha256: str
    graded_at: datetime
    supersedes_run_id: int | None
    grader: Mapping[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ClaimIdentity:
    row_id: int
    run_id: int
    publication_day: date
    channel: str
    publication_id: str
    claim_sha256: str
    claim_type: str
    instrument: str | None
    stated_at: datetime
    horizon_end: datetime | None


@dataclass(frozen=True)
class ClaimOutcome:
    row_id: int
    verdict: str
    evidence: Sequence[Mapping[str, Any]]
    root_cause: str | None
    thesis_direction: str | None
    actual_direction: str | None


@dataclass(frozen=True)
class DayReceipts:
    """What the receipt files said at R (read by the caller; ``None`` when the file was absent)."""

    producer_present: bool
    grader_receipt: Mapping[str, Any] | None
    producer_sha256: str | None = None
    grader_sha256: str | None = None
    late: bool = False             # a receipt file modified after R (reported apart, changes nothing)


@dataclass(frozen=True)
class Row:
    """One frozen claim with its outcome and §2.2 state at R."""

    ident: ClaimIdentity
    outcome: ClaimOutcome
    graded_at: datetime
    maturity: str
    data: str
    state: str


# ── freeze: witness, heads, eligibility ─────────────────────────────────────────────────────────────────────────

@dataclass
class Selection:
    heads: dict[date, Run]                          # eligible days -> the head run
    day_status: dict[date, str]                     # every cohort day -> ELIGIBLE / DAY_FORKED / DAY_INELIGIBLE / ...
    run_visibility: dict[int, str]                  # every run seen by either read
    late_receipts: list[date]
    witness: dict[str, Any]
    day_reason: dict[date, str] = field(default_factory=dict)   # why a day is DAY_INELIGIBLE


def visibility_of_runs(witness_runs: Sequence[Run], witness_at: datetime, main_runs: Sequence[Run],
                       main_acquired_at: datetime, read_at: datetime | None = None) -> dict[int, str]:
    """§2.2 for every run either read returned. The witness read is the positive witness (timed at its snapshot,
    which must be at or before R); the registered read is a complete scoped list per day (snapshot at or after R)."""
    read_at = R if read_at is None else read_at
    if witness_at > read_at:
        raise StudyError("the witness read's snapshot was acquired after R: it proves nothing about R")
    if main_acquired_at < read_at:
        raise StudyError("the registered read's snapshot was acquired before R")
    by_day: dict[date, list[int]] = defaultdict(list)
    for r in main_runs:
        by_day[r.publication_day].append(r.run_id)
    witnessed = {r.run_id: r for r in witness_runs}
    out: dict[int, str] = {}
    for r in {**witnessed, **{m.run_id: m for m in main_runs}}.values():
        w = witnessed.get(r.run_id)
        run = {
            "run_id": r.run_id, "review_sha256": r.review_sha256, "publication_day": r.publication_day.isoformat(),
            "witness": ({"kind": "study_read", "run_id": w.run_id, "review_sha256": w.review_sha256,
                         "observed_at": witness_at.isoformat()} if w else None),
            "negative_reads": [{"source": "primary", "error": None, "snapshot_acquired_at": main_acquired_at.isoformat(),
                                "table": "publication_review_runs", "lookup": "scoped_list", "complete": True,
                                "publication_day": r.publication_day.isoformat(),
                                "returned_run_ids": by_day.get(r.publication_day, [])}],
            "authoritative_commit": None,
        }
        out[r.run_id] = ST.run_visibility(run, read_at)
    return out


def day_eligible(head: Run, receipts: DayReceipts | None) -> bool:
    if receipts is None or not receipts.producer_present:
        return False
    g = receipts.grader_receipt
    if not isinstance(g, Mapping) or g.get("state") not in {"WRITTEN", "UNCHANGED"}:
        return False
    conf = g.get("ingest_confirmation")
    return (isinstance(conf, Mapping) and type(conf.get("run_id")) is int and conf["run_id"] == head.run_id
            and conf.get("review_sha256") == head.review_sha256)


def cohort_days() -> list[date]:
    return [COHORT_FROM + timedelta(days=i) for i in range((COHORT_TO - COHORT_FROM).days + 1)]


def select_days(witness_runs: Sequence[Run], witness_at: datetime, main_runs: Sequence[Run],
                main_acquired_at: datetime, receipts: Mapping[date, DayReceipts],
                sessions: Iterable[date] | None = None) -> Selection:
    """Cohort days are every XNYS session in the window, plus any other window date with a run or a producer
    receipt. A day without a head run returned at R, or whose receipts do not bind the head, is DAY_INELIGIBLE
    (its reason kept in ``day_reason``); a non-session date with nothing published is NO_PUBLICATION, outside
    the cohort."""
    session_set = set(sessions if sessions is not None else load_calendar().sessions)
    vis = visibility_of_runs(witness_runs, witness_at, main_runs, main_acquired_at)
    in_main = {r.run_id for r in main_runs}
    frozen: dict[date, list[Run]] = defaultdict(list)
    for r in witness_runs:
        if vis[r.run_id] == "VISIBLE" and r.run_id in in_main and COHORT_FROM <= r.publication_day <= COHORT_TO:
            frozen[r.publication_day].append(r)
    witnessed_days = {r.publication_day for r in witness_runs}
    seen_days = {r.publication_day for r in (*witness_runs, *main_runs)}
    heads: dict[date, Run] = {}
    status: dict[date, str] = {}
    reason: dict[date, str] = {}
    for d in cohort_days():
        runs = frozen.get(d, [])
        rec = receipts.get(d)
        if not runs:
            published = d in seen_days or (rec is not None and rec.producer_present)
            if not published and d not in session_set:
                status[d] = "NO_PUBLICATION"
                continue
            status[d] = "DAY_INELIGIBLE"
            reason[d] = ("RUN_VANISHED" if d in witnessed_days else
                         "NO_RUN_BY_R" if published else "NO_PUBLICATION_ON_SESSION")
            continue
        hs = ST.supersession_heads([{"run_id": r.run_id, "supersedes_run_id": r.supersedes_run_id} for r in runs])
        if len(hs) != 1:
            status[d] = "DAY_FORKED"
            continue
        head = next(r for r in runs if r.run_id == hs[0]["run_id"])
        if day_eligible(head, rec):
            heads[d], status[d] = head, "ELIGIBLE"
        else:
            status[d], reason[d] = "DAY_INELIGIBLE", "RECEIPTS_DO_NOT_BIND_HEAD"
    late = sorted(d for d, rc in receipts.items() if rc.late)
    return Selection(heads, status, vis, late, {"witness_at": witness_at.isoformat(),
                                                "main_acquired_at": main_acquired_at.isoformat()}, reason)


def frozen_set(selection: Selection, identities: Sequence[ClaimIdentity]) -> tuple[list[ClaimIdentity], dict[str, Any]]:
    """The frozen claim set: identities of the selected heads, ``DUPLICATE_CLAIM`` counted once. Returns the set and
    its manifest (written and hashed before any verdict is read)."""
    heads = {h.run_id for h in selection.heads.values()}
    kept: list[ClaimIdentity] = []
    seen: set[tuple[int, str, str]] = set()
    duplicates = 0
    for c in sorted(identities, key=lambda c: c.row_id):
        if c.run_id not in heads:
            raise StudyError(f"claim row {c.row_id} is not from a selected head run")
        key = (c.run_id, c.publication_id, c.claim_sha256)
        if key in seen:
            duplicates += 1
            continue
        seen.add(key)
        kept.append(c)
    manifest = {
        "study": STUDY, "R": R.isoformat(), "witness": selection.witness,
        "runs": [{"day": d.isoformat(), "run_id": h.run_id, "review_sha256": h.review_sha256}
                 for d, h in sorted(selection.heads.items())],
        "claims": [{"row_id": c.row_id, "run_id": c.run_id, "publication_id": c.publication_id,
                    "claim_sha256": c.claim_sha256, "channel": c.channel, "claim_type": c.claim_type,
                    "instrument": c.instrument, "stated_at": c.stated_at.isoformat(),
                    "horizon_end": c.horizon_end.isoformat() if c.horizon_end else None} for c in kept],
        "duplicate_claims": duplicates,
    }
    manifest["sha256"] = hashlib.sha256(canonical({k: v for k, v in manifest.items()})).hexdigest()
    return kept, manifest


def derive_rows(selection: Selection, identities: Sequence[ClaimIdentity],
                outcomes: Mapping[int, ClaimOutcome]) -> list[Row]:
    """§2.2 at R for exactly the frozen set. Every frozen row must have its outcome (same snapshot)."""
    runs = {h.run_id: h for h in selection.heads.values()}
    rows = []
    for c in identities:
        o = outcomes.get(c.row_id)
        if o is None:
            raise StudyError(f"frozen claim row {c.row_id} has no outcome in the same snapshot")
        run = runs[c.run_id]
        d = ST.derive(verdict=o.verdict, claim_type=c.claim_type, horizon_end=c.horizon_end, root_cause=o.root_cause,
                      graded_at=run.graded_at, visibility=selection.run_visibility[c.run_id], read_at=R)
        rows.append(Row(c, o, run.graded_at, d.maturity, d.data, d.state))
    return rows


# ── C1: thesis direction x SPY ───────────────────────────────────────────────────────────────────────────────────

def actual_direction_of(pct: float) -> str:
    if pct > DIRECTION_BAND_PCT:
        return "bullish"
    if pct < -DIRECTION_BAND_PCT:
        return "bearish"
    return "neutral"


def direction_verdict(claimed: str, actual: str) -> str:
    if claimed == actual:
        return "confirmed"
    if claimed == "neutral" or actual == "neutral":
        return "partially_confirmed"
    return "refuted"


def recorded_move_pct(evidence: Sequence[Mapping[str, Any]]) -> float | None:
    """The grader's recorded move for a direction row (its ``grader`` evidence item), or None if absent/unparseable."""
    items = [e for e in evidence or [] if isinstance(e, Mapping) and e.get("source") == "grader"]
    if len(items) != 1:
        return None
    m = _PCT.match(str(items[0].get("observed") or ""))
    if not m:
        return None
    v = float(m.group(1))
    return v if math.isfinite(v) else None


def is_c1(row: Row) -> bool:
    c = row.ident
    return c.channel == C1_CHANNEL and c.claim_type == "direction" and c.instrument == C1_INSTRUMENT


@dataclass
class C1aResult:
    day_values: dict[date, float]
    day_values_partial_zero: dict[date, float]
    rows: int
    control_unparseable: int
    k2_day_values: dict[date, float]
    k2_unavailable: int


def c1a(rows: Sequence[Row], k2_direction: Callable[[Row], str | None] | None = None) -> C1aResult:
    """Accuracy lift over K1 (always bullish), on the grader's recorded move. UNAVAILABLE scores 0 in both arms."""
    per_day: dict[date, list[float]] = defaultdict(list)
    per_day_pz: dict[date, list[float]] = defaultdict(list)
    per_day_k2: dict[date, list[float]] = defaultdict(list)
    unparseable = k2_missing = n = 0
    for r in rows:
        if not is_c1(r) or r.state not in ST.MATURED_DENOMINATOR:
            continue
        if r.state == "UNAVAILABLE":
            s = k1 = s_pz = 0.0
            pct = None
        else:
            pct = recorded_move_pct(r.outcome.evidence)
            if pct is None:
                unparseable += 1          # CONTROL_UNPARSEABLE: dropped from both arms, counted
                continue
            k1 = VERDICT_SCORE[direction_verdict("bullish", actual_direction_of(pct))]
            s, s_pz = SCORE[r.state], SCORE_PARTIAL_ZERO[r.state]
            k1_pz = 0.0 if k1 == 0.5 else k1
        n += 1
        day = r.ident.publication_day
        per_day[day].append(s - k1)
        per_day_pz[day].append(s_pz - (k1 if r.state == "UNAVAILABLE" else k1_pz))
        if k2_direction is not None:
            k2 = k2_direction(r)
            if k2 is None or (pct is None and r.state != "UNAVAILABLE"):
                k2_missing += 1
            else:
                k2s = 0.0 if r.state == "UNAVAILABLE" else VERDICT_SCORE[direction_verdict(k2, actual_direction_of(pct))]
                per_day_k2[day].append(s - k2s)
    mean = {d: float(np.mean(v)) for d, v in per_day.items()}
    mean_pz = {d: float(np.mean(v)) for d, v in per_day_pz.items()}
    mean_k2 = {d: float(np.mean(v)) for d, v in per_day_k2.items()}
    return C1aResult(mean, mean_pz, n, unparseable, mean_k2, k2_missing)


def k2_direction_from_closes(closes: Sequence[tuple[date, float]], baseline: date, stated_at: datetime,
                             calendar: Calendar) -> str | None:
    """K2 persistence: the sign of SPY over the 3 sessions ending at the baseline session, ±0.5 % band.

    Every close used must have been complete at ``stated_at``; a close dated after it raises (house guard
    ``store.pit.PITStore.assert_no_lookahead`` on the release dates, plus the exact close instant)."""
    from store.pit import PITStore

    sessions = [d for d in calendar.sessions if d <= baseline][-4:]
    if len(sessions) < 4 or sessions[-1] != baseline:
        return None
    frame = pd.DataFrame({"feature_id": "SPY", "obs_date": [d for d, _ in closes],
                          "release_date": [d for d, _ in closes]})
    PITStore(None).assert_no_lookahead(frame, baseline)
    for d, _ in closes:
        if calendar.closes.get(d) is None or calendar.closes[d] > stated_at:
            raise LookaheadError(f"K2 was fed the {d} close, which was not complete at {stated_at}")
    by_day = dict(closes)
    a, b = by_day.get(sessions[0]), by_day.get(sessions[-1])
    if a is None or b is None or a <= 0:
        return None
    return actual_direction_of((b - a) / a * 100.0)


@dataclass
class C1bResult:
    day_values: dict[date, float]
    day_values_sensitivity: dict[date, float]
    economic_day_values: dict[date, float]
    positions: int
    tradable: int
    counts: dict[str, int]
    pre_publication_drift_bp: float | None


def c1b(rows: Sequence[Row], bars: Mapping[date, CUST.FundBar], calendar: Calendar) -> C1bResult:
    """Follow the thesis: side ±1 in SPY from the first close after stated_at to the horizon close, net of costs."""
    held = calendar.sessions
    per_day: dict[date, list[float]] = defaultdict(list)
    per_day_s: dict[date, list[float]] = defaultdict(list)
    per_day_e: dict[date, list[float]] = defaultdict(list)
    counts: Counter[str] = Counter()
    drift: list[float] = []
    positions = tradable = 0
    for r in rows:
        if not is_c1(r) or r.state not in ST.MATURED_DENOMINATOR:
            continue
        side = {"bullish": 1, "bearish": -1}.get(r.outcome.thesis_direction or "")
        if side is None:
            counts["NEUTRAL_NO_TRADE"] += 1
            continue
        positions += 1
        entry = calendar.entry_session(r.ident.stated_at)
        if calendar.closes[entry] <= r.ident.stated_at:
            raise LookaheadError("C1b entry at a close at or before stated_at")
        if r.ident.horizon_end is None:
            counts["NOT_TRADABLE"] += 1
            continue
        exit_ = ny_date(r.ident.horizon_end)
        if exit_ <= entry or exit_ not in calendar.closes:
            counts["NOT_TRADABLE"] += 1
            continue
        span = [d for d in held if entry <= d <= exit_]
        counts["REVISED_BAR_REPORTED"] += sum(1 for d in span if bars.get(d) is not None and bars[d].revised)
        tr = CUST.close_to_close_return(bars, entry, exit_, held)
        if tr is None:
            counts[CUST.UNAVAILABLE_PRICE] += 1
            continue
        tradable += 1
        gross = float(tr)
        day = r.ident.publication_day
        per_day[day].append(side * gross - COST_BP / 1e4)
        per_day_s[day].append(side * gross - COST_SENSITIVITY_BP / 1e4)
        per_day_e[day].append(gross - COST_BP / 1e4)
        pct = recorded_move_pct(r.outcome.evidence)
        if pct is not None and r.state != "UNAVAILABLE":
            drift.append(side * pct / 100.0 - side * gross)
    return C1bResult({d: float(np.mean(v)) for d, v in per_day.items()},
                     {d: float(np.mean(v)) for d, v in per_day_s.items()},
                     {d: float(np.mean(v)) for d, v in per_day_e.items()},
                     positions, tradable, dict(counts), float(np.mean(drift)) * 1e4 if drift else None)


# ── S5 uncertainty ───────────────────────────────────────────────────────────────────────────────────────────────

def block_bootstrap(day_values: Mapping[date, float], *, seed: int, b: int = B) -> dict[str, Any]:
    """Block bootstrap over ISO weeks of the publication date: B resamples of whole weeks with replacement. Returns the
    mean, the 95 % percentile interval and the one-sided p (share of bootstrap means at or below 0)."""
    if not day_values:
        return {"n_days": 0, "n_weeks": 0, "mean": None, "ci95": None, "p_one_sided": 1.0}
    weeks: dict[str, list[float]] = defaultdict(list)
    for d in sorted(day_values):
        weeks[iso_week(d)].append(day_values[d])
    blocks = [np.asarray(weeks[k]) for k in sorted(weeks)]
    sums = np.array([x.sum() for x in blocks])
    sizes = np.array([len(x) for x in blocks])
    rng = np.random.default_rng(seed)
    idx = rng.integers(0, len(blocks), size=(b, len(blocks)))
    means = sums[idx].sum(axis=1) / sizes[idx].sum(axis=1)
    mean = float(np.mean(list(day_values.values())))
    lo, hi = np.percentile(means, [2.5, 97.5])
    return {"n_days": len(day_values), "n_weeks": len(blocks), "mean": mean, "ci95": [float(lo), float(hi)],
            "p_one_sided": float(np.mean(means <= 0.0))}


def confirmatory_verdicts(c1a_days: Mapping[date, float], c1b_days: Mapping[date, float]) -> dict[str, Any]:
    """C1a and C1b: floors, block bootstrap, BH over the family F_PUB, cell verdicts."""
    out: dict[str, Any] = {}
    for cell, days in (("C1a", c1a_days), ("C1b", c1b_days)):
        boot = block_bootstrap(days, seed=SEEDS[cell])
        min_days, min_weeks = FLOORS[cell]
        boot["floor_met"] = boot["n_days"] >= min_days and boot["n_weeks"] >= min_weeks
        out[cell] = boot
    pvals = [out[c]["p_one_sided"] if out[c]["floor_met"] else 1.0 for c in ("C1a", "C1b")]
    for cell, q in zip(("C1a", "C1b"), bh_adjusted(pvals), strict=True):
        out[cell]["bh_q"] = q
        if not out[cell]["floor_met"]:
            out[cell]["verdict"] = "UNDERPOWERED"
        elif q <= BH_Q and (out[cell]["mean"] or 0.0) > 0:
            out[cell]["verdict"] = "PASS"
        else:
            out[cell]["verdict"] = "FAIL"
    return out


# ── C2: figure quality ───────────────────────────────────────────────────────────────────────────────────────────

def c2_cell_of(instrument: str | None) -> str:
    return instrument if instrument in C2_CELLS[:-2] else "OTHER"


def design_effect(clusters: Mapping[Any, Sequence[float]]) -> float:
    """DE = 1 + (mean cluster size - 1) x ICC, ICC by the one-way ANOVA estimator over clusters, floored at 1."""
    groups = [np.asarray(v, dtype=float) for v in clusters.values() if len(v)]
    k = len(groups)
    n_total = sum(len(g) for g in groups)
    if k < 2 or n_total <= k:
        return 1.0
    grand = np.concatenate(groups).mean()
    msb = sum(len(g) * (g.mean() - grand) ** 2 for g in groups) / (k - 1)
    msw = sum(((g - g.mean()) ** 2).sum() for g in groups) / (n_total - k)
    n0 = (n_total - sum(len(g) ** 2 for g in groups) / n_total) / (k - 1)
    denom = msb + (n0 - 1) * msw
    icc = 0.0 if denom <= 0 else (msb - msw) / denom
    de = 1.0 + (n_total / k - 1.0) * icc
    return max(1.0, float(de))


def c2(rows: Sequence[Row]) -> dict[str, Any]:
    cells: dict[str, list[Row]] = defaultdict(list)
    for r in rows:
        if r.ident.claim_type != "data_quality":
            continue
        cells[c2_cell_of(r.ident.instrument)].append(r)
        cells["C2-ALL"].append(r)
    out: dict[str, Any] = {}
    for cell in C2_CELLS:
        rs = cells.get(cell, [])
        states = ST.count_states(r.state for r in rs)
        matured = [r for r in rs if r.state in ST.MATURED_DENOMINATOR]
        clusters: dict[date, list[float]] = defaultdict(list)
        for r in matured:
            clusters[r.ident.publication_day].append(1.0 if r.state == "REFUTED" else 0.0)
        n, refuted, days = len(matured), sum(1 for r in matured if r.state == "REFUTED"), len(clusters)
        de = design_effect(clusters)
        lo_hi = wilson_interval(refuted / de, n / de, z=C2_Z) if n else None
        unknown_share = states["UNKNOWN"] / len(rs) if rs else 0.0
        if n < C2_FLOOR_CLAIMS or days < C2_FLOOR_DAYS:
            verdict = "UNDERPOWERED"
        elif unknown_share > C2_UNKNOWN_HOLD:
            verdict = "HOLD_QUALITY"
        elif lo_hi[1] <= C2_REFUTED_LIMIT:
            verdict = "PASS"
        elif lo_hi[0] > C2_REFUTED_LIMIT:
            verdict = "FAIL"
        else:
            verdict = "HOLD_QUALITY"
        out[cell] = {"rows": len(rs), "states": states, "matured": n, "refuted": refuted, "days": days,
                     "design_effect": de, "n_effective": n / de if n else 0.0,
                     "refuted_share": refuted / n if n else None, "wilson": list(lo_hi) if lo_hi else None,
                     "unknown_share": unknown_share, "verdict": verdict,
                     "unknown_cause_rows": sum(1 for r in rs if r.data == "UNKNOWN_CAUSE")}
    return out


# ── C3 and UNMEASURABLE counts (descriptive) ─────────────────────────────────────────────────────────────────────

def horizon_bucket(stated_at: datetime, horizon_end: datetime | None) -> str:
    if horizon_end is None:
        return "none"
    s, h = ny_date(stated_at), ny_date(horizon_end)
    if h == s:
        return "close"
    return "week" if h >= s + timedelta(days=7) else "next_close"


def c3(rows: Sequence[Row], selection: Selection) -> dict[str, Any]:
    """Counts and rates only. The extraction-model set is pinned to the first eligible cohort day's head run (chosen
    without any outcome); rows from runs with another set are OUT_OF_SETUP for C3 only."""
    first = min(selection.heads) if selection.heads else None
    pinned = sorted((selection.heads[first].grader or {}).get("extraction_models") or []) if first else []
    runs = {h.run_id: h for h in selection.heads.values()}
    cells: dict[str, list[Row]] = defaultdict(list)
    out_of_setup = 0
    for r in rows:
        c = r.ident
        if c.channel not in C3_CHANNELS or c.claim_type not in C3_TYPES:
            continue
        if sorted((runs[c.run_id].grader or {}).get("extraction_models") or []) != pinned:
            out_of_setup += 1
            continue
        cells[f"{c.claim_type}|{horizon_bucket(c.stated_at, c.horizon_end)}"].append(r)
    table = {}
    for key, rs in sorted(cells.items()):
        states = ST.count_states(r.state for r in rs)
        matured = sum(states[s] for s in ST.MATURED_DENOMINATOR)
        table[key] = {"rows": len(rs), "states": states, "matured": matured,
                      "confirmed_share": states["CONFIRMED"] / matured if matured else None,
                      "floor_met": matured >= C3_FLOOR}
    return {"pinned_extraction_models": pinned, "out_of_setup": out_of_setup, "cells": table}


def unmeasurable_counts(rows: Sequence[Row]) -> dict[str, dict[str, int]]:
    out: dict[str, Counter[str]] = defaultdict(Counter)
    for r in rows:
        if r.state == "UNMEASURABLE":
            out[r.ident.channel][f"{r.ident.claim_type}|{r.data}"] += 1
    return {k: dict(sorted(v.items())) for k, v in sorted(out.items())}


# ── S6 regimes (reported, no verdict) ────────────────────────────────────────────────────────────────────────────

# One market-state record per cohort day, read at the day's first C1 ``stated_at`` (``known_at`` = that instant), so
# it was known before every C1 row of the day; the per-day C1 values are split by it. Disclosed in the code record.

def regime_of(record: Mapping[str, Any] | None) -> dict[str, str]:
    """VIX label {low, below} / normal / {above, high} and the sign of spy_vs_200d, or REGIME_UNKNOWN."""
    variables = (record or {}).get("variables") or {}
    vix, trend = variables.get("vix") or {}, variables.get("spy_vs_200d") or {}
    label = vix.get("label") if vix.get("status") == "ok" else None
    vix_group = {"low": "low", "below": "low", "normal": "normal", "above": "high", "high": "high"}.get(label or "",
                                                                                                        "REGIME_UNKNOWN")
    value = trend.get("value") if trend.get("status") == "ok" else None
    ok = isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)
    sign = ("above" if value > 0 else "at_or_below") if ok else "REGIME_UNKNOWN"
    return {"vix": vix_group, "spy_vs_200d": sign}


def regimes(day_regime: Mapping[date, Mapping[str, str]], series: Mapping[str, Mapping[date, float]]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for split in ("vix", "spy_vs_200d"):
        groups: dict[str, dict[str, list[float]]] = defaultdict(lambda: defaultdict(list))
        for name, days in series.items():
            for d, v in days.items():
                groups[(day_regime.get(d) or {}).get(split, "REGIME_UNKNOWN")][name].append(v)
        out[split] = {g: {n: {"n": len(v), "mean": float(np.mean(v)) if v else None} for n, v in per.items()}
                      for g, per in sorted(groups.items())}
    return out


# ── S4 budget and the decision list ──────────────────────────────────────────────────────────────────────────────

def budget_check(used: Mapping[str, float]) -> dict[str, Any]:
    over = sorted(k for k, cap in BUDGET.items() if used.get(k, 0) > 2 * cap)
    return {"used": dict(used), "budget": BUDGET, "over_2x": over, "hold_budget": bool(over)}


def exclusion_shares(selection: Selection, rows: Sequence[Row], c1a_res: C1aResult, c1b_res: C1bResult) -> dict[str, Any]:
    days = [d for d, s in selection.day_status.items() if s != "NO_PUBLICATION"]
    bad_days = sum(1 for d in days if selection.day_status[d] in {"DAY_INELIGIBLE", "DAY_FORKED"})
    c1 = [r for r in rows if is_c1(r)]
    matured = sum(1 for r in c1 if r.state in ST.MATURED_DENOMINATOR)
    states = Counter(r.state for r in c1)

    def share(num: int, den: int) -> float:
        return num / den if den else 0.0
    return {
        "days_ineligible_or_forked": share(bad_days, len(days)),
        "not_assessed": share(states["NOT_ASSESSED"], matured),
        "unavailable": share(states["UNAVAILABLE"], matured),
        "control_unparseable": share(c1a_res.control_unparseable, matured),
        "unavailable_price": share(c1b_res.counts.get(CUST.UNAVAILABLE_PRICE, 0), c1b_res.positions),
        "unknown": share(states["UNKNOWN"], len(c1)),
        "cohort_days": len(days), "c1_rows": len(c1), "c1_matured": matured,
    }


def decide(excl: Mapping[str, float], conf: Mapping[str, Any], budget: Mapping[str, Any]) -> dict[str, Any]:
    """The registered first-match list (D0 §5.4 form), after M2 §4's HOLD_BUDGET."""
    if budget.get("hold_budget"):
        return {"decision": "HOLD_BUDGET", "rule": 0, "why": budget["over_2x"]}
    over = [k for k in ("days_ineligible_or_forked", "not_assessed", "unavailable", "control_unparseable",
                        "unavailable_price") if excl[k] > EXCLUSION_LIMIT]
    if excl["unknown"] > UNKNOWN_LIMIT:
        over.append("unknown")
    if over:
        return {"decision": "HOLD", "rule": 1, "why": over}
    a, b = conf["C1a"]["verdict"], conf["C1b"]["verdict"]
    if "UNDERPOWERED" in (a, b):
        return {"decision": "HOLD", "rule": 2, "why": {"C1a": a, "C1b": b}}
    if a == "FAIL" and b == "FAIL":
        return {"decision": "RETIRE", "rule": 3,
                "why": "thesis direction is not cited as a forecast; it stays published as narrative"}
    if a == "PASS" and b == "PASS" and (conf["C1b"]["mean"] or 0.0) * 1e4 >= C1B_GO_BP:
        return {"decision": "GO", "rule": 4,
                "why": "candidate report: the owner may register thesis direction as an E2 stream (L6)"}
    return {"decision": "HOLD", "rule": 5, "why": {"C1a": a, "C1b": b, "c1b_mean_bp": (conf["C1b"]["mean"] or 0) * 1e4}}


# ── the whole analysis on frozen inputs (pure) ───────────────────────────────────────────────────────────────────

@dataclass
class Inputs:
    selection: Selection
    rows: list[Row]
    spy_bars: dict[date, CUST.FundBar]
    calendar: Calendar
    k2_closes: Mapping[int, tuple[Sequence[tuple[date, float]], date]] = field(default_factory=dict)
    day_regime: Mapping[date, Mapping[str, str]] = field(default_factory=dict)
    used: Mapping[str, float] = field(default_factory=dict)


def analyse(inp: Inputs) -> dict[str, Any]:
    def k2(r: Row) -> str | None:
        got = inp.k2_closes.get(r.ident.row_id)
        if got is None:
            return None
        closes, baseline = got
        return k2_direction_from_closes(closes, baseline, r.ident.stated_at, inp.calendar)

    a = c1a(inp.rows, k2)
    b = c1b(inp.rows, inp.spy_bars, inp.calendar)
    conf = confirmatory_verdicts(a.day_values, b.day_values)
    excl = exclusion_shares(inp.selection, inp.rows, a, b)
    budget = budget_check(inp.used)
    c1_states = ST.count_states(r.state for r in inp.rows if is_c1(r))
    return {
        "study": STUDY, "R": R.isoformat(), "record_sha256": RECORD_SHA256,
        "days": dict(Counter(inp.selection.day_status.values())),
        "day_ineligible_reasons": dict(Counter(inp.selection.day_reason.values())),
        "late_receipts": [d.isoformat() for d in inp.selection.late_receipts],
        "runs": dict(Counter(inp.selection.run_visibility.values())),
        "states_all": ST.count_states(r.state for r in inp.rows),
        "C1": {"states": c1_states,
               "C1a": {**conf["C1a"], "rows": a.rows, "control_unparseable": a.control_unparseable,
                       "sensitivity_partial_zero": block_bootstrap(a.day_values_partial_zero, seed=SEEDS["C1a"]),
                       "K2_persistence": {"lift_vs_K2": block_bootstrap(a.k2_day_values, seed=SEEDS["C1a"]),
                                          "unavailable": a.k2_unavailable, "judged": False}},
               "C1b": {**conf["C1b"], "positions": b.positions, "tradable": b.tradable, "counts": b.counts,
                       "sensitivity_12bp": block_bootstrap(b.day_values_sensitivity, seed=SEEDS["C1b"]),
                       "economic_control_long": block_bootstrap(b.economic_day_values, seed=SEEDS["C1b"]),
                       "pre_publication_drift_bp": b.pre_publication_drift_bp}},
        "C2": c2(inp.rows),
        "C3": c3(inp.rows, inp.selection),
        "UNMEASURABLE_COUNTS": unmeasurable_counts(inp.rows),
        "regimes": regimes(inp.day_regime, {"C1a": a.day_values, "C1b": b.day_values}),
        "exclusions": excl,
        "budget": budget,
        "decision": decide(excl, conf, budget),
    }


# ── the read at R (the only part that touches the database or files) ────────────────────────────────────────────

_CLOCK = text("SELECT clock_timestamp() AS clk, transaction_timestamp() AS txn, pg_is_in_recovery() AS replica")
_RUNS = text("SELECT id, publication_day, review_sha256, packet_sha256, graded_at, supersedes_run_id, grader "
             "FROM publication_review_runs WHERE publication_day >= :a AND publication_day <= :b ORDER BY id")
_IDENTITIES = text("SELECT id, run_id, publication_day, channel, publication_id, claim_sha256, claim_type, instrument, "
                   "stated_at, horizon_end FROM publication_claim_verdicts WHERE run_id = ANY(CAST(:ids AS bigint[])) "
                   "ORDER BY id")
_OUTCOMES = text("SELECT id, verdict, evidence, root_cause, thesis_direction, actual_direction "
                 "FROM publication_claim_verdicts WHERE id = ANY(CAST(:ids AS bigint[])) ORDER BY id")


def _aware(v: Any) -> datetime:
    return v.replace(tzinfo=UTC) if v.utcoffset() is None else v.astimezone(UTC)


def _run(m: Mapping[str, Any]) -> Run:
    grader = m["grader"] if isinstance(m["grader"], Mapping) else json.loads(m["grader"] or "{}")
    return Run(int(m["id"]), m["publication_day"], m["review_sha256"], m["packet_sha256"], _aware(m["graded_at"]),
               m["supersedes_run_id"], grader)


def _snapshot(conn: Any) -> tuple[datetime, datetime]:
    row = conn.execute(_CLOCK).mappings().one()
    if row["replica"]:
        raise StudyError("the read must run on the primary, not a replica")
    return _aware(row["clk"]), _aware(row["txn"])


def readonly_rr(engine: Any) -> Any:
    return engine.execution_options(isolation_level="REPEATABLE READ", postgresql_readonly=True)


def witness_read(engine: Any) -> tuple[list[Run], datetime]:
    """Snapshot acquired at or before R (its first statement's clock is at or before R, and the snapshot precedes it)."""
    with readonly_rr(engine).connect() as conn:
        clk, _ = _snapshot(conn)
        if clk > R:
            raise StudyError(f"witness snapshot at {clk.isoformat()} is after R")
        runs = [_run(m) for m in conn.execute(_RUNS, {"a": COHORT_FROM, "b": COHORT_TO}).mappings()]
    return runs, clk


def read_at_r(engine: Any, *, witness_runs: Sequence[Run], witness_at: datetime,
              receipts: Mapping[date, DayReceipts], write_frozen: Callable[[dict[str, Any]], None],
              ) -> tuple[Selection, list[ClaimIdentity], dict[str, Any], dict[int, ClaimOutcome]]:
    """The registered read, in one snapshot acquired at or after R. ``write_frozen`` must persist the frozen set (and
    its sha256) before it returns; only then are verdicts read. Rows beyond the budget raise :class:`BudgetExceeded`
    (before any verdict), which the run records as ``HOLD_BUDGET``."""
    with readonly_rr(engine).connect() as conn:
        _, txn = _snapshot(conn)
        if txn < R:
            raise StudyError(f"registered snapshot began at {txn.isoformat()}, before R")
        main_runs = [_run(m) for m in conn.execute(_RUNS, {"a": COHORT_FROM, "b": COHORT_TO}).mappings()]
        if len(main_runs) > 2 * BUDGET["run_rows"]:
            raise BudgetExceeded({"run_rows": len(main_runs)}, "run rows above twice the budget")
        sel = select_days(witness_runs, witness_at, main_runs, txn, receipts)
        ids = sorted(h.run_id for h in sel.heads.values())
        idents = [ClaimIdentity(int(m["id"]), int(m["run_id"]), m["publication_day"], m["channel"],
                                m["publication_id"], m["claim_sha256"], m["claim_type"], m["instrument"],
                                _aware(m["stated_at"]), _aware(m["horizon_end"]) if m["horizon_end"] else None)
                  for m in conn.execute(_IDENTITIES, {"ids": ids}).mappings()]
        if len(idents) > CLAIM_ROWS_CAP:
            raise BudgetExceeded({"run_rows": len(main_runs), "claim_rows": len(idents)},
                                 f"claim rows above the registered cap of {CLAIM_ROWS_CAP}")
        frozen, manifest = frozen_set(sel, idents)
        write_frozen(manifest)
        outcomes = {}
        for m in conn.execute(_OUTCOMES, {"ids": [c.row_id for c in frozen]}).mappings():
            ev = m["evidence"] if isinstance(m["evidence"], list) else json.loads(m["evidence"] or "[]")
            outcomes[int(m["id"])] = ClaimOutcome(int(m["id"]), m["verdict"], ev, m["root_cause"],
                                                  m["thesis_direction"], m["actual_direction"])
    return sel, frozen, manifest, outcomes


def read_receipts(packet_root: Path, review_root: Path, days: Iterable[date]) -> dict[date, DayReceipts]:
    """Each cohort day's producer and grader receipt files as they stand at the read, with their sha256."""
    out = {}
    for d in days:
        prod, grad = packet_root / d.isoformat() / "receipt.json", review_root / d.isoformat() / "grader-receipt.json"
        late = False
        p_sha = g_sha = None
        g = None
        if prod.is_file():
            p_sha = hashlib.sha256(prod.read_bytes()).hexdigest()
            late |= datetime.fromtimestamp(prod.stat().st_mtime, UTC) > R
        if grad.is_file():
            raw = grad.read_bytes()
            g_sha = hashlib.sha256(raw).hexdigest()
            late |= datetime.fromtimestamp(grad.stat().st_mtime, UTC) > R
            try:
                g = json.loads(raw)
            except ValueError:
                g = None
        out[d] = DayReceipts(prod.is_file(), g, p_sha, g_sha, late)
    return out


def spy_bars(engine: Any, rows: Sequence[Row], calendar: Calendar, *,
             reader: Any = None, accepted: Sequence[str] | None = None) -> dict[date, CUST.FundBar]:
    """SPY bars for every C1b span, through the custody module (funds only, from W0, read-only, first stored)."""
    spans = []
    for r in rows:
        if is_c1(r) and r.state in ST.MATURED_DENOMINATOR and r.ident.horizon_end is not None:
            entry = calendar.entry_session(r.ident.stated_at)
            exit_ = ny_date(r.ident.horizon_end)
            if exit_ > entry:
                spans.append((entry, exit_))
    if not spans:
        return {}
    first, last = min(s for s, _ in spans), max(e for _, e in spans)
    sessions = [d for d in calendar.sessions if first <= d <= last and d >= W0]
    got = CUST.read_fund_bars(engine, ["SPY"], sessions, at=R, w0=W0, reader=reader, accepted=accepted)
    return got["SPY"]


def hold_budget_result(exc: BudgetExceeded) -> dict[str, Any]:
    """The look's result when a read overran the budget: ``HOLD_BUDGET`` (rule 0) with the counts; no cell is run."""
    budget = budget_check(exc.used)
    budget["hold_budget"] = True
    if not budget["over_2x"]:
        budget["over_2x"] = sorted(exc.used)
    return {"study": STUDY, "R": R.isoformat(), "record_sha256": RECORD_SHA256, "budget": budget,
            "stopped_at_read": exc.why, "decision": {"decision": "HOLD_BUDGET", "rule": 0, "why": exc.why}}


def result_json(result: Mapping[str, Any]) -> bytes:
    return json.dumps(result, indent=2, sort_keys=True, default=_default).encode("utf-8") + b"\n"


def _default(o: Any) -> Any:
    if isinstance(o, (date, datetime)):
        return o.isoformat()
    if isinstance(o, Decimal):
        return str(o)
    if hasattr(o, "__dataclass_fields__"):
        return asdict(o)
    raise TypeError(type(o).__name__)


# ── the code receipt (the tree sha256 recorded before W0) ───────────────────────────────────────────────────────

CODE_RECORD_PATH = ROOT / "docs" / "research" / "m2-pub-1-code.json"
#: The study code: a change to any of these after W0 abandons the study (counted as a failure, M2 S1).
TREE_FILES = ("analysis/m2_d1_custody.py", "analysis/m2_outcome_states.py", "analysis/m2_pub_1.py",
              "scripts/m2_pub_1_study.py")
#: Shared modules the study imports. Their hashes are recorded for drift reporting at R; they are not the tree.
DEPENDENCY_FILES = ("analysis/d1_visibility.py", "analysis/factory_session_calendar.py",
                    "analysis/offline_research_proof.py", "evals/e2/scoring.py", "evals/e2v3/d1_outcome.py",
                    "ingestion/d1_forward/price_capture.py", "ingestion/d1_forward/qualified_versions.py",
                    "ingestion/d1_forward/reader.py", "ingestion/market_calendar.py",
                    "intelligence/regime/market_state_reader.py", "store/observations.py", "store/pit.py")


def file_sha256(rel: str, root: Path = ROOT) -> str:
    return hashlib.sha256((root / rel).read_bytes()).hexdigest()


def tree_listing(root: Path = ROOT) -> str:
    """``sha256sum`` form: one ``<sha256>  <path>`` line per tree file, sorted by path, each ending in a newline."""
    return "".join(f"{file_sha256(p, root)}  {p}\n" for p in sorted(TREE_FILES))


def tree_sha256(root: Path = ROOT) -> str:
    return hashlib.sha256(tree_listing(root).encode("utf-8")).hexdigest()


def code_receipt(root: Path = ROOT) -> dict[str, Any]:
    """Check the running code against the recorded tree; report dependency drift. Raises if the tree differs."""
    rec = json.loads((root / "docs" / "research" / "m2-pub-1-code.json").read_text(encoding="utf-8"))
    if rec["registration"]["sha256"] != RECORD_SHA256:
        raise StudyError("the code record cites another registration")
    got = tree_sha256(root)
    if got != rec["tree_sha256"]:
        raise StudyError(f"study code tree {got} differs from the recorded {rec['tree_sha256']}: the study is abandoned")
    drift = sorted(p for p, sha in rec["dependencies_sha256"].items() if file_sha256(p, root) != sha)
    return {"tree_sha256": got, "dependency_drift": drift}
