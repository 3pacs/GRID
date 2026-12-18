"""M2 §2.2 outcome states as code: maturity, data and state for one verdict row at the read instant R.

This is the executable form of ``docs/research/m2-outcome-lineage-protocol-v0.md`` §2.2. Its rules are those of the
adopted map ``docs/research/m2-outcome-lineage-v0.json`` (``derivation``), and ``tests/test_m2_outcome_states.py``
checks it against every adopted fixture. Studies registered under M2 derive their states here.

Pure functions only: nothing here reads a database, a file or a clock.

- **Visibility** needs a post-commit witness bound to the run's ``run_id`` and ``review_sha256`` and timed at or
  before R. ``ingested_at`` is never read. A positive witness after R proves nothing about R, so a run is
  ``NOT_VISIBLE`` only on negative evidence: a complete scoped read of ``publication_review_runs`` for the run's day
  whose snapshot was acquired at or after R and did not return it, a complete exact-identity lookup, or an
  authoritative commit after R. Everything else is ``VISIBILITY_UNKNOWN``.
- **State** follows: visibility first, then ``UNKNOWN`` for an unrecognised unscorable cause, ``PENDING`` before the
  horizon, ``UNMEASURABLE`` for no horizon or nothing gradable, the verdict for a resolved row, and ``UNAVAILABLE`` for
  missing data only when the row was graded at or after its horizon (else ``NOT_ASSESSED``).
"""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import Any

#: Unscorable root-cause prefixes the grader writes, mapped to the data value (the adopted map's table).
UNSCORABLE_ROOT_CAUSE_PREFIXES: tuple[tuple[str, str], ...] = (
    ("no usable ", "MISSING_BASELINE"),
    ("unusable ", "UNUSABLE_ENDPOINT"),
    ("no price series for instrument", "NO_SOURCE"),
    ("level claim on ", "NOT_GRADABLE"),
    ("snapshot has no ", "NOT_GRADABLE"),
    ("direction claim without ", "NOT_GRADABLE"),
    ("level claim without ", "NOT_GRADABLE"),
    ("narrative present but no checkable claim", "NOT_GRADABLE"),
)
RESOLVED_STATE = {"confirmed": "CONFIRMED", "refuted": "REFUTED", "partially_confirmed": "PARTIAL"}
UNAVAILABLE_DATA = frozenset({"MISSING_BASELINE", "MISSING_ENDPOINT", "UNUSABLE_ENDPOINT", "NO_SOURCE"})
MATURED_DENOMINATOR = ("CONFIRMED", "REFUTED", "PARTIAL", "UNAVAILABLE")
SEPARATE_COUNTS = ("PENDING", "NOT_ASSESSED", "UNMEASURABLE", "UNKNOWN", "NOT_VISIBLE", "VISIBILITY_UNKNOWN")
QUALIFYING_WITNESSES = frozenset({"study_read", "timed_grader_confirmation"})
VISIBLE, NOT_VISIBLE, VISIBILITY_UNKNOWN = "VISIBLE", "NOT_VISIBLE", "VISIBILITY_UNKNOWN"
_SHA = re.compile(r"[0-9a-f]{64}")


@dataclass(frozen=True)
class Derived:
    maturity: str
    data: str
    state: str


def _ts(value: Any) -> datetime:
    out = value if isinstance(value, datetime) else datetime.fromisoformat(str(value))
    if out.utcoffset() is None:
        raise ValueError(f"timestamp {value!r} must be timezone-aware")
    return out


def negative_read_proves_absence(read: Mapping[str, Any], run: Mapping[str, Any], read_at: datetime) -> bool:
    """Every condition must hold; a missing field or an error never proves absence."""
    acquired = read.get("snapshot_acquired_at")
    if (read.get("source") != "primary" or read.get("error") is not None or not acquired
            or _ts(acquired) < read_at or read.get("table") != "publication_review_runs"):
        return False
    if read.get("lookup") == "exact_identity":
        qid, qsha = read.get("queried_run_id"), read.get("queried_review_sha256")
        return (type(qid) is int and qid == run["run_id"]
                and isinstance(qsha, str) and _SHA.fullmatch(qsha) is not None and qsha == run["review_sha256"]
                and read.get("completed") is True and read.get("found") is False)
    if read.get("lookup") == "scoped_list":
        ids = read.get("returned_run_ids")
        return (read.get("complete") is True and isinstance(ids, list)
                and read.get("publication_day") == run.get("publication_day") and run["run_id"] not in ids)
    return False


def run_visibility(run: Mapping[str, Any], read_at: datetime) -> str:
    """``VISIBLE`` on a positive witness by R; ``NOT_VISIBLE`` only on negative evidence; else ``VISIBILITY_UNKNOWN``."""
    witness = run.get("witness")
    if (witness and witness.get("kind") in QUALIFYING_WITNESSES and witness.get("observed_at") is not None
            and witness.get("run_id") == run["run_id"] and witness.get("review_sha256") == run["review_sha256"]
            and _ts(witness["observed_at"]) <= read_at):
        return VISIBLE
    for read in run.get("negative_reads") or []:
        if negative_read_proves_absence(read, run, read_at):
            return NOT_VISIBLE
    commit = run.get("authoritative_commit")
    if (commit and commit.get("source") == "trusted" and commit.get("run_id") == run["run_id"]
            and commit.get("review_sha256") == run["review_sha256"] and commit.get("committed_at")
            and _ts(commit["committed_at"]) > read_at):
        return NOT_VISIBLE
    return VISIBILITY_UNKNOWN


def data_of(verdict: str, claim_type: str, root_cause: str | None, maturity: str) -> str:
    if verdict in RESOLVED_STATE:
        return "PRESENT"
    if verdict == "unresolved":
        if claim_type in {"event", "causal"} or maturity == "NO_HORIZON":
            return "NOT_GRADABLE"
        return "MISSING_ENDPOINT" if maturity == "MATURE" else "AWAITING_ENDPOINT"
    if verdict != "unscorable":
        raise ValueError(f"unknown verdict {verdict!r}")
    cause = root_cause or ""
    return next((data for prefix, data in UNSCORABLE_ROOT_CAUSE_PREFIXES if cause.startswith(prefix)), "UNKNOWN_CAUSE")


def derive(*, verdict: str, claim_type: str, horizon_end: Any, root_cause: str | None, graded_at: Any,
           visibility: str, read_at: datetime) -> Derived:
    """§2.2 for one row whose run has ``visibility`` at R (see :func:`run_visibility`)."""
    if read_at.utcoffset() is None:
        raise ValueError("read_at must be timezone-aware")
    horizon = None if horizon_end is None else _ts(horizon_end)
    if horizon is None:
        maturity = "NO_HORIZON"
    else:
        maturity = "IMMATURE" if horizon > read_at else "MATURE"
    data = data_of(verdict, claim_type, root_cause, maturity)
    if visibility != VISIBLE:
        if visibility not in {NOT_VISIBLE, VISIBILITY_UNKNOWN}:
            raise ValueError(f"unknown visibility {visibility!r}")
        state = visibility
    elif data == "UNKNOWN_CAUSE":
        state = "UNKNOWN"
    elif maturity == "IMMATURE":
        state = "PENDING"
    elif maturity == "NO_HORIZON" or data == "NOT_GRADABLE":
        state = "UNMEASURABLE"
    elif data == "PRESENT":
        state = RESOLVED_STATE[verdict]
    elif data in UNAVAILABLE_DATA:
        assert horizon is not None
        # Only a grading at or after the horizon can say the input was missing at maturity.
        state = "UNAVAILABLE" if _ts(graded_at) >= horizon else "NOT_ASSESSED"
    else:  # pragma: no cover - the cases above are exhaustive
        raise AssertionError(f"no state for {maturity}/{data}")
    return Derived(maturity, data, state)


def derive_row(row: Mapping[str, Any], read_at: datetime) -> Derived:
    """:func:`derive` for a row in the adopted map's fixture shape (the row carries its ``run``)."""
    return derive(verdict=row["verdict"], claim_type=row["claim_type"], horizon_end=row["horizon_end"],
                  root_cause=row.get("root_cause"), graded_at=row["graded_at"],
                  visibility=run_visibility(row["run"], read_at), read_at=read_at)


def supersession_heads(runs: Sequence[Mapping[str, Any]]) -> list[Mapping[str, Any]]:
    """Runs no other run of ``runs`` supersedes (``supersedes_run_id``), in ``run_id`` order. One head is the day's
    run; more than one, or none (a cycle), is a forked day."""
    superseded = {r.get("supersedes_run_id") for r in runs}
    return sorted((r for r in runs if r["run_id"] not in superseded), key=lambda r: r["run_id"])


def count_states(states: Iterable[str]) -> dict[str, int]:
    """Every state with its count, the denominator states and the separate counts always present (zero or not)."""
    out = dict.fromkeys((*MATURED_DENOMINATOR, *SEPARATE_COUNTS), 0)
    for s in states:
        if s not in out:
            raise ValueError(f"state {s!r} is neither in the matured denominator nor a separate count")
        out[s] += 1
    return out
