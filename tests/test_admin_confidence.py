"""The admin-only confidence cells: who teaches them, what they hold, and who can read them.

Offline. A fake engine stands in for the three tables; the PostgreSQL proof is
``tests/test_admin_confidence_pg.py``. The source guards at the end fail when a
second module reads the admin tables, asks for the private-use cohort, or wires
the admin reader into another route.
"""

from __future__ import annotations

import ast
import pathlib
import random
import warnings
from contextlib import contextmanager
from datetime import date, datetime, time, timedelta, timezone
from typing import Any
from zoneinfo import ZoneInfo

import pytest

from intelligence import admin_confidence as ac
from intelligence import confidence_calibration as cc
from intelligence import raw_confidence as rc
from intelligence.raw_confidence import GradedCall

NY = ZoneInfo("America/New_York")
REPO = pathlib.Path(__file__).resolve().parent.parent
ADMIN_TABLES = ("confidence_admin_cells", "confidence_admin_builds")
SKIP_DIRS = {"tests", "migrations", "notebooks", "pwa", "node_modules", ".git", ".venv", "venv",
             "__pycache__", "site-packages", ".claude"}


class _Result:
    def __init__(self, rows: list[Any]) -> None:
        self._rows = list(rows)

    def fetchall(self) -> list[Any]:
        return list(self._rows)

    def fetchone(self) -> Any:
        return self._rows[0] if self._rows else None

    def scalar(self) -> Any:
        return self._rows[0][0] if self._rows else None


class _FakeEngine:
    """Forecast rows, the shared reliability table and the two admin tables. A failed ``begin`` rolls back.

    A read of the forecasts through the public fragment gets no private-use
    row, as in PostgreSQL; the plain table gives every row.
    """

    def __init__(self, predictions=None, curves=None, fail_on: str | None = None) -> None:
        self.predictions = list(predictions or [])
        self.curves = dict(curves or {})
        self.cells: dict[tuple[str, float], dict[str, Any]] = {}
        self.builds: list[dict[str, Any]] = []
        self.fail_on = fail_on
        self.queries: list[str] = []

    @contextmanager
    def connect(self):
        yield self

    @contextmanager
    def begin(self):
        before = (dict(self.curves), dict(self.cells), list(self.builds))
        try:
            yield self
        except Exception:
            self.curves, self.cells, self.builds = before
            raise

    def execute(self, sql: Any, params: dict[str, Any] | None = None) -> Any:
        statement, params = str(sql).strip(), params or {}
        self.queries.append(statement)
        if self.fail_on and statement.startswith(self.fail_on):
            raise RuntimeError("planted failure")
        if statement.startswith("DELETE FROM confidence_admin_cells"):
            self.cells = {}
        elif statement.startswith("INSERT INTO confidence_admin_cells"):
            self.cells[(params["m"], params["lo"])] = dict(params)
        elif statement.startswith("INSERT INTO confidence_admin_builds"):
            self.builds.append(dict(params))
        elif "FROM confidence_admin_builds" in statement:
            newest = sorted(self.builds, key=lambda b: b["built_at"])[-1:]
            return _Result([(b["built_at"], b["days"], b["calls"], b["with_raw"], b["private"], b["cells"],
                             b["measured"], b["proven"]) for b in newest])
        elif "FROM confidence_admin_cells" in statement:
            kept = [c for _, c in sorted(self.cells.items()) if params["model"] in (None, c["m"])]
            if statement.startswith("SELECT COUNT"):
                return _Result([(len(kept),)])
            page = kept[params["offset"]:params["offset"] + params["limit"]]
            return _Result([(c["m"], c["lo"], c["hi"], c["calls"], c["private"], c["days"], c["months"],
                             c["measured"], c["hits"], c["excess"], c["p"], c["status"]) for c in page])
        elif statement.startswith("DELETE FROM confidence_reliability_curves"):
            self.curves = {k: v for k, v in self.curves.items() if not k[0].startswith(params["prefix"])}
        elif statement.startswith("INSERT INTO confidence_reliability_curves"):
            self.curves[(params["m"], params["lo"])] = (params["n"], params["h"], params["r"])
        elif "FROM confidence_reliability_curves" in statement:
            return _Result([(lo, *v) for (m, lo), v in self.curves.items() if m == params["m"]])
        elif "oracle_predictions" in statement:
            public_only = "schwab_o" in statement
            return _Result([row for row in self.predictions if not (public_only and row[8])])
        return _Result([])


@pytest.fixture(autouse=True)
def _clear_caches():
    rc.invalidate_cache()
    cc.invalidate_cache()
    yield
    rc.invalidate_cache()
    cc.invalidate_cache()


def _calls(months: int = 8, days: int = 5, private: str = "all", seed: int = 0) -> list[GradedCall]:
    """Each day 36 tickers are called; model ``m`` calls 6 of them at raw 0.65 and is right more often.

    ``private``: which forecasts are private-use (``all``, ``m`` or ``none``).
    """
    rng = random.Random(seed)
    calls = []
    for month in range(1, months + 1):
        base = rng.choice((0.25, 0.75))
        for day in range(1, days + 1):
            created, expiry = date(2027, month, day), date(2027, month, 26)
            for k in range(36):
                skilled = k >= 30
                calls.append(GradedCall(
                    "m" if skilled else "rest", 0.65 if skilled else None,
                    rng.random() < (min(0.98, base + 0.23) if skilled else base),
                    f"T{k}", True, created, expiry,
                    private == "all" or (private == "m" and skilled)))
    return calls


def _rows(calls: list[GradedCall]) -> list[tuple]:
    return [(c.model_name, None if c.raw is None else str(c.raw), c.hit, c.ticker, c.is_long,
             datetime.combine(c.created, time(10), timezone.utc), c.expiry,
             datetime.combine(c.expiry, time(20), NY), c.private) for c in calls]


def _engine(**calls_args: Any) -> _FakeEngine:
    return _FakeEngine(_rows(_calls(**calls_args)))


class TestBuild:
    def test_private_use_forecasts_teach_the_admin_table_and_not_the_public_one(self):
        engine = _engine(private="all")
        public = rc.build_raw_cells(engine)
        assert (public["calls"], public["cells"], public["failed"]) == (0, [], False)

        summary = ac.build_admin_cells(engine)
        assert summary == {"failed": False, "calls": 8 * 5 * 36, "calls_with_raw": 8 * 5 * 6,
                           "private_use_calls": 8 * 5 * 36, "cells": 1, "measured_cells": 1, "proven_cells": 1}
        [cell] = engine.cells.values()
        assert (cell["m"], cell["lo"], cell["calls"], cell["private"]) == ("m", 0.60, 240, 240)
        assert cell["measured"] and cell["status"] == "proven" and 0 < cell["hits"] <= 240
        assert engine.curves == {}  # nothing reaches the table the Oracle looks cells up in

    def test_the_public_table_learns_what_it_learned_before(self):
        """With the same forecasts public, both judge the same cell; the admin build changes nothing public."""
        engine = _engine(private="none")
        before = rc.build_raw_cells(engine)
        curves = dict(engine.curves)
        assert len(curves) == 1
        ac.build_admin_cells(engine)
        assert engine.curves == curves and rc.build_raw_cells(engine)["cells"] == before["cells"]
        [cell], [public] = engine.cells.values(), before["cells"]
        assert (cell["calls"], cell["hits"], cell["private"]) == (public["calls"], public["hits"], 0)

    def test_only_the_private_use_calls_of_a_cell_are_counted_as_private(self):
        engine = _engine(private="m")
        assert rc.build_raw_cells(engine)["cells"] == []  # the public cohort holds no call with a raw value
        summary = ac.build_admin_cells(engine)
        assert (summary["calls"], summary["private_use_calls"]) == (8 * 5 * 36, 8 * 5 * 6)
        [cell] = engine.cells.values()
        assert (cell["calls"], cell["private"]) == (240, 240)

    def test_a_small_cell_is_stored_with_its_coverage_and_no_number(self):
        engine = _engine(months=5, days=8)
        summary = ac.build_admin_cells(engine)
        assert (summary["cells"], summary["measured_cells"], summary["proven_cells"]) == (1, 0, 0)
        [cell] = engine.cells.values()
        assert (cell["calls"], cell["days"], cell["months"]) == (240, 40, 5)
        assert (cell["measured"], cell["hits"], cell["excess"], cell["p"], cell["status"]) == \
            (False, None, None, None, "provisional")

    def test_a_rebuild_replaces_the_cells_and_adds_a_build(self):
        engine = _engine()
        ac.build_admin_cells(engine)
        engine.predictions = []
        summary = ac.build_admin_cells(engine)
        assert (summary["calls"], summary["cells"]) == (0, 0)
        assert engine.cells == {} and len(engine.builds) == 2

    @pytest.mark.parametrize("fail_on", ["INSERT INTO confidence_admin_cells", "INSERT INTO confidence_admin_builds"])
    def test_a_failed_build_keeps_the_previous_cells(self, fail_on):
        engine = _engine()
        ac.build_admin_cells(engine)
        cells, builds = dict(engine.cells), list(engine.builds)
        engine.predictions = _rows(_calls(seed=3))
        engine.fail_on = fail_on
        assert ac.build_admin_cells(engine)["failed"]
        assert engine.cells == cells and engine.builds == builds

    def test_a_build_takes_the_build_lock_before_it_reads_or_writes(self):
        engine = _engine()
        ac.build_admin_cells(engine)
        assert engine.queries[0].startswith("SELECT pg_advisory_xact_lock(")
        assert "oracle_predictions" in engine.queries[1]

    def test_the_summary_the_nightly_job_prints_holds_counts_only(self):
        summary = ac.build_admin_cells(_engine())
        assert all(isinstance(v, (bool, int)) for v in summary.values())

    def test_calls_graded_before_their_close_teach_nothing(self):
        early = [(*row[:7], row[5], row[8]) for row in _rows(_calls())]  # graded when they were made
        engine = _FakeEngine(early)
        summary = ac.build_admin_cells(engine)
        assert (summary["calls"], summary["cells"], summary["failed"]) == (0, 0, False)

    def test_the_build_reads_the_raw_value_and_never_the_stored_confidence(self):
        import re

        engine = _engine()
        ac.build_admin_cells(engine)
        [query] = [q for q in engine.queries if "oracle_predictions" in q]
        assert ":raw_key" in query and "schwab_o" not in query
        assert not re.search(r"(?<![_\w])confidence(?![_\w])", query)


@pytest.mark.parametrize("flag", [False, None, 1, "true", "True", "yes", [True], object()])
def test_only_an_exact_true_reads_the_private_use_cohort(flag) -> None:
    """A truthy value is not permission (reviewer's mutant: a call site that coerces the flag)."""
    engine = _engine(private="all")
    assert rc.fairly_graded_calls(engine, 365, flag) == []
    assert rc.fairly_graded_calls(engine, 365, include_private=flag) == []
    assert all("schwab_o" in q for q in engine.queries)
    assert len(rc.fairly_graded_calls(engine, 365, include_private=True)) == 8 * 5 * 36
    assert "schwab_o" not in engine.queries[-1]


@pytest.mark.parametrize("raw_failed,admin_failed,code", [(False, False, 0), (False, True, 1), (True, False, 1)])
def test_the_nightly_job_fails_when_either_measurement_fails(monkeypatch, raw_failed, admin_failed, code) -> None:
    import db

    order: list[str] = []
    monkeypatch.setattr(db, "get_engine", lambda: "engine")
    monkeypatch.setattr(cc, "build_reliability_curves", lambda *_a, **_k: order.append("operational") or {})
    monkeypatch.setattr(rc, "build_raw_cells", lambda *_a, **_k: order.append("raw") or {"failed": raw_failed})
    monkeypatch.setattr(ac, "build_admin_cells", lambda *_a, **_k: order.append("admin") or {"failed": admin_failed})
    assert cc.main([]) == code
    assert order == ["operational", "raw", "admin"]  # the admin build runs even when the one before it failed


class TestTheOperationalLookups:
    """The lookups that feed a forecast read ``confidence_reliability_curves`` alone."""

    def test_neither_lookup_returns_an_admin_cell(self):
        engine = _engine()
        ac.build_admin_cells(engine)
        assert [c["status"] for c in engine.cells.values()] == ["proven"]
        engine.queries.clear()

        assert cc.calibrate_confidence(0.65, "m", engine) == 0.65
        assert rc.confidence_context(0.65, "m", engine) == {
            "confidence_raw": 0.65, "confidence_status": "unproven", "confidence_measured": None}
        assert rc.measured_rate(0.65, "m", engine) is None
        assert engine.queries and not any(t in q for q in engine.queries for t in ADMIN_TABLES)

    def test_no_model_name_reaches_an_admin_cell_through_the_lookup(self):
        engine = _engine()
        ac.build_admin_cells(engine)
        for name in ("m", "admin:m", "admin1:m", rc.RAW_CURVE_PREFIX + "m", "confidence_admin_cells", "%", ""):
            cc.invalidate_cache()
            rc.invalidate_cache()
            assert cc.calibrate_confidence(0.65, name, engine) == 0.65
            assert rc.measured_rate(0.65, name, engine) is None


class TestReadPayload:
    NOW = datetime(2027, 9, 1, 12, tzinfo=timezone.utc)

    @staticmethod
    def _built(engine: _FakeEngine, at: datetime) -> _FakeEngine:
        ac.build_admin_cells(engine)
        engine.builds[-1]["built_at"] = at
        return engine

    def test_before_any_build_the_whole_payload_is_unavailable(self):
        payload = ac.read_admin_cells(_FakeEngine(), now=self.NOW)
        assert (payload["available"], payload["status"], payload["as_of"], payload["stale"]) == \
            (False, "unavailable", None, None)
        assert payload["reason"] and payload["entries"] == [] and payload["total"] == 0 and payload["build"] is None

    def test_a_measured_cell_shows_its_numbers_and_its_coverage(self):
        engine = self._built(_engine(), self.NOW - timedelta(hours=6))
        payload = ac.read_admin_cells(engine, now=self.NOW)
        assert (payload["available"], payload["admin_only"], payload["cohort"]) == (True, True, ac.COHORT)
        assert (payload["as_of"], payload["stale"]) == ((self.NOW - timedelta(hours=6)).isoformat(), False)
        assert (payload["total"], payload["has_more"]) == (1, False)
        assert payload["build"]["private_use_calls"] == 8 * 5 * 36
        [entry] = payload["entries"]
        stored = engine.cells[("m", 0.60)]
        assert entry["coverage"] == {"calls": 240, "private_use_calls": 240, "created_days": 40, "expiry_months": 8}
        assert (entry["available"], entry["status"], entry["judgement"], entry["reason"]) == (True, "ok", "proven", None)
        assert entry["hits"] == stored["hits"] and entry["hit_rate"] == pytest.approx(stored["hits"] / 240)
        assert entry["excess_over_peers"] == stored["excess"] and entry["p"] == stored["p"]

    def test_a_small_cell_is_unavailable_with_the_reason_and_no_number(self):
        engine = self._built(_engine(months=5, days=8), self.NOW)
        [entry] = ac.read_admin_cells(engine, now=self.NOW)["entries"]
        assert (entry["available"], entry["status"]) == (False, "unavailable")
        assert entry["reason"] == "below the minimum coverage: 5 of 6 expiry months"
        assert [entry[k] for k in ("hits", "hit_rate", "excess_over_peers", "p", "judgement")] == [None] * 5
        assert entry["coverage"]["calls"] == 240

    def test_a_stored_cell_missing_a_number_is_never_shown_as_measured(self):
        engine = self._built(_engine(), self.NOW)
        engine.cells[("m", 0.60)]["hits"] = None
        [entry] = ac.read_admin_cells(engine, now=self.NOW)["entries"]
        assert (entry["available"], entry["hit_rate"], entry["reason"]) == \
            (False, None, "the stored cell is not a valid measurement")

    def test_a_small_cell_stored_as_measured_is_still_unavailable(self):
        """The table refuses this row; the reader does not rely on that (Codex review of 628cc753)."""
        engine = self._built(_engine(), self.NOW)
        engine.cells[("m", 0.60)].update(calls=12, private=12, days=3, months=1, measured=True,
                                         hits=9, excess=0.2, p=0.01, status="proven")
        [entry] = ac.read_admin_cells(engine, now=self.NOW)["entries"]
        assert (entry["available"], entry["status"]) == (False, "unavailable")
        assert entry["reason"] == "below the minimum coverage: 12 of 30 calls, 3 of 20 days, 1 of 6 expiry months"
        assert [entry[k] for k in ("judgement", "hits", "hit_rate", "excess_over_peers", "p")] == [None] * 5
        assert entry["coverage"] == {"calls": 12, "private_use_calls": 12, "created_days": 3, "expiry_months": 1}

    @pytest.mark.parametrize("bad", [{"p": 1.5}, {"p": float("nan")}, {"excess": 3.0}, {"excess": float("inf")},
                                     {"hits": 241}, {"hits": -1}, {"measured": 1}, {"status": "certain"}])
    def test_a_stored_number_out_of_range_is_not_shown(self, bad):
        engine = self._built(_engine(), self.NOW)
        engine.cells[("m", 0.60)].update(bad)
        [entry] = ac.read_admin_cells(engine, now=self.NOW)["entries"]
        assert (entry["available"], entry["hit_rate"], entry["p"], entry["judgement"]) == (False, None, None, None)
        assert entry["reason"] == "the stored cell is not a valid measurement"

    def test_the_three_reads_share_one_snapshot(self):
        engine = self._built(_engine(), self.NOW)
        engine.queries.clear()
        ac.read_admin_cells(engine, now=self.NOW)
        assert engine.queries[0] == "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"
        assert ["confidence_admin_builds" in q or "confidence_admin_cells" in q for q in engine.queries[1:]] == [True] * 3

    def test_a_missing_cell_is_a_reason_and_not_a_number(self):
        engine = self._built(_engine(), self.NOW)
        payload = ac.read_admin_cells(engine, model="nobody", now=self.NOW)
        assert (payload["total"], payload["entries"]) == (0, [])
        assert payload["reason"] == "no cell for model 'nobody' in the last build"
        empty = ac.read_admin_cells(self._built(_FakeEngine(), self.NOW), now=self.NOW)
        assert empty["available"] and empty["total"] == 0 and empty["reason"].startswith("the last build judged no cell")

    def test_an_old_build_is_marked_stale(self):
        engine = self._built(_engine(), self.NOW - timedelta(days=ac.STALE_AFTER_DAYS + 1))
        payload = ac.read_admin_cells(engine, now=self.NOW)
        assert (payload["stale"], payload["age_days"]) == (True, ac.STALE_AFTER_DAYS + 1)

    def test_pages_carry_total_and_has_more(self):
        engine = self._built(_engine(), self.NOW)
        engine.cells[("m", 0.70)] = {**engine.cells[("m", 0.60)], "lo": 0.70}
        first = ac.read_admin_cells(engine, limit=1, now=self.NOW)
        assert (first["total"], first["limit"], first["offset"], first["has_more"]) == (2, 1, 0, True)
        last = ac.read_admin_cells(engine, limit=1, offset=1, now=self.NOW)
        assert last["has_more"] is False and last["entries"][0]["bucket_lower"] == 0.70


# ── The API boundary ──────────────────────────────────────────────────

MARKER = "cell-from-private-use-forecasts"


@pytest.fixture
def client(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from api.routers import oracle

    reads: list[dict[str, Any]] = []

    def _read(engine, **kwargs):
        reads.append(kwargs)
        return {"available": True, "entries": [{"model_name": MARKER, "hit_rate": 0.7123}]}

    monkeypatch.setattr(oracle, "read_admin_cells", _read)
    monkeypatch.setattr(oracle, "get_db_engine", lambda: "engine")
    app = FastAPI()
    app.include_router(oracle.router)
    return TestClient(app), reads


def _token(**claims: Any) -> dict[str, str]:
    import jwt

    from api import auth

    _hash, secret, _hours = auth._get_settings()
    payload = {"sub": "test", "exp": datetime.now(timezone.utc) + timedelta(hours=1), **claims}
    return {"Authorization": "Bearer " + jwt.encode(payload, secret, algorithm="HS256")}


URL = "/api/v1/oracle/admin-confidence"


@pytest.mark.parametrize("headers,status", [
    ({}, 401),                                             # no token
    ({"Authorization": "Bearer not-a-jwt"}, 401),          # a forged token
    ("contributor", 403),
    ("no-role-claim", 403),                                # a token without a role is a contributor's
    ("unknown-role", 403),
])
def test_no_one_but_an_admin_reads_the_cells(client, headers, status) -> None:
    http, reads = client
    if headers == "contributor":
        headers = _token(role="contributor")
    elif headers == "no-role-claim":
        headers = _token()
    elif headers == "unknown-role":
        headers = _token(role="owner")
    for url in (URL, URL + "?model=m", URL + "?limit=1&offset=0"):
        response = http.get(url, headers=headers)
        assert response.status_code == status
        assert MARKER not in response.text and "hit_rate" not in response.text and "entries" not in response.text
    assert reads == []  # the tables were never read


def test_a_token_in_the_query_string_is_refused(client) -> None:
    http, reads = client
    token = _token(role="admin")["Authorization"].removeprefix("Bearer ")
    assert http.get(URL + "?token=" + token).status_code == 401 and reads == []


def test_an_admin_reads_them_and_the_answer_is_not_cached(client) -> None:
    http, reads = client
    response = http.get(URL + "?model=m&limit=5&offset=10", headers=_token(role="admin"))
    assert response.status_code == 200 and response.json()["entries"][0]["model_name"] == MARKER
    assert response.headers["Cache-Control"] == "no-store, private"
    assert response.headers["X-GRID-Audience"] == "private"
    assert reads == [{"model": "m", "limit": 5, "offset": 10}]


@pytest.mark.parametrize("query", ["?limit=0", "?limit=1001", "?offset=-1", "?model="])
def test_bad_parameters_are_refused_at_the_boundary(client, query) -> None:
    http, reads = client
    assert http.get(URL + query, headers=_token(role="admin")).status_code == 422 and reads == []


def test_an_unreadable_table_is_a_503_without_the_database_error(client, monkeypatch) -> None:
    from api.routers import oracle

    def _boom(engine, **kwargs):
        raise RuntimeError('relation "confidence_admin_cells" does not exist')

    monkeypatch.setattr(oracle, "read_admin_cells", _boom)
    http, _reads = client
    response = http.get(URL, headers=_token(role="admin"))
    assert response.status_code == 503 and "relation" not in response.text
    assert response.headers["Cache-Control"] == "no-store, private"


# ── Source guards: one module, one route ──────────────────────────────


def _modules() -> list[tuple[str, ast.AST]]:
    found = []
    for path in sorted(REPO.rglob("*.py")):
        rel = path.relative_to(REPO)
        if SKIP_DIRS.intersection(rel.parts):
            continue
        try:
            with warnings.catch_warnings():
                warnings.simplefilter("ignore", SyntaxWarning)
                found.append((rel.as_posix(), ast.parse(path.read_text(encoding="utf-8"))))
        except (SyntaxError, UnicodeDecodeError):
            continue
    return found


@pytest.fixture(scope="module")
def modules() -> list[tuple[str, ast.AST]]:
    return _modules()


def _docstrings(tree: ast.AST) -> set[int]:
    ids: set[int] = set()
    for node in ast.walk(tree):
        body = getattr(node, "body", None)
        if isinstance(body, list) and body and isinstance(body[0], ast.Expr) \
                and isinstance(body[0].value, ast.Constant) and isinstance(body[0].value.value, str):
            ids.add(id(body[0].value))
    return ids


def test_only_the_admin_module_names_the_admin_tables(modules) -> None:
    """A second reader would be a second door. Docstrings may mention the tables; SQL may not."""
    named: set[str] = set()
    for rel, tree in modules:
        skip = _docstrings(tree)
        for node in ast.walk(tree):
            if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in skip \
                    and any(t in node.value for t in ADMIN_TABLES):
                named.add(rel)
    assert named == {"intelligence/admin_confidence.py"}


def test_only_the_nightly_job_and_the_admin_route_import_the_admin_module(modules) -> None:
    importers: dict[str, set[str]] = {}
    for rel, tree in modules:
        for node in ast.walk(tree):
            if isinstance(node, ast.ImportFrom) and node.module and node.module.endswith("admin_confidence"):
                importers.setdefault(rel, set()).update(a.name for a in node.names)
            elif isinstance(node, ast.ImportFrom) and any(a.name == "admin_confidence" for a in node.names):
                importers.setdefault(rel, set()).add("*module*")
            elif isinstance(node, ast.Import) and any("admin_confidence" in a.name for a in node.names):
                importers.setdefault(rel, set()).add("*module*")
    assert importers == {
        "intelligence/confidence_calibration.py": {"build_admin_cells"},  # the nightly job: writes, never reads
        "api/routers/oracle.py": {"read_admin_cells"},                    # the admin-only route
    }


def test_the_reader_is_called_by_the_admin_only_route_alone(modules) -> None:
    tree = dict(modules)["api/routers/oracle.py"]
    users = {fn.name for fn in ast.walk(tree) if isinstance(fn, ast.FunctionDef)
             for node in ast.walk(fn) if isinstance(node, ast.Name) and node.id == "read_admin_cells"}
    assert users == {"get_admin_confidence"}

    from api.routers import oracle

    [route] = [r for r in oracle.router.routes if r.endpoint.__name__ == "get_admin_confidence"]
    assert (route.path, route.methods) == (URL, {"GET"})


def test_only_the_admin_module_asks_for_the_private_use_cohort(modules) -> None:
    """``fairly_graded_calls`` reads the public cohort unless told otherwise; one caller may tell it."""
    callers: dict[str, list[bool]] = {}
    for rel, tree in modules:
        for node in ast.walk(tree):
            if isinstance(node, ast.Call) and getattr(node.func, "id", getattr(node.func, "attr", None)) \
                    == "fairly_graded_calls":
                asks = len(node.args) > 2 or any(k.arg in ("include_private", None) for k in node.keywords)
                callers.setdefault(rel, []).append(asks)
    assert callers == {"intelligence/raw_confidence.py": [False], "intelligence/admin_confidence.py": [True]}


def test_the_table_constraint_carries_the_minimums_the_judge_uses() -> None:
    """The migration's numbers are a frozen copy. A changed minimum needs a new migration, not a silent gap."""
    import importlib.util

    spec = importlib.util.spec_from_file_location(
        "confidence_admin_cells_20261229", REPO / "migrations/versions/confidence_admin_cells_20261229.py")
    migration = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(migration)
    ddl = " ".join(migration.CELLS.split())
    assert (f"measured AND calls >= {rc.MIN_CALLS} AND created_days >= {rc.MIN_CREATED_DAYS}"
            f" AND expiry_months >= {rc.MIN_EXPIRY_MONTHS} AND") in ddl
    assert "excess BETWEEN -1 AND 1" in ddl and "p BETWEEN 0 AND 1" in ddl and "hits BETWEEN 0 AND calls" in ddl


def test_the_admin_module_writes_no_table_a_forecast_reads() -> None:
    source = (REPO / "intelligence/admin_confidence.py").read_text(encoding="utf-8")
    tree = ast.parse(source)
    skip = _docstrings(tree)
    sql = " ".join(node.value for node in ast.walk(tree)
                   if isinstance(node, ast.Constant) and isinstance(node.value, str) and id(node) not in skip)
    assert "confidence_reliability_curves" not in sql and "oracle_predictions" not in sql
    assert "UPDATE" not in sql.upper() and "TRUNCATE" not in sql.upper()
    assert not {"_load_curve", "calibrate_confidence", "measured_rate", "confidence_context"} & {
        node.id for node in ast.walk(tree) if isinstance(node, ast.Name)}
