"""San Francisco Fed news index puller: strict file checks, revisions as new vintages.

The rows below copy the published file's shape (seen 2026-12-29); no test
touches the network.
"""

from __future__ import annotations

import threading
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import patch

import pytest
import requests

from ingestion.altdata import sffed_news_sentiment as sf
from ingestion.smart_scheduler import PULLER_REGISTRY, _classify_outcome
from tests.test_puller_write_contract_20261104 import FakeConn, FakeEngine, _bare

TODAY = date.today()
HEADER = "date,Daily news sentiment\n"


class _Conn(FakeConn):
    """FakeConn plus the database clock."""

    now = datetime(2026, 12, 29, 12, 0, tzinfo=timezone.utc)

    def execute(self, stmt, params=None):
        if "clock_timestamp" in str(stmt):
            self.statements.append((str(stmt), {}))
            return SimpleNamespace(scalar=lambda: self.now)
        return super().execute(stmt, params)


def _csv(*rows: tuple[date, object]) -> str:
    return HEADER + "".join(f"{d:%m/%d/%Y},{v}\n" for d, v in rows)


def _pull(body, stored=None):
    engine = FakeEngine(_Conn())
    puller = _bare(sf.SFFedNewsSentimentPuller, engine)
    with patch.object(puller, "_fetch", side_effect=body if isinstance(body, Exception) else [body]), \
         patch.object(puller, "_latest_stored_values", return_value=stored or {}):
        return puller.pull_all(), engine.conn


def test_parses_the_published_format():
    body = "\ufeff" + HEADER + "01/01/1980,-0.04\r\n01/05/1980,\r\n12/27/2026,0.15\r\n\r\n"
    assert sf.parse_csv(body, date(2026, 12, 29)) == {date(1980, 1, 1): -0.04, date(2026, 12, 27): 0.15}


@pytest.mark.parametrize("body", [
    "", "<html>moved</html>", HEADER, "date,value\n01/01/1980,1\n",
    HEADER + "1980-01-01,0.1\n", HEADER + "01/01/1980,n/a\n", HEADER + "01/01/1980,nan\n",
    HEADER + "01/01/1980,0.1,0.2\n", HEADER + "01/01/2030,0.1\n",
    HEADER + "01/01/1980,0.1\n01/01/1980,0.2\n",
])
def test_an_unexpected_file_is_rejected_whole(body):
    with pytest.raises(ValueError):
        sf.parse_csv(body, date(2026, 12, 29))


def test_only_new_and_revised_days_are_stored():
    a, b, c = (TODAY - timedelta(days=n) for n in (4, 3, 2))
    out, conn = _pull(_csv((a, 0.10), (b, 0.25), (c, 0.15)), stored={a: 0.10, b: 0.20})
    rows = conn.inserts()
    assert [(r["od"], r["val"]) for r in rows] == [(b, 0.25), (c, 0.15)]
    assert '"revised_from": 0.2' in rows[0]["payload"] and "revised_from" not in rows[1]["payload"]
    assert all("Federal Reserve Bank of San Francisco" in r["payload"] for r in rows)
    assert _classify_outcome(out) == ("SUCCESS", 2, None)


def test_rows_are_dated_after_the_lock_and_the_download():
    engine = FakeEngine(_Conn())
    puller = _bare(sf.SFFedNewsSentimentPuller, engine)
    seen_at_fetch = []

    def fetch():
        seen_at_fetch.extend(sql for sql, _ in engine.conn.statements)
        return _csv((TODAY, 0.1))

    with patch.object(puller, "_fetch", side_effect=fetch), \
         patch.object(puller, "_latest_stored_values", return_value={}):
        puller.pull_all()
    assert len(seen_at_fetch) == 1 and "pg_advisory_xact_lock" in seen_at_fetch[0]
    assert engine.conn.inserts()[0]["received_at"] == _Conn.now


def test_overlapping_runs_keep_the_newer_file():
    """The published value changes while the first run downloads. The second run,
    already waiting, must fetch after it and leave the newer value on top."""
    file_lock = threading.Lock()
    waiting = threading.Event()
    history: list[float] = []   # committed vintages of TODAY, oldest first
    published = {"value": 0.10}
    fetches: list[str] = []

    class Conn(_Conn):
        def execute(self, stmt, params=None):
            if "pg_advisory_xact_lock" in str(stmt):
                if file_lock.locked():
                    waiting.set()
                file_lock.acquire()
            return super().execute(stmt, params)

    class Engine:
        @contextmanager
        def begin(self):
            conn = Conn()
            try:
                yield conn
                history.extend(r["val"] for r in conn.inserts())
            finally:
                file_lock.release()

    def run(name):
        puller = _bare(sf.SFFedNewsSentimentPuller, Engine())

        def fetch():
            body = _csv((TODAY, published["value"]))
            fetches.append(name)
            if name == "first":
                second.start()
                assert waiting.wait(5)
                published["value"] = 0.30
            return body

        with patch.object(puller, "_fetch", side_effect=fetch), \
             patch.object(puller, "_latest_stored_values",
                          side_effect=lambda *_: {TODAY: history[-1]} if history else {}):
            puller.pull_all()

    second = threading.Thread(target=run, args=("second",))
    run("first")
    second.join(5)
    assert fetches == ["first", "second"]
    assert history == [0.10, 0.30]


def test_nothing_new_is_unchanged():
    out, conn = _pull(_csv((TODAY, 0.1)), stored={TODAY: 0.1})
    assert conn.inserts() == []
    assert _classify_outcome(out)[0] == "NO_NEW_DATA"


@pytest.mark.parametrize("body", [
    requests.ConnectionError("down"),
    "<html>moved</html>",
    _csv((TODAY - timedelta(days=31), 0.1)),  # abandoned file, not "nothing new"
], ids=["down", "moved", "frozen"])    # no date in a test's name: the two halves of a CI run may start on different days
def test_a_missing_broken_or_frozen_file_is_failed(body):
    out, conn = _pull(body)
    assert conn.inserts() == []
    assert _classify_outcome(out)[0] == "FAILED"


def test_history_does_not_log_one_warning_per_row():
    with patch("ingestion.base.log.warning") as warn:
        out, _ = _pull(_csv((date(1980, 1, 1), -0.04), (TODAY, 0.1)))
    assert out[0]["rows_inserted"] == 2
    warn.assert_not_called()


def test_series_id_is_the_one_the_sentiment_scorer_reads():
    # intelligence/sentiment_scorer.py::_score_news_tone uses these literals.
    assert sf.SERIES_ID == "sffed.news_sentiment"
    assert sf.SFFedNewsSentimentPuller.SOURCE_NAME == "SF_Fed_News_Sentiment"


def test_registry_name_matches_the_catalog_row():
    entry = next(e for e in PULLER_REGISTRY if e["cls"] == "SFFedNewsSentimentPuller")
    assert entry["mod"] == sf.__name__ and entry["method"] == "pull_all"
