"""The resolver's command line takes back the RETRY lines it prints.

``failed_ranges`` carries timestamps with an offset, and ``--since`` /
``--until`` used to accept only ``YYYY-MM-DD``, so every printed retry was
refused by the command that printed it.
"""

from __future__ import annotations

import re
import shlex
import sys
import types
from datetime import date, datetime, timedelta, timezone

import pytest

from normalization.resolver import Resolver, main


@pytest.fixture
def calls(monkeypatch) -> list[dict]:
    """Every ``resolve_pending`` window; the first fails with a worker error."""
    seen: list[dict] = []

    def fake_pending(self, **kw):
        seen.append(kw)
        return {
            "resolved": 0, "conflicts_found": 0, "errors": 1 if len(seen) == 1 else 0,
            "series_scanned": 0, "duration_s": 0.0, "dry_run": True,
        }

    monkeypatch.setattr(Resolver, "__init__", lambda self, db_engine=None: None)
    monkeypatch.setattr(Resolver, "resolve_pending", fake_pending)
    monkeypatch.setitem(sys.modules, "db", types.SimpleNamespace(get_engine=lambda: object()))
    return seen


@pytest.mark.unit
def test_a_printed_retry_line_runs_the_same_window(calls, capsys):
    assert main(["--since", "2026-04-04", "--until", "2026-04-05", "--dry-run"]) == 1
    line = next(ln for ln in capsys.readouterr().out.splitlines() if "RETRY:" in ln)
    retry = re.search(r"(--since \S+ --until \S+)", line).group(1).split()

    assert main([*retry, "--dry-run"]) == 0

    failed, retried = calls
    assert (retried["since"], retried["until"]) == (failed["since"], failed["until"])
    assert failed["since"] == datetime(2026, 4, 4, tzinfo=timezone.utc)
    assert failed["until"] == datetime(2026, 4, 5, tzinfo=timezone.utc)


@pytest.mark.unit
def test_a_printed_retry_line_keeps_the_filters_of_the_failed_run(calls, capsys):
    argv = ["--since", "2026-04-04", "--until", "2026-04-05", "--obs-since", "2026-03-26",
            "--series-id", "CBOE:SKEW", "--series-id", "two words", "--dry-run", "--workers", "1"]
    assert main(argv) == 1
    line = next(ln for ln in capsys.readouterr().out.splitlines() if "RETRY:" in ln)
    retry = shlex.split(line.split("RETRY:")[1].split("   (")[0])

    assert main(retry) == 0

    failed, retried = calls
    assert retried == failed
    assert retried["series_ids"] == ["CBOE:SKEW", "two words"]
    assert retried["obs_since"] == date(2026, 3, 26)
    assert retried["dry_run"] is True
    assert retried["workers"] == 1


@pytest.mark.unit
def test_a_retry_line_adds_no_filter_the_run_did_not_have(calls, capsys):
    assert main(["--since", "2026-04-04", "--until", "2026-04-05"]) == 1
    line = next(ln for ln in capsys.readouterr().out.splitlines() if "RETRY:" in ln)
    for flag in ("--series-id", "--obs-since", "--dry-run"):
        assert flag not in line


@pytest.mark.unit
@pytest.mark.parametrize(("value", "expected"), [
    ("2026-04-04", date(2026, 4, 4)),
    ("2026-04-04T06:30:00+00:00", datetime(2026, 4, 4, 6, 30, tzinfo=timezone.utc)),
    ("2026-04-04T06:30:00.250000-04:00",
     datetime(2026, 4, 4, 6, 30, 0, 250000, tzinfo=timezone(timedelta(hours=-4)))),
])
def test_a_bare_date_stays_a_date_and_an_offset_is_kept(monkeypatch, calls, value, expected):
    seen: dict = {}

    def fake_range(self, **kw):
        seen.update(kw)
        return {"errors": 0, "failed_ranges": []}

    monkeypatch.setattr(Resolver, "resolve_range", fake_range)
    assert main(["--since", value, "--until", value]) == 0
    for bound in (seen["since"], seen["until"]):
        assert type(bound) is type(expected) and bound == expected


@pytest.mark.unit
@pytest.mark.parametrize("value", ["yesterday", "2026-13-01", ""])
def test_anything_else_is_a_usage_error(calls, value):
    with pytest.raises(SystemExit) as caught:
        main(["--since", value])
    assert caught.value.code == 2
    assert calls == []
