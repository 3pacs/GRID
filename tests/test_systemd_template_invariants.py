"""Guard: deploy/systemd unit templates run from the release tree and avoid the backup window.

Two invariants, both learned the hard way:

1. Every writer template in ``deploy/systemd/`` must run from
   ``/data/grid_v4/grid_release`` — the release symlink ``grid-api`` and every
   live ``grid-godview-*`` writer already run from, and which
   ``.github/workflows/deploy.yml`` resets to ``main`` on every deploy. Two
   templates (``grid-causal-links``, ``grid-market-diary``) instead pointed
   ``WorkingDirectory`` at ``/home/grid/grid_v4/grid_repo`` — an older,
   stale/diverged checkout that no live service actually runs from (the same
   finding PR #712/#713/#714 review made for grid-dollar-flows,
   grid-regime-state-vectors and grid-hypothesis-forward-log, which already
   got it right). ``ExecStart`` must agree: a relative script path resolves
   against ``WorkingDirectory`` (fine), an absolute one must be anchored
   under ``/data/grid_v4/grid_release`` (not the stale checkout), and a
   ``python3 -m pkg.module`` invocation is fine either way.

   ``grid-goal-worker.service.template`` is intentionally excluded: it is a
   per-Tailnet-node idle-fleet worker instantiated on hosts other than
   grid-svr (``WorkingDirectory=/opt/grid``, per-node env file under
   ``/etc/grid/``), not part of the grid-svr release pipeline this invariant
   is about.

2. No unit's ``OnCalendar`` may land inside the nightly encrypted Postgres
   backup window. ``grid-pg-backup.timer`` fires 03:30 UTC and recent runs
   have taken until roughly 10:05-10:30 UTC (see PR #712/#713/#714 review
   and docs/handoffs); several templates already carry comments recording a
   time they were moved off specifically to clear this window.
   ``grid-analytics-snapshots.timer.template`` still fired at 07:15 UTC,
   squarely inside it (a live ``timer.d/override.conf`` on grid-svr had
   quietly moved the *running* timer to 09:15 UTC, itself still inside a
   03:30-10:30 UTC reading of the window — the repo template never caught
   up). This test enforces the boundary directly on every daily/weekday
   UTC-anchored ``OnCalendar`` line in ``deploy/systemd/`` so a future
   template can't reintroduce the collision. Calendars in a named zone
   (``America/New_York``, ``America/Los_Angeles``: the godview release-event
   timers and the daily forward-D1 producers, GRID #1129) are checked too:
   each elapse is converted to UTC at both the winter and the summer offset,
   since a fixed local time moves an hour against the UTC window across DST.
   A reviewed in-window elapse is exempt only by its exact calendar line and
   its exact UTC times (``BACKUP_WINDOW_EXEMPT_ZONED``).
"""

from __future__ import annotations

import re
from datetime import date, datetime, time
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

REPO = Path(__file__).resolve().parent.parent
SYSTEMD_DIR = REPO / "deploy" / "systemd"

RELEASE_TREE = "/data/grid_v4/grid_release"
REPO_ENV_FILE = "/home/grid/grid_v4/grid_repo/.env"
STALE_CHECKOUT = "/home/grid/grid_v4/grid_repo"

# Instantiated per-Tailnet-node idle-fleet worker: a different deployment
# target entirely (not grid-svr, not the release tree, not the repo .env).
EXCLUDED_FROM_RELEASE_TREE_CHECK = {"grid-goal-worker.service.template"}

# Backup window, inclusive start / exclusive end, in minutes since midnight UTC.
BACKUP_WINDOW_START_MIN = 3 * 60 + 30  # 03:30 UTC
BACKUP_WINDOW_END_MIN = 10 * 60 + 30  # 10:30 UTC

# Reviewed, deliberate in-window timers: {template name: the exact OnCalendar
# line}. Matching on the exact line keeps the exemption from silently covering
# a later schedule change. grid-market-diary must run after the 05:15Z yfinance
# morning capture (closes become policy-eligible at 04:00Z EDT / 05:00Z EST),
# which is inside 03:30-10:30Z by construction; the owner chose 05:30Z
# (2026-10-19). The job is a short single-row writer, not a heavy read/write
# batch, so it overlapping a pg_dump snapshot is accepted.
BACKUP_WINDOW_EXEMPT = {
    "grid-market-diary.timer.template": "OnCalendar=Tue..Sat *-*-* 05:30:00 UTC",
}

# Reviewed in-window elapses of zoned calendars: {template: {exact OnCalendar
# line: the in-window UTC times it may hit, "HH:MM"}}. The forward-D1 units
# (GRID #1129, accepted by the owner on the #1709 review): in summer (EDT) the
# day's first collector poll at 06:00 and 06:15 ET and the 06:15 ET reconcile
# land at 10:00-10:15 UTC, in the window's tail. They are short insert-only
# writes as grid_d1_writer; pg_dump's ACCESS SHARE locks do not block INSERT,
# as for grid-market-diary. Any other in-window elapse still fails.
BACKUP_WINDOW_EXEMPT_ZONED = {
    "grid-d1-edgar-poll.timer.template": {
        "OnCalendar=Mon..Fri *-*-* 06..18:00/15:00 America/New_York": {"10:00", "10:15"},
    },
    "grid-d1-edgar-reconcile.timer.template": {
        "OnCalendar=Tue..Sat *-*-* 06:15:00 America/New_York": {"10:15"},
    },
}

# A zoned calendar's UTC offset is taken on one winter and one summer day.
ZONED_PROBE_DAYS = (date(2026, 1, 15), date(2026, 7, 15))

ONCALENDAR_ZONED_RE = re.compile(
    r"^OnCalendar=(?:(?P<weekday>[A-Za-z.,]+)\s+)?\*-\*-\*\s+"
    r"(?P<hour>[\d.,/]+):(?P<minute>[\d.,/]+):00\s+(?P<zone>[A-Za-z]+/[A-Za-z_]+)\s*$"
)

ONCALENDAR_UTC_RE = re.compile(
    r"^OnCalendar=(?:(?P<weekday>[A-Za-z.,]+)\s+)?\*-\*-\*\s+"
    r"(?P<hour>\d{2}):(?P<minute>\d{2}):\d{2}\s+UTC\s*$"
)


def _service_templates() -> list[Path]:
    return sorted(SYSTEMD_DIR.glob("*.service.template"))


def _all_timer_units() -> list[Path]:
    return sorted(SYSTEMD_DIR.glob("*.timer.template")) + sorted(
        SYSTEMD_DIR.glob("*.timer")
    )


def _joined_lines(text: str) -> list[str]:
    """Join backslash line continuations, as systemd does when parsing a unit."""
    joined: list[str] = []
    buf = ""
    for raw in text.splitlines():
        line = raw.rstrip()
        if line.endswith("\\"):
            buf += line[:-1] + " "
            continue
        joined.append(buf + line)
        buf = ""
    if buf:
        joined.append(buf)
    return joined


def _value(lines: list[str], key: str) -> str | None:
    prefix = f"{key}="
    for line in lines:
        stripped = line.strip()
        if stripped.startswith(prefix):
            return stripped[len(prefix) :].strip()
    return None


@pytest.mark.unit
@pytest.mark.parametrize("path", _service_templates(), ids=lambda p: p.name)
def test_service_template_runs_from_release_tree(path: Path) -> None:
    if path.name in EXCLUDED_FROM_RELEASE_TREE_CHECK:
        pytest.skip(f"{path.name}: not a grid-svr release-tree writer (see module docstring)")

    lines = _joined_lines(path.read_text(encoding="utf-8"))

    working_directory = _value(lines, "WorkingDirectory")
    assert working_directory == RELEASE_TREE, (
        f"{path.name}: WorkingDirectory={working_directory!r}, expected "
        f"{RELEASE_TREE!r} (the deployed release tree grid-api and every "
        f"live grid-godview-* writer run from)"
    )

    environment_file = _value(lines, "EnvironmentFile")
    assert environment_file == REPO_ENV_FILE, (
        f"{path.name}: EnvironmentFile={environment_file!r}, expected "
        f"{REPO_ENV_FILE!r} (the same env file grid-scheduler, grid-hermes "
        f"and the godview writers use; it deliberately still lives in the "
        f"repo checkout, not the release tree)"
    )

    user = _value(lines, "User")
    assert user == "grid", f"{path.name}: User={user!r}, expected 'grid'"

    exec_start = _value(lines, "ExecStart")
    assert exec_start is not None, f"{path.name}: no ExecStart="
    assert STALE_CHECKOUT not in exec_start, (
        f"{path.name}: ExecStart references the stale checkout "
        f"{STALE_CHECKOUT!r} instead of running relative to "
        f"WorkingDirectory or from {RELEASE_TREE!r}: {exec_start!r}"
    )
    # A `python3 -m pkg.module` invocation needs no path check. Otherwise,
    # any absolute path in the command must be anchored under the release
    # tree -- never under the stale /home/grid/grid_v4/grid_repo checkout.
    if " -m " not in exec_start:
        for token in exec_start.split():
            if token.startswith("/") and token.endswith(".py"):
                assert token.startswith(RELEASE_TREE + "/"), (
                    f"{path.name}: ExecStart script path {token!r} is not "
                    f"under {RELEASE_TREE!r}"
                )


@pytest.mark.unit
def test_no_service_template_points_at_stale_checkout_as_code_dir() -> None:
    """Belt-and-suspenders: grep every template for the stale checkout path
    outside of EnvironmentFile= (where it is intentional and required)."""
    offenders = []
    for path in _service_templates():
        if path.name in EXCLUDED_FROM_RELEASE_TREE_CHECK:
            continue
        for line in _joined_lines(path.read_text(encoding="utf-8")):
            stripped = line.strip()
            if stripped.startswith("#"):
                continue
            if STALE_CHECKOUT in stripped and not stripped.startswith("EnvironmentFile="):
                offenders.append(f"{path.name}: {stripped}")
    assert not offenders, "stale checkout path used as a code dir:\n" + "\n".join(offenders)


@pytest.mark.unit
@pytest.mark.parametrize("path", _all_timer_units(), ids=lambda p: p.name)
def test_timer_oncalendar_avoids_nightly_backup_window(path: Path) -> None:
    text = path.read_text(encoding="utf-8")
    utc_lines = [
        line.strip()
        for line in text.splitlines()
        if line.strip().startswith("OnCalendar=") and "UTC" in line
    ]
    if not utc_lines:
        pytest.skip(f"{path.name}: no UTC-anchored OnCalendar line (non-UTC calendars are reviewed separately)")

    for line in utc_lines:
        m = ONCALENDAR_UTC_RE.match(line)
        assert m, f"{path.name}: unrecognized UTC OnCalendar syntax: {line!r}"
        minute_of_day = int(m.group("hour")) * 60 + int(m.group("minute"))
        in_window = BACKUP_WINDOW_START_MIN <= minute_of_day < BACKUP_WINDOW_END_MIN
        if in_window and BACKUP_WINDOW_EXEMPT.get(path.name) == line:
            continue
        assert not in_window, (
            f"{path.name}: {line!r} fires at {m.group('hour')}:{m.group('minute')} "
            f"UTC, inside the nightly pg_dump window "
            f"({BACKUP_WINDOW_START_MIN // 60:02d}:{BACKUP_WINDOW_START_MIN % 60:02d}-"
            f"{BACKUP_WINDOW_END_MIN // 60:02d}:{BACKUP_WINDOW_END_MIN % 60:02d} UTC) "
            f"-- move it out"
        )


def _calendar_values(spec: str, top: int) -> list[int]:
    """Expand one systemd calendar component (``06..18``, ``00/15``, ``19:00,15,30`` parts) to its values."""
    out: list[int] = []
    for item in spec.split(","):
        item, _, step = item.partition("/")
        lo, _, hi = item.partition("..")
        first = int(lo)
        last = int(hi) if hi else (top if step else first)
        out.extend(range(first, last + 1, int(step) if step else 1))
    return out


def _zoned_utc_minutes(line: str) -> set[tuple[str, int]]:
    """Every (local day, UTC minute of day) a zoned OnCalendar line elapses at, on a winter and a summer day."""
    m = ONCALENDAR_ZONED_RE.match(line)
    assert m, f"unrecognized zoned OnCalendar syntax: {line!r}"
    zone = ZoneInfo(m.group("zone"))
    out = set()
    for day in ZONED_PROBE_DAYS:
        for hour in _calendar_values(m.group("hour"), 23):
            for minute in _calendar_values(m.group("minute"), 59):
                utc = datetime.combine(day, time(hour, minute), zone).astimezone(ZoneInfo("UTC"))
                out.add((day.isoformat(), utc.hour * 60 + utc.minute))
    return out


@pytest.mark.unit
@pytest.mark.parametrize("path", _all_timer_units(), ids=lambda p: p.name)
def test_zoned_timer_oncalendar_avoids_nightly_backup_window(path: Path) -> None:
    lines = [
        line.strip()
        for line in path.read_text(encoding="utf-8").splitlines()
        if line.strip().startswith("OnCalendar=") and "UTC" not in line
    ]
    if not lines:
        pytest.skip(f"{path.name}: no zoned OnCalendar line")
    exempt = BACKUP_WINDOW_EXEMPT_ZONED.get(path.name, {})
    for line in lines:
        hits = sorted(
            f"{mins // 60:02d}:{mins % 60:02d}"
            for _day, mins in _zoned_utc_minutes(line)
            if BACKUP_WINDOW_START_MIN <= mins < BACKUP_WINDOW_END_MIN
        )
        unreviewed = sorted(set(hits) - exempt.get(line, set()))
        assert not unreviewed, (
            f"{path.name}: {line!r} elapses at {unreviewed} UTC, inside the nightly pg_dump window "
            f"(03:30-10:30 UTC) -- move it out, or record a reviewed exception in BACKUP_WINDOW_EXEMPT_ZONED"
        )


@pytest.mark.unit
def test_each_zoned_exemption_still_names_a_line_that_hits_the_window() -> None:
    """An exemption whose line changed or no longer reaches the window is stale: remove it."""
    for name, lines in BACKUP_WINDOW_EXEMPT_ZONED.items():
        text = (SYSTEMD_DIR / name).read_text(encoding="utf-8")
        for line, allowed in lines.items():
            assert line in [raw.strip() for raw in text.splitlines()], f"{name}: exempt line is gone: {line!r}"
            hits = {
                f"{mins // 60:02d}:{mins % 60:02d}"
                for _day, mins in _zoned_utc_minutes(line)
                if BACKUP_WINDOW_START_MIN <= mins < BACKUP_WINDOW_END_MIN
            }
            assert hits == allowed, f"{name}: {line!r} hits {sorted(hits)} UTC, exemption says {sorted(allowed)}"


@pytest.mark.unit
def test_the_zoned_calendar_reading_follows_dst() -> None:
    # 06:00 New York is 11:00 UTC in winter (EST) and 10:00 UTC in summer (EDT)
    got = _zoned_utc_minutes("OnCalendar=Mon..Fri *-*-* 06:00:00 America/New_York")
    assert got == {("2026-01-15", 11 * 60), ("2026-07-15", 10 * 60)}
    assert _calendar_values("06..18", 23) == list(range(6, 19))
    assert _calendar_values("00/15", 59) == [0, 15, 30, 45]
    assert _calendar_values("00,15,30", 59) == [0, 15, 30]
    # a summer 06:00 ET daily job that is not exempt fails the window check
    assert any(
        BACKUP_WINDOW_START_MIN <= mins < BACKUP_WINDOW_END_MIN
        for _day, mins in _zoned_utc_minutes("OnCalendar=*-*-* 06:00:00 America/New_York")
    )


@pytest.mark.unit
def test_at_least_one_service_template_and_one_timer_were_checked() -> None:
    """Guard against a glob typo silently turning every parametrized test into a no-op."""
    assert len(_service_templates()) >= 5
    assert len(_all_timer_units()) >= 5
