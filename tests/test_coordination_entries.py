"""Coordination entries are one file per pull request under ``.coordination/``.

The rule is in ``AGENTS.md`` ("Deployment and handoff"). ``.coordination.md`` is
history, frozen on ``FREEZE_DATE``: every pull request used to append to its last
lines, so two open pull requests conflicted there.

These checks read the working tree only. They make no Git call and no network
call, so they give the same answer in a shallow clone, on a pull request and on
main.

What the guard on the old file does not catch: an entry dated on or before the
freeze date, and an entry that does not start with a date. Pull requests opened
before the freeze can therefore still merge the entry they already carry.
"""

from __future__ import annotations

import re
from datetime import date
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
FROZEN_LOG = ROOT / ".coordination.md"
ENTRY_DIR = ROOT / ".coordination"
FREEZE_DATE = date(2026, 12, 17)

# How entries in the old file start: "- 2026-12-17 claude, branch ..." or
# "## 2026-12-12 — title". A date further along a line is not an entry start.
_ENTRY_START = re.compile(r"^\s*(?:[-*+]\s+|#{1,6}\s+)?(?:\*\*|__)?(\d{4})-(\d{2})-(\d{2})(?!\d)")
_ENTRY_FILE = re.compile(r"^(\d{4})-(\d{2})-(\d{2})-([a-z0-9]+(?:-[a-z0-9]+)*)\.md$")


def branch_slug(branch: str) -> str:
    """The branch name as it appears in an entry's file name."""
    return re.sub(r"[^a-z0-9]+", "-", branch.lower()).strip("-")


def entries_after(text: str, freeze: date) -> list[tuple[int, str]]:
    """(line number, line) for each line that starts an entry dated after ``freeze``."""
    late = []
    for number, line in enumerate(text.splitlines(), start=1):
        match = _ENTRY_START.match(line)
        if not match:
            continue
        try:
            written = date(*(int(part) for part in match.groups()))
        except ValueError:
            continue
        if written > freeze:
            late.append((number, line[:120]))
    return late


def test_frozen_log_has_no_entry_after_the_freeze():
    late = entries_after(FROZEN_LOG.read_text(encoding="utf-8"), FREEZE_DATE)
    assert not late, (
        ".coordination.md is frozen history. Move these entries to "
        f".coordination/<YYYY-MM-DD>-<branch-slug>.md (AGENTS.md): {late}"
    )


@pytest.mark.parametrize(
    "appended",
    [
        "- 2026-12-18 claude, branch `claude/example`, base origin/main 0000000: example.",
        "## 2026-12-18 — Example change (claude)",
        "### 2027-01-04 example",
        "- **2026-12-18** claude: example.",
    ],
)
def test_guard_sees_an_entry_appended_the_old_way(appended):
    text = FROZEN_LOG.read_text(encoding="utf-8") + appended + "\n"
    assert [line for _, line in entries_after(text, FREEZE_DATE)] == [appended]


@pytest.mark.parametrize(
    "line",
    [
        "- 2026-12-17 claude, branch `claude/example`: do not deploy before 2026-12-18.",
        "  - **Measured read-only, 2026-12-19**: nothing changed.",
        "Sessions 2026-12-21 to 2026-12-24 are a short week.",
        "- 2026-13-45 is not a date.",
    ],
)
def test_guard_ignores_a_later_date_that_does_not_start_an_entry(line):
    assert entries_after(line + "\n", FREEZE_DATE) == []


def test_frozen_log_points_to_the_directory_before_its_first_line():
    text = FROZEN_LOG.read_text(encoding="utf-8")
    note, title, _ = text.partition("# Agent Coordination Log\n")
    assert title, "the old file's first heading is gone"
    assert "`.coordination/`" in note and "`AGENTS.md`" in note


def test_entry_files_are_named_by_date_and_branch():
    names = sorted(path.name for path in ENTRY_DIR.iterdir())
    assert names, ".coordination/ holds no entry"
    for name in names:
        path = ENTRY_DIR / name
        match = _ENTRY_FILE.match(name)
        assert path.is_file() and match, (
            f".coordination/{name}: expected one file named <YYYY-MM-DD>-<branch-slug>.md"
        )
        date(*(int(part) for part in match.groups()[:3]))  # a real calendar date
        assert path.read_text(encoding="utf-8").strip(), f".coordination/{name} is empty"


def test_branch_slug_gives_the_first_entry_its_name():
    branch = "claude/coordination-one-file-per-pr-20261217"
    assert branch_slug(branch) == "claude-coordination-one-file-per-pr-20261217"
    assert branch_slug("Codex/Fix_Thing.v2") == "codex-fix-thing-v2"
    assert (ENTRY_DIR / f"2026-12-17-{branch_slug(branch)}.md").is_file()
