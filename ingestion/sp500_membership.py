"""Which S&P 500 member file a live reader opens: the committed one, or the refreshed copy beside the releases.

Two files hold the same thing (``sp500-membership/1``: a start set plus dated changes):

* the committed file, ``config/sp500_membership.json``. Reviewed, part of every release tree, changed only by a merge.
* the runtime file, named by ``GRID_SP500_MEMBERSHIP_PATH`` (``config.py``) and kept outside the release tree by the
  daily refresh (``scripts/build_sp500_membership.py --runtime``). Blank setting: there is no runtime file.

Why two. A deploy replaces the release tree with the committed files, so a refresh written inside a release is lost
at the next deploy, and a service running from another release never sees it. The runtime file outlives deploys; the
committed file stays the reviewed base it grows from.

:func:`select` returns the runtime file only when all of this holds, and the committed file with the reason otherwise:

1. the setting names a file, and the file is there and readable;
2. it passes :func:`check_doc` (version, dates, tickers, every change applies to the members before it, member counts
   in :data:`COUNT_RANGE`, nothing dated after today in New York);
3. it extends the committed file (:func:`extends`): the same start set, and the committed changes, unaltered, as the
   first of its own. A committed file that was appended to or rewritten by a merge therefore wins until the next
   refresh starts again from it;
4. its last known day (:func:`last_known_day`) is not before the committed file's.

A problem with the runtime file never raises: the committed file is read and the result says why. A committed file
that cannot be read raises, as it did before there was a runtime file.

Readers. The market-state record's ``breadth`` (``intelligence/regime/market_state.py``) and
``features.true_breadth.sp500_members_on`` read through :func:`select`. The DIX writer
(``ingestion/altdata/finra_dix.py``), the Tiingo routine list and backfill (``ingestion/tiingo_pull.py``,
``scripts/tiingo_vs1_v3_backfill.py``) and the edge stream's frozen universes read the committed file, as before:
see "Member file" in ``docs/reference/MARKET_STATE_RECORD.md`` for the reasons.

Either file is a current view: it keeps only its newest state, and does not say what it listed on an earlier day.
"""

from __future__ import annotations

import hashlib
import json
import re
from dataclasses import dataclass
from datetime import date, datetime
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

VERSION = "sp500-membership/1"
SETTING = "GRID_SP500_MEMBERSHIP_PATH"
COMMITTED_PATH = Path(__file__).resolve().parents[1] / "config" / "sp500_membership.json"
COMMITTED_NAME = "config/sp500_membership.json"

#: Member counts the source has had since 1996 run from 498 to 507. A list far outside is a broken file, not news.
COUNT_RANGE = (490, 520)
#: The committed file is about 25 kB. A runtime file far larger is not a member list.
MAX_BYTES = 5_000_000

ORIGIN_COMMITTED, ORIGIN_RUNTIME = "committed", "runtime"
RUNTIME_NOT_CONFIGURED = "not_configured"
RUNTIME_USED = "used"
RUNTIME_ABSENT = "absent"
RUNTIME_UNREADABLE = "unreadable"
RUNTIME_REFUSED = "refused"
RUNTIME_NOT_AN_EXTENSION = "not_an_extension"
RUNTIME_OLDER = "older"

_DAY = re.compile(r"\d{4}-\d{2}-\d{2}")
_TICKER = re.compile(r"[A-Z0-9][A-Z0-9.\-]{0,9}")
_FROM_SETTINGS: Any = object()


def new_york_today() -> date:
    """Today's date in New York, the day ``checked_through`` is written in."""
    return datetime.now(ZoneInfo("America/New_York")).date()


def configured_runtime_path() -> Path | None:
    """``GRID_SP500_MEMBERSHIP_PATH`` from settings; None when it is blank or settings cannot be read."""
    try:
        from config import settings
    except Exception:  # noqa: BLE001 - a reader falls back to the committed file; it never fails on configuration
        return None
    value = str(getattr(settings, SETTING, "") or "").strip()
    return Path(value) if value else None


def _day(value: Any, name: str) -> date:
    if not isinstance(value, str) or not _DAY.fullmatch(value):
        raise ValueError(f"{name} is not a YYYY-MM-DD day")
    try:
        return date.fromisoformat(value)
    except ValueError:
        raise ValueError(f"{name} is not a YYYY-MM-DD day") from None


def _tickers(value: Any, name: str) -> set[str]:
    if not isinstance(value, list) or not all(isinstance(t, str) and _TICKER.fullmatch(t) for t in value):
        raise ValueError(f"{name} is not a list of tickers")
    if len(set(value)) != len(value):
        raise ValueError(f"{name} repeats a ticker")
    return set(value)


def _counted(members: set[str], when: str) -> None:
    if not COUNT_RANGE[0] <= len(members) <= COUNT_RANGE[1]:
        raise ValueError(f"{len(members)} members after {when}")


def check_doc(doc: Any, today: date) -> None:
    """Refuse (``ValueError``) a member file a reader must not trust.

    Checked: the version; ``base_date``, each change date, ``covers_to`` and ``checked_through`` are days; change
    dates rise after ``base_date``; each change removes only members and adds only names that are not members; the
    member count stays in :data:`COUNT_RANGE` throughout; ``covers_to`` is on or after the last change;
    ``last_count`` is the final count; and neither ``covers_to`` nor ``checked_through`` is after ``today``.

    It checks the file's shape and arithmetic, not its truth: a wrong name the source listed passes.
    """
    if not isinstance(doc, dict):
        raise ValueError("the file is not a JSON object")
    if doc.get("version") != VERSION:
        raise ValueError(f"version is not {VERSION}")
    last = _day(doc.get("base_date"), "base_date")
    current = _tickers(doc.get("base_members"), "base_members")
    _counted(current, "base_date")
    changes = doc.get("changes")
    if not isinstance(changes, list):
        raise ValueError("changes is not a list")
    for change in changes:
        if not isinstance(change, dict):
            raise ValueError("a change is not an object")
        day = _day(change.get("date"), "a change date")
        if day <= last:
            raise ValueError(f"change {day.isoformat()} is not after the one before it")
        add = _tickers(change.get("add"), f"change {day.isoformat()} add")
        remove = _tickers(change.get("remove"), f"change {day.isoformat()} remove")
        if not add and not remove:
            raise ValueError(f"change {day.isoformat()} changes nothing")
        if not remove <= current or add & current:
            raise ValueError(f"change {day.isoformat()} does not apply to the members before it")
        current = (current - remove) | add
        _counted(current, f"change {day.isoformat()}")
        last = day
    covers_to = _day(doc.get("covers_to"), "covers_to")
    if covers_to < last:
        raise ValueError("covers_to is before the last change")
    if covers_to > today:
        raise ValueError("covers_to is after today")
    if doc.get("last_count") != len(current):
        raise ValueError("last_count is not the final member count")
    if doc.get("checked_through") is not None and _day(doc["checked_through"], "checked_through") > today:
        raise ValueError("checked_through is after today")


def last_known_day(doc: dict[str, Any]) -> date:
    """The last day the file's members are known for: the later of ``covers_to`` and ``checked_through``."""
    covers_to = _day(doc.get("covers_to"), "covers_to")
    if doc.get("checked_through") is None:
        return covers_to
    return max(covers_to, _day(doc["checked_through"], "checked_through"))


def _history(doc: dict[str, Any]) -> tuple[str, list[str], list[tuple[str, list[str], list[str]]]]:
    return (doc["base_date"], sorted(doc["base_members"]),
            [(c["date"], sorted(c["add"]), sorted(c["remove"])) for c in doc["changes"]])


def extends(runtime: dict[str, Any], committed: dict[str, Any]) -> bool:
    """True when ``runtime`` is ``committed`` grown: the same start set, and the committed changes, unaltered, as
    the first of its own. False for any difference in what the committed file already holds, and for a committed
    file whose history cannot be read."""
    try:
        r_base, r_members, r_changes = _history(runtime)
        c_base, c_members, c_changes = _history(committed)
    except (KeyError, TypeError):
        return False
    return (r_base, r_members) == (c_base, c_members) and r_changes[:len(c_changes)] == c_changes


@dataclass(frozen=True)
class MemberFile:
    """One read of the member list: the bytes, the parsed file, and why this file was the one read."""

    origin: str                    # "committed" or "runtime"
    name: str                      # what a receipt calls the file
    raw: bytes
    doc: dict[str, Any]
    sha256: str
    runtime_status: str            # one of the RUNTIME_* values
    runtime_reason: str | None     # why the runtime file was not used; None when it was, or none is configured
    runtime_sha256: str | None     # the runtime file's bytes whenever they were read, used or not
    committed_sha256: str

    def receipt(self) -> dict[str, Any]:
        """The part of a reader's receipt that says which file it read and why."""
        return {
            "file": self.name, "origin": self.origin, "sha256": self.sha256,
            "committed_sha256": self.committed_sha256,
            "runtime": {"setting": SETTING, "status": self.runtime_status, "reason": self.runtime_reason,
                        "sha256": self.runtime_sha256},
        }


def select(runtime_path: Path | str | None = _FROM_SETTINGS, *, committed_path: Path | None = None,
           today: date | None = None) -> MemberFile:
    """The member file a live reader uses now (see the module text for the rule).

    ``runtime_path``: the runtime file; by default ``GRID_SP500_MEMBERSHIP_PATH`` from settings. None or blank: no
    runtime file. ``committed_path``: the committed file (default :data:`COMMITTED_PATH`). ``today``: the New York
    day the date checks use (default: now).

    Never raises for the runtime file. Raises what reading and parsing the committed file raises.
    """
    committed_raw = Path(committed_path or COMMITTED_PATH).read_bytes()
    committed_doc = json.loads(committed_raw)
    committed_sha = hashlib.sha256(committed_raw).hexdigest()

    def committed(status: str, reason: str | None, runtime_sha: str | None = None) -> MemberFile:
        return MemberFile(ORIGIN_COMMITTED, COMMITTED_NAME, committed_raw, committed_doc, committed_sha,
                          status, reason, runtime_sha, committed_sha)

    if runtime_path is _FROM_SETTINGS:
        runtime_path = configured_runtime_path()
    if runtime_path is None or not str(runtime_path).strip():
        return committed(RUNTIME_NOT_CONFIGURED, None)
    path = Path(str(runtime_path).strip())
    try:
        if not path.is_file():
            return committed(RUNTIME_ABSENT, "the runtime file is not there")
        if path.stat().st_size > MAX_BYTES:
            return committed(RUNTIME_REFUSED, f"the runtime file is larger than {MAX_BYTES} bytes")
        raw = path.read_bytes()
    except OSError as exc:
        return committed(RUNTIME_UNREADABLE, f"the runtime file could not be read: {type(exc).__name__}")
    sha = hashlib.sha256(raw).hexdigest()
    try:
        doc = json.loads(raw)
        check_doc(doc, today or new_york_today())
    except (ValueError, RecursionError) as exc:       # json.JSONDecodeError and UnicodeDecodeError are ValueErrors
        why = str(exc) if type(exc) is ValueError else type(exc).__name__
        return committed(RUNTIME_REFUSED, f"the runtime file failed its checks: {why}", sha)
    if not extends(doc, committed_doc):
        return committed(RUNTIME_NOT_AN_EXTENSION,
                         "the runtime file does not extend the committed file's history", sha)
    try:
        behind = last_known_day(doc) < last_known_day(committed_doc)
    except ValueError:
        behind = False                                # the committed file's own days are not this check's to judge
    if behind:
        return committed(RUNTIME_OLDER, "the runtime file's last known day is before the committed file's", sha)
    return MemberFile(ORIGIN_RUNTIME, path.name, raw, doc, sha, RUNTIME_USED, None, sha, committed_sha)
