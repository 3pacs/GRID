"""Stops and losses the database did not take, kept on disk until it does.

``oracle.breaker_store`` keeps the kill switch in the database. When a stop or
a loss cannot be saved there, it is written here as one small file, outside
the release folders (``settings.GRID_KILL_SWITCH_DIR``). Every GRID process on
the server looks here before each check and is stopped while a file is there.
The file goes away only after its content is committed to the database, so
neither the end of the process that wrote it nor a restart loses it.

Each event has an id that is saved with it in the database, so a commit whose
answer was lost is never counted twice.
"""

from __future__ import annotations

import contextlib
import fcntl
import json
import math
import os
import stat
import time
import uuid
from collections.abc import Iterator
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path

_ALERTED = "outage-alerted"

# Longer than one database step under the lock can take (its own timeouts are 5 s each).
LOCK_WAIT_S = 20.0


@dataclass
class BreakerEvent:
    """One change to the kill switch: a ``stop``, a ``reset``, a trade's ``outcome`` or a step of an ``order``."""

    kind: str
    reason: str
    by: str
    regime: str = ""
    pnl: float = 0.0
    position_delta: float = 0.0
    price: float = 0.5
    id: str = field(default_factory=lambda: str(uuid.uuid4()))
    at: str = field(default_factory=lambda: datetime.now(timezone.utc).isoformat())


def _event_from_file(name: str, raw: str) -> BreakerEvent:
    event = BreakerEvent(**json.loads(raw))
    if f"{uuid.UUID(event.id)}.json" != name:
        raise ValueError("the file has another event's name")
    if event.kind not in ("stop", "outcome"):
        raise ValueError("unknown kind")
    if not all(isinstance(text, str) for text in (event.reason, event.by, event.regime)):
        raise ValueError("not a text")
    for number in (event.pnl, event.position_delta, event.price):
        if isinstance(number, bool) or not isinstance(number, (int, float)) or not math.isfinite(number):
            raise ValueError("not a number")
    if datetime.fromisoformat(event.at).tzinfo is None:
        raise ValueError("the time has no zone")
    return event


class PendingEvents:
    """The folder of events that still have to reach the database.

    Only the user that runs GRID may open it, and it must be a real folder,
    not a link. A folder that is gone is an error, not an empty one: the
    database remembers that it was there (``BreakerState.folder_ready``).
    """

    def __init__(self, folder: str | Path) -> None:
        self.folder = Path(folder)
        self._lock_file = self.folder.with_name(self.folder.name + ".lock")

    @contextlib.contextmanager
    def locked(self, wait_s: float = LOCK_WAIT_S) -> Iterator[None]:
        """Hold the one lock on this server for the switch. Taken before the database's row lock, never after.

        Raises TimeoutError (an OSError) when another process keeps it.
        """
        self.folder.parent.mkdir(parents=True, exist_ok=True)
        handle = os.open(self._lock_file, os.O_RDWR | os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC, 0o600)
        try:
            deadline = time.monotonic() + wait_s
            while True:
                try:
                    fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    break
                except BlockingIOError:
                    if time.monotonic() > deadline:
                        raise TimeoutError("another process holds the kill switch lock") from None
                    time.sleep(0.02)
            yield
        finally:
            os.close(handle)  # also lets go of the lock

    def create(self) -> None:
        """Make the folder if it is not there."""
        self.folder.mkdir(mode=0o700, parents=True, exist_ok=True)
        self._sync(self.folder.parent)
        self._check_folder()

    def _check_folder(self) -> None:
        info = os.lstat(self.folder)
        if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.geteuid() or info.st_mode & 0o077:
            raise PermissionError("the folder must be a real one that only the user running GRID can open")

    @staticmethod
    def _sync(folder: Path) -> None:
        handle = os.open(folder, os.O_RDONLY)
        try:
            os.fsync(handle)
        finally:
            os.close(handle)

    def save(self, event: BreakerEvent) -> None:
        """Write one event so that it survives a crash. Raises OSError if it can't."""
        self.create()
        part = self.folder / f".{event.id}.part"
        handle = os.open(part, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600)
        with open(handle, "w", encoding="utf-8") as out:
            json.dump(asdict(event), out, allow_nan=False)
            out.flush()
            os.fsync(out.fileno())
        os.replace(part, self.folder / f"{event.id}.json")
        self._sync(self.folder)

    def names(self) -> list[str]:
        """The waiting files. Raises FileNotFoundError when the folder is gone."""
        self._check_folder()
        return [n for n in os.listdir(self.folder) if n.endswith(".json")]

    def load(self) -> list[BreakerEvent]:
        """Every waiting event, oldest first.

        Raises OSError when the folder cannot be read and ValueError when a
        file makes no sense: both mean stopped.
        """
        events = []
        for name in self.names():
            try:
                handle = os.open(self.folder / name, os.O_RDONLY | os.O_NOFOLLOW)
                with open(handle, encoding="utf-8") as source:
                    events.append(_event_from_file(name, source.read()))
            except FileNotFoundError:
                continue  # another process has just saved it
            except (AttributeError, TypeError, ValueError):
                raise ValueError(f"unreadable file {self.folder / name}") from None
        return sorted(events, key=lambda e: datetime.fromisoformat(e.at))

    def remove(self, event: BreakerEvent) -> None:
        (self.folder / f"{event.id}.json").unlink(missing_ok=True)
        self._sync(self.folder)

    def claim_outage_alert(self) -> bool:
        """True for the first process to report an outage, so it is e-mailed once."""
        try:
            os.close(os.open(self.folder / _ALERTED, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600))
        except FileExistsError:
            return False
        except OSError:
            pass  # two e-mails are better than none
        return True

    def end_outage(self) -> None:
        try:
            (self.folder / _ALERTED).unlink(missing_ok=True)
        except OSError:
            pass
