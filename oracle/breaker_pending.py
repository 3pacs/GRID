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

import json
import os
import uuid
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path

_ALERTED = "outage-alerted"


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


def _event_from_json(raw: str) -> BreakerEvent:
    event = BreakerEvent(**json.loads(raw))
    uuid.UUID(event.id)
    if event.kind not in ("stop", "outcome"):
        raise ValueError("unknown kind")
    for number in (event.pnl, event.position_delta, event.price):
        if isinstance(number, bool) or not isinstance(number, (int, float)):
            raise ValueError("not a number")
    return event


class PendingEvents:
    """The folder of events that still have to reach the database."""

    def __init__(self, folder: str | Path) -> None:
        self.folder = Path(folder)

    def save(self, event: BreakerEvent) -> None:
        """Write one event so that it survives a crash. Raises OSError if it can't."""
        self.folder.mkdir(parents=True, exist_ok=True)
        part = self.folder / f".{event.id}.part"
        with open(part, "w", encoding="utf-8") as handle:
            json.dump(asdict(event), handle, allow_nan=False)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(part, self.folder / f"{event.id}.json")
        folder = os.open(self.folder, os.O_RDONLY)
        try:
            os.fsync(folder)
        finally:
            os.close(folder)

    def load(self) -> list[BreakerEvent]:
        """Every waiting event, oldest first.

        Raises OSError when the folder cannot be read and ValueError when a
        file makes no sense: both mean stopped.
        """
        try:
            names = [n for n in os.listdir(self.folder) if n.endswith(".json")]
        except FileNotFoundError:
            return []
        events = []
        for name in names:
            try:
                events.append(_event_from_json((self.folder / name).read_text(encoding="utf-8")))
            except FileNotFoundError:
                continue  # another process has just saved it
            except (TypeError, ValueError):
                raise ValueError(f"unreadable file {self.folder / name}") from None
        return sorted(events, key=lambda e: e.at)

    def remove(self, event: BreakerEvent) -> None:
        (self.folder / f"{event.id}.json").unlink(missing_ok=True)

    def claim_outage_alert(self) -> bool:
        """True for the first process to report an outage, so it is e-mailed once."""
        try:
            self.folder.mkdir(parents=True, exist_ok=True)
            os.close(os.open(self.folder / _ALERTED, os.O_CREAT | os.O_EXCL | os.O_WRONLY))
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
