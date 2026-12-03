"""Write the pre-market daily layout and hand it to the fleet reporter (analysis/daily_layout.py).

    python -m scripts.daily_layout run --out /data/grid_v4/daily-layout [--report] [--dry-run]

The owner's cloud morning routine reads only git checkouts, so the layout is delivered through the vault:
``agent-report <agent> grid-daily-layout <file>`` lands it in ``00-Agent-Reports/<day>/``. The database is read
through a read-only connection (``default_transaction_read_only=on``, checked before any read; the run refuses
otherwise). The file is private: the folder is 0700 and the file 0600. A rerun for the same session replaces
nothing unless ``--force``: the first layout of a session is the one the routine read.

Exit codes: 0 written (or already written, or dry run), 2 refused (bad flag, not read-only), anything else: failed
and no file was written. A layout with data gaps is still written: the gaps are its content.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from datetime import UTC, date, datetime
from pathlib import Path

REPO = Path(__file__).resolve().parent.parent
if str(REPO) not in sys.path:
    sys.path.insert(0, str(REPO))

from analysis import daily_layout as L  # noqa: E402
from analysis import desk_brief as B  # noqa: E402
from utils.redaction import redact_secrets  # noqa: E402

DEFAULT_AGENT = "grid-svr"


def _code_version() -> str | None:
    try:
        out = subprocess.run(["git", "-C", str(REPO), "rev-parse", "--short", "HEAD"], capture_output=True, text=True,
                             timeout=5).stdout.strip()
        return out or None
    except Exception:  # noqa: BLE001
        return None


def make_engine():
    """A read-only engine. ``DAILY_LAYOUT_DB_URL`` overrides the default local peer-authenticated URL."""
    from sqlalchemy import create_engine

    url = os.environ.get("DAILY_LAYOUT_DB_URL", "postgresql+psycopg2:///griddb")
    args = {"options": "-c default_transaction_read_only=on"} if url.startswith("postgresql") else {}
    return create_engine(url, connect_args=args, pool_pre_ping=False)


def write_once(out: Path, stem: str, md: str, js: dict, *, force: bool) -> tuple[bool, Path]:
    out.mkdir(mode=0o700, parents=True, exist_ok=True)
    os.chmod(out, 0o700)
    md_path, js_path = out / f"{stem}.md", out / f"{stem}.json"
    if (md_path.exists() or js_path.exists()) and not force:
        return False, md_path
    for path, data in ((js_path, json.dumps(js, indent=1, sort_keys=True) + "\n"), (md_path, md)):
        tmp = path.with_name(path.name + ".tmp")
        fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        with os.fdopen(fd, "w") as f:
            f.write(data)
        os.replace(tmp, path)
    return True, md_path


def run(args: argparse.Namespace) -> int:
    now = datetime.now(UTC)
    as_of = now
    by_hand = False
    if args.as_of:
        as_of = B.parse_clock(args.as_of)
        if as_of is None:
            print(json.dumps({"refused": "--as-of must carry its offset"}))
            return 2
        if as_of > now:
            print(json.dumps({"refused": f"--as-of {B.iso(as_of)} is still ahead"}))
            return 2
        by_hand = True
        if not args.dry_run:
            print(json.dumps({"refused": "--as-of is for --dry-run only: live sources cannot be replayed"}))
            return 2
    engine = make_engine()
    try:
        L.assert_read_only(engine)
    except Exception as exc:  # noqa: BLE001
        # A driver error can carry the connection URL; the command's output reaches cron mail and the journal.
        print(json.dumps({"refused": "read-only connection not confirmed: "
                          + (redact_secrets(f"{type(exc).__name__}: {exc}") or "")}))
        return 2
    layout = L.build_layout(engine, as_of=as_of, generated_at=datetime.now(UTC), as_of_by_hand=by_hand,
                            code_version=_code_version(),
                            session_day=date.fromisoformat(args.session) if args.session else None)
    md = L.render_markdown(layout)
    if args.dry_run:
        sys.stdout.write(md)
        return 0
    stem = f"{layout['session']}-{L.SLUG}"
    wrote, path = write_once(Path(args.out), stem, md, layout, force=args.force)
    result = {"session": layout["session"], "as_of": layout["as_of"], "written": wrote, "file": str(path),
              "data_gaps": [g["section"] for g in layout["data_gaps"]]}
    if args.report:
        # The hub shim is fail-soft (exit 0 even when it spools); its stdout is the delivery receipt to read.
        proc = subprocess.run([args.reporter, args.agent, L.SLUG, str(path)], capture_output=True, text=True,
                              timeout=60, check=False)
        receipt = redact_secrets((proc.stdout + proc.stderr).strip()) or ""     # redacted whole, then cut
        result["report"] = {"exit": proc.returncode, "receipt": receipt[-400:]}
    print(json.dumps(result))
    return 0


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    sub = p.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--out", default=os.environ.get("DAILY_LAYOUT_DIR", "/data/grid_v4/daily-layout"))
    r.add_argument("--session", help="XNYS session day YYYY-MM-DD (default: today's session, or the next)")
    r.add_argument("--as-of", help="a past clock with its offset, for a dry run by hand")
    r.add_argument("--dry-run", action="store_true", help="print the markdown; write and report nothing")
    r.add_argument("--report", action="store_true", help="deliver the file with the fleet reporter")
    r.add_argument("--agent", default=DEFAULT_AGENT)
    r.add_argument("--reporter", default="agent-report")
    r.add_argument("--force", action="store_true", help="replace today's file")
    return run(p.parse_args(argv))


if __name__ == "__main__":
    raise SystemExit(main())
