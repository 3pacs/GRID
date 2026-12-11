"""Export ``security_master`` and its CIK and ticker ``security_identifiers`` rows as JSON lines (GRID#1129, G3).

Read-only: one transaction set READ ONLY, parameterless SELECTs, no write. The output is the identity input of
``analysis/d1_universe.py``, in the shape ``scripts/build_security_master_all_issuers.py`` writes
(``{"t": "sm", ...}`` and ``{"t": "si", ...}``), sorted, so the same table state gives the same bytes.

Usage, from the repository root with the service environment loaded:
    python -B docs/research/d0-receipts/g3_security_master_export.py OUT.jsonl
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from sqlalchemy import create_engine, text

sys.path.insert(0, str(Path.cwd()))
from config import settings  # noqa: E402

SM = text("SELECT entity_id, cik, name, is_active, delisted_at, source FROM security_master ORDER BY entity_id")
SI = text("SELECT entity_id, id_scheme, id_value, valid_from, valid_to, is_primary, conflict_flag, source "
          "FROM security_identifiers WHERE id_scheme IN ('cik', 'ticker') "
          "ORDER BY entity_id, id_scheme, id_value, valid_from")


def _day(v):
    return None if v is None else v.isoformat()


def main(out: Path) -> dict:
    if out.exists():
        raise SystemExit(f"{out} exists")
    eng = create_engine(settings.DB_URL)
    lines = []
    with eng.connect() as c:
        c.execute(text("SET TRANSACTION READ ONLY"))
        for r in c.execute(SM).mappings():
            lines.append({"t": "sm", "entity_id": r["entity_id"], "cik": r["cik"], "name": r["name"],
                          "is_active": r["is_active"], "delisted_at": _day(r["delisted_at"]), "source": r["source"]})
        for r in c.execute(SI).mappings():
            lines.append({"t": "si", "entity_id": r["entity_id"], "id_scheme": r["id_scheme"], "id_value": r["id_value"],
                          "valid_from": _day(r["valid_from"]), "valid_to": _day(r["valid_to"]),
                          "is_primary": r["is_primary"], "conflict_flag": r["conflict_flag"], "source": r["source"]})
        c.rollback()
    body = "".join(json.dumps(x, sort_keys=True) + "\n" for x in lines)
    out.write_text(body)
    return {"sm": sum(x["t"] == "sm" for x in lines), "si": sum(x["t"] == "si" for x in lines)}


if __name__ == "__main__":
    print(json.dumps(main(Path(sys.argv[1]))))
