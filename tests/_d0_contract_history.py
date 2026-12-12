"""Rebuild superseded D0 contract revisions from the signed file, for the tests that check them as history.

Each applied revision is a set of anchored replacements (its draft) with placeholders filled at signing (its applied
record). Reversing the replacements, newest first, gives the earlier revision's file; the tests check that the
rebuild hashes to that revision's pin, so a history test never reads a body that was not signed.
"""

from __future__ import annotations

import json
from functools import cache
from pathlib import Path

from analysis import d0_manifest as M

ROOT = Path(__file__).resolve().parents[1]
SIGNED_FILE = (ROOT / M.CONTRACT_PATH).read_text(encoding="utf-8").replace("\r\n", "\n")
REVISION_9_DRAFT = json.loads((ROOT / "docs/research/d0-contract-revision-9-draft.json").read_text(encoding="utf-8"))
REVISION_9_APPLIED = json.loads((ROOT / "docs/research/d0-contract-revision-9.applied.json").read_text(encoding="utf-8"))
REVISION_8_BODY_SHA256 = "d4f6fc1c959fab62d2c3ef5b273d13363f6bbc731cf144934d27a62202ca7054"


def fill(text: str, fills: dict[str, str]) -> str:
    for k, v in fills.items():
        text = text.replace(k, v)
    return text


@cache
def revision_8_file() -> str:
    """The revision 8 file, rebuilt by reversing revision 9's replacements; its body hashes to the revision 8 pin."""
    text = SIGNED_FILE
    for c in reversed(REVISION_9_DRAFT["changes"]):
        rep = fill(c["replacement"], REVISION_9_APPLIED["filled_at_signing"])
        assert text.count(rep) == 1, c["section"]
        text = text.replace(rep, c["anchor"], 1)
    assert M.body_sha256(M.contract_body(text)) == REVISION_8_BODY_SHA256
    return text
