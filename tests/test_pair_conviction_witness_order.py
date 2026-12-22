"""Regression: the pair-conviction unit tests must not break the #1352 witness.

``tests/test_pair_conviction.py`` swaps ``intelligence.decision_gateway`` in
``sys.modules`` for a fake. Until the swap went through
``monkeypatch.setitem``, its teardown popped the entry, so a later import
loaded a second gateway module. The release witness
(``tests/test_1352_option_b_release_witness.py``) patches the module object
it imported at collection, so three cases of
``test_e_the_pair_ticket_abstains_when_both_legs_abstain`` failed whenever
the two files ran in that order in one process. CI's file-per-worker
scheduling rarely puts them together, so this test runs them in that order
in one child pytest process.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from tests import ci_scheduling as _ci

_REPO = Path(__file__).resolve().parents[1]
_ORDER = (
    "tests/test_pair_conviction.py",
    "tests/test_1352_option_b_release_witness.py",
)


def test_pair_conviction_then_release_witness_in_one_process() -> None:
    env = dict(os.environ)
    # The child is not a CI shard: it must not filter by shard or write
    # into the parent run's coverage manifest.
    env.pop(_ci.SHARD_ENV, None)
    env.pop(_ci.MANIFEST_ENV, None)
    env.setdefault("DB_PASSWORD", "testpass")
    env.setdefault("GRID_JWT_SECRET", "test-secret-ci")

    proc = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-q",
            "-p",
            "no:randomly",
            "-p",
            "no:cacheprovider",
            "-p",
            "no:xdist",
            *_ORDER,
        ],
        check=False,
        cwd=_REPO,
        env=env,
        capture_output=True,
        text=True,
        timeout=170,
    )

    assert proc.returncode == 0, proc.stdout[-4000:] + proc.stderr[-2000:]
