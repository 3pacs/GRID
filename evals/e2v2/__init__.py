"""E2 v2: the e2-costs-v2 cost model, which adds the ``us_equity_option_0dte`` class.

A sibling of ``evals/e2``, which stays e2-v1: the live ``grid-e2-scoreboard`` job
runs ``python -m evals.e2 run`` from the release tree with cost model
``e2-costs-v1``, and nothing here changes what it computes or writes. v2 imports
the frozen v1 scorer for every bp class and verifies the v1 manifest; it adds
the options class's cash-per-share arithmetic (``options.py``).

v2 has no ledger writer and no ``run`` command. Scoring a stream with it (for
example D2-H2 through D3) is a later, separately approved version and an owner
activation step. See ``evals/e2v2/README.md``.

Every file here is hash-pinned in ``MANIFEST.sha256``; a change is a new version.
"""

VERSION = "e2-v2"
COST_MODEL_VERSION = "e2-costs-v2"
BUILDS_ON_VERSION = "e2-v1"
BUILDS_ON_MANIFEST_SHA256 = "7bc9a6cd54a4f1081dfac635d7df00ea16b95e19c20b77ea17517ea0e289987f"
