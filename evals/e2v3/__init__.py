"""E2 v3 (PROPOSAL): the forward D1 rule and the D1 decision-log registration (D0 contract §10.9 rule 8).

A sibling of ``evals/e2`` (e2-v1, the live ``grid-e2-scoreboard`` job) and ``evals/e2v2`` (the options cost
class). Neither changes. This package adds, for the forward D1 registrations D1-F1-FWD and D1-F2-FWD:

* ``d1_stream``: the ``e2-stream-v1`` record format of the decisions made at D, and its reader over records
  already verified and bounded to a run instant (one prediction per event and horizon);
* ``d1_outcome``: the outcome return basis of rule 8 (total return from the entry open to the exit close on raw
  bars, splits and cash dividends counted by ex-date);
* ``d1_rule``: §5.3's statistic for one family x horizon cell: the top quintile's mean net excess return minus the
  declare-all mean, with a two-way cluster bootstrap by event week and issuer (B 10 000, seed 20261107).

It is a proposal. ``rules.json`` carries ``status: PROPOSAL`` and ``approved_by: PENDING`` until the owner signs
it off after the independent review. Nothing here is activated: there is no ledger writer, no file is written,
and no job runs it. Reading a live decision log, maturing horizons and taking a cell's one look are later steps
(contract §10.9 rules 7 and 8), each its own approval. See ``evals/e2v3/README.md``.

Every file here is hash-pinned in ``MANIFEST.sha256``; a change is a new version.
"""

VERSION = "e2-v3"
STATUS = "PROPOSAL"
BUILDS_ON_VERSION = "e2-v1"
BUILDS_ON_MANIFEST_SHA256 = "7bc9a6cd54a4f1081dfac635d7df00ea16b95e19c20b77ea17517ea0e289987f"
RULE_ID = "d1.top_minus_declare_all.v1"
STREAM = "d1_forward_v1"
