"""E2 v4 (PROPOSAL): forward D1's controls and the reader of its decision log (D0 contract §5.1, §10.9 rules 7-9).

A sibling of ``evals/e2`` (e2-v1, the live ``grid-e2-scoreboard`` job), ``evals/e2v2`` and ``evals/e2v3``. None of
them changes. e2-v3 fixed the judged statistic and named two controls it did not have. This package adds:

* ``d1_controls``: rule ``d1.controls.v1``, §5.1's ±60-session placebo and shuffled-relationship control. Both are
  reported beside e2-v3's result and never judged;
* ``d1_reader``: the adapter e2-v3 left out. It reads the ``d1_forward_v1`` log under e2-v1's chain verification,
  computes the last matured session by rule 7's capture clock, adds the 8-Ks the log never held, counts rule 7's look
  trigger without reading a price, and computes one cell's look from bars the caller passes.

It is a proposal. ``rules.json`` carries ``status: PROPOSAL`` and ``approved_by: PENDING``. Nothing here is activated:
no job runs it and it writes nothing. The callers that touch the stores are ``ingestion/d1_forward/decision_log.py``
(the writer) and ``analysis/d1_forward_look.py`` (the runner). Both refuse until a family's window-open receipt is
committed, and the runner reads outcomes only through ``analysis/d1_look_gate.py``.

Every file here is hash-pinned in ``MANIFEST.sha256``; a change is a new version.
"""

VERSION = "e2-v4"
STATUS = "PROPOSAL"
#: The frozen packages this one imports, by released version and manifest hash.
BUILDS_ON = {
    "e2-v1": "7bc9a6cd54a4f1081dfac635d7df00ea16b95e19c20b77ea17517ea0e289987f",
    "e2-v3": "e32072f1dbf17ee0bcbbf5dd33685d00b94cbc53aaf48a4f66e5d3953a570811",
}
CONTROLS_RULE_ID = "d1.controls.v1"
