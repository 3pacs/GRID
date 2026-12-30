"""Ledger-steered exploration for the offline research contract (S11).

The "self-improving" part of the hypothesis loop, and nothing more: a global,
append-only, hash-chained ledger of every trial ever declared decides which
hypothesis *families* (feature class x target x horizon) get the next run's
trial budget, while the error budget is kept honest across all runs.

Outputs are files and ledger records only. This module has no DB, provider,
route, timer or registry wiring. It never changes weights, never promotes and
never rescores; every record carries ``promotion_allowed: false``.

Flow (one run)
--------------
1. :func:`allocate` reads the ledger only (never data), scores each family by
   its ledger outcomes, and appends an ``allocation`` record that freezes the
   run's declared trial list, its alpha and its windows *before any data is
   touched*.
2. :func:`protocol_for_allocation` turns that record into the run's
   :class:`~analysis.offline_research_proof.Protocol`
   (``selection="ledger_holm"``, ``trials`` = the declared list,
   ``selection_alpha`` = the issued alpha, ``allocation_sha256`` = the record
   hash). The contract (``discover``/``evaluate_holdout``) runs unchanged.
3. :func:`record_run` checks the frozen discovery manifest and the holdout
   result against the open allocation and appends a ``run_result`` record
   with every declared trial's p-value, status and holdout outcome.
4. :func:`ingest_forward_outcomes` (later, S10) appends final forward-log
   verdicts for holdout survivors from an input file.

Identity, catalog and anchor (review of #663)
---------------------------------------------
* A trial's *scientific identity* is feature x target x horizon (target
  series, label, horizon, feature series and transform), independent of class
  labels and direction. The window registry is keyed on its sha256, which is
  S10's ``identity_sha256``.
* The catalog (families, features, classes, self_lag pairs) is frozen at
  genesis by hash; it may only be extended via owner-approved, add-only
  catalog extensions (exact prefixes preserved, no mutations or reclassifications).
  An allocation with any catalog other than the ledger's effective catalog
  is refused. Recorded approval_ref and approved_by are supplied audit evidence,
  not authenticated owner authority; extension execution requires explicit
  owner authorization.
* A file ledger cannot be opened, created or appended without its external
  anchor: a second append-only, hash-chained JSONL file that records the
  ledger id and the ledger's (seq, head sha256) after every append. Loading
  refuses a ledger that is shorter or longer than its anchor or whose lines
  do not hash to the anchored heads, so truncation at a line boundary, an
  edit of the last record and a restarted run counter are all refused.
  Genesis refuses an existing anchor: one anchor pins one canonical ledger
  id for good (``CANONICAL_LEDGER_ID`` for the real program), and a fresh
  ledger file cannot reset ``k`` to 1 against it. Keep the anchor on a
  separate append-only location from the ledger; a caller who deletes both
  files can start over, which no file-level check can prevent.

Allocation policy
-----------------
Each eligible family is a Beta-Bernoulli arm. A trial is a success when it was
selected in discovery *and* survived its holdout (or, later, passed its
forward log); every other declared trial of that family (not selected, failed
holdout, untestable, failed forward) is a failure. The next run's budget is
split by Thompson sampling's allocation probability -- the posterior
probability that each arm has the highest yield, computed by quadrature
(no sampling noise, so identical arms get identical shares) -- after an
exploration floor of ``floor`` trials for every eligible arm. Exact ties in
the largest-remainder split are broken by a seeded hash, never by name. Within an arm, features that succeeded before
are re-tested first (replication on fresh data), then the least-tested ones.

Ineligible, always: ``SELF_LAG`` families (a target predicting itself or a
declared near-copy), excluded telemetry features, and any family without a
fresh window (below).

Cross-run error control
-----------------------
The ledger's genesis freezes a global level ``q`` (<= 0.10). Run ``k``
(counting every allocation, including abandoned ones) is issued
``alpha_k = q / (k (k + 1))``; these sum to ``q k / (k + 1) < q`` for ever.
Inside a run, discovery selects by Holm's step-down at ``alpha_k`` over every
declared trial (untestable ones at p = 1). Holm controls the family-wise error
at ``alpha_k`` under arbitrary dependence, so by the union bound the
probability of *any* false discovery across every run the ledger will ever
record is at most ``sum_k alpha_k < q``. FWER <= q implies FDR <= q. Holdout
confirmation (Bonferroni over the run's selections) only removes selections.
The bound is nominal: it assumes each null p-value is valid, and the
block-permutation null is itself anti-conservative in small samples (about
7% rejections at nominal 5% when the 8-block cap binds at n = 60, see
``offline_research_proof.CAPPED_BLOCK_CALIBRATION``), so the realised
cross-run error can exceed ``q`` by the same factor there.

Permutation resolution (S6): a block-permutation p-value is at least
``1 / (perms + 1)``, so a run whose Holm first step ``alpha_k / m`` sits below
that can never select (run 5 with 50 trials needs ~6.7e-5; 10000 perms reach
only ~1e-4). :func:`default_perms` derives the count so the minimum attainable
p is ``PERMS_MARGIN`` (10x) below ``alpha_k / m`` and raises
:class:`PermutationBudgetError` when ``PERMS_CAP`` cannot reach it (the
synthetic runner abandons the allocation first). Every ``run_result`` records
``min_attainable_p`` and ``first_step_threshold``.

Why not LORD / SAFFRON / alpha-investing or a cumulative global BH: the
p-values here are dependent inside a run (every feature of a family shares
the same target labels, features are correlated) and across runs (shared
targets and features), and the online-FDR guarantees of LORD/SAFFRON/
alpha-investing need independence or PRDS/local-dependence conditions that
cannot be checked here. A global BH over the cumulative ledger needs PRDS,
re-decides old trials every time the denominator grows (a discovery acted on
in run 3 can be revoked by run 9, after its holdout was consumed), and its
repeated looks are not covered by a single-look guarantee. Alpha spending
with Holm is valid under any dependence; its cost is power, which the
allocator pays back by concentrating the budget (fewer trials in a run means
a larger Holm level per trial).

Windows (single-use holdout registry)
-------------------------------------
Adaptive allocation is only honest if a re-tested trial's null p-value is
still valid given the outcomes that steered it there. Every run declares one
window ``[start, end)`` (discovery ``[start, split)`` + holdout
``[split, end)``) on *label* time. Every declared trial touches that window
for its scientific identity, and a forward verdict touches
``[end of the trial's run, evaluated_through]`` for its identity. The
allocator never declares an identity on a window that overlaps anything the
identity touched before. A holdout is therefore never re-tested, forward
data that produced a verdict is never re-used by a later run, and no
identity is re-tested on outcomes it has already seen. A family stays
eligible while it has fresh identities. Caveat: identities that share a
target share its labels, so their conditional validity rests on the
permutation null being valid given the target sequence.

Forward-log input (S10 interface)
---------------------------------
:func:`ingest_forward_outcomes` reads a JSONL file whose lines carry
:data:`FORWARD_OUTCOME_FIELDS`. Only final verdicts are accepted (``pass``,
``fail`` or ``inconclusive``, after the pre-registered stop rule), only for
ledger trials that survived their holdout and whose ``candidate_sha256``
matches, and at most one per trial. ``inconclusive`` updates no score but
still touches the forward window. A verdict whose forward window overlaps a
window a later run already declared for the same identity is recorded with
``scored: false`` (that data was used twice; neither use may count twice).
The file's sha256 is recorded with each verdict.

Overfitting gate (W2-3, mandatory before any research promotion)
----------------------------------------------------------------
:func:`record_overfit_gate` runs CPCV, PBO (CSCV) and the luck test
(:mod:`alpha_research.validation.overfitting`) on a *trial matrix* of
per-period returns and appends an ``overfit_gate`` record for every outcome:
``pass``, ``provisional`` (every check held, but a trial trends too strongly for
the luck test's 95% to hold; it does not satisfy the gate), ``fail`` (with the
numbers) or ``refused`` (with the reasons), so
negatives are kept. The trial matrix comes only from this ledger:

* its columns must be **exactly** the ``tested`` trials of every recorded
  run (a column outside the ledger, or a ledgered trial missing, is refused:
  PBO over a hand-picked subset of the trials is meaningless);
* every candidate trial must be one of those ledgered trials;
* no allocation may be open (its trials are declared but not yet measured);
* the luck test's trial count is every trial ever declared (abandoned runs and
  untestable trials included), not the matrix width.

Pre-registered thresholds (``OverfitGateConfig``, pinned by
:data:`OVERFIT_GATE_PREREG_SHA256`): PBO < 0.5 and, for every candidate trial,
more than 95% confidence that it beats the best of all declared trials had
none of them any skill; they may be made stricter, never looser. Gate v1 asked
for a deflated Sharpe above 0.95 instead. Its bar grew with the spread of the
trials' Sharpes, so losing trials could sink a good one; a v1 pass does not
satisfy v2.
:func:`require_overfit_gate` is the check every promoting caller makes: it
refuses unless the latest gate record for exactly those trials passed *and*
the ledger has declared no new trial since (a gate passed against 50 trials
says nothing once there are 200). The gate itself never promotes; its record
carries ``promotion_allowed: false`` like every other.

Scored hypothesis batches (2026-11-06)
--------------------------------------
:func:`record_hypothesis_batch` appends a ``hypothesis_batch`` record for each
batch of ``discovered_hypotheses`` that ``intelligence.hypothesis_trials``
scores: every declared trial (tested, untestable and ineligible), its
holdout p-value, the Benjamini-Hochberg q-value the ledger computes over the
whole batch at its frozen ``q``, and the verdict that follows. A hypothesis is
declared in one batch at most (its holdout is spent). The batches draw nothing
from the alpha-spending schedule above (their error control is per-batch BH),
but their trials count in :func:`declared_trial_count`, so a gate passed
before a batch is stale after it.

Module factory runs (3pacs/GRID#1155)
-------------------------------------
A factory ledger (:meth:`Ledger.create_factory`, genesis ``program:
module_factory``, no catalog) records the factory's fluid ranking runs and
nothing else: no S11 allocation, run result, catalog extension or hypothesis
batch may be appended to it, and no factory record to any other ledger. Each
run is declared (``factory_run_declared``: run id, the run file's sha256 and
body, the staged data manifest's sha256 and the trial count the run file
implies) *before* any data is read, then closed by exactly one
``factory_run_result`` (trials, max-T bar, report sha256) or
``factory_run_abandoned`` (reason). One run is open at a time. Factory runs
rank candidates for forward live recording; they draw nothing from the
alpha-spending schedule and claim no discovery, but their trials count in
:func:`declared_trial_count`, so the honest total of shots taken is always
on the ledger.

Live verdicts (3pacs/GRID#1162). A factory candidate is tested only forward,
in a gex-signals ``panel-factory`` slot, by one look. That look's final
verdict comes back as a ``factory_forward_outcome`` record
(:func:`ingest_factory_verdicts`): ``pass``, ``fail`` or ``underpowered``
(the deadline passed before 100 resolved fires: counted, not passed). The
record must name a trial of a result record already on this ledger, by run
id, trial id and the result line's sha256, and a trial takes one verdict
only. It closes no run and opens none, so it may arrive while another run is
open. It is not an S11 ``forward_outcome``: factory trials have no holdout
survivor, allocation window or S11 identity, and none is invented for them.

What identifies a live verdict is the slot's registration hash and the
digest of the exact stored look (``look_sha256``), not the live trial
ledger's head, which only says where that chain stood at export time. A
re-import whose substance is unchanged (same look digest, rule, verdict,
counts, mean, bound, days) adds nothing even if its export time or file
differ; a changed substance for the same trial is refused as a conflict.

An imported verdict is unwitnessed until a nightly Desk receipt that retains
the same stored look is verified (:func:`witness_factory_verdicts`). Nothing
about the receipt is taken from the caller: the receipt log is opened, its
chain, payload files and anchors are checked, an anchor copy held outside the
log must cover the receipt, and the ``panel_trials`` payload is read from the
log. The look's digest is recomputed from the look's exact text in that
payload, and the imported verdict, n, mean, bound, alpha and resolved-fire
count must equal the stored look's; an import that names the look and differs
from it is refused. The witness is its own record, ``factory_forward_witness``,
so the time the verdict arrived and the time its witness arrived stay
separate, and ``summarize()`` never shows an unwitnessed verdict as witnessed.
The record says what code checked and what a person must: that the anchor
copy presented is the one held off-host.

Older-data pre-screen (owner's decision, 2026-11-20). Before a selected
candidate takes one of the ten live slots it gets one registered look on
sessions older than the development window, which the factory itself never
reads (:mod:`analysis.factory_prescreen`). Two records, in this order:

* ``factory_prescreen_registered``, appended before any older data is read
  for the rule: the selected trial, the registration file's sha256, the store
  and the data file's sha256. The hash chain, not a timestamp in a file, is
  what puts the registration before the look. A trial is registered once, and
  one store takes at most :data:`PRESCREEN_MAX_LOOKS` registrations, ever.
* ``factory_prescreen_outcome``, the look: it names its registration record
  by line sha256, and a ledger head at or after that registration that a
  verified nightly Desk receipt read (``registration_witness``). The look
  opens the receipt log, checks it against an anchor copy held outside it,
  and takes the head from the receipt's own payload; the ledger checks that
  head against its own lines and the order of the three times (registered,
  receipt read, looked). A head stated by the caller is not accepted. That
  the anchor copy is the one held off-host is a person's check, and the
  record says so.

A pass is a screen on older data that has been looked at before. It is not
independent evidence and not evidence that the rule works now. It earns the
candidate a live slot, and the live look stays the test.
"""

from __future__ import annotations

import hashlib
import json
import math
from dataclasses import asdict, dataclass
from datetime import date, datetime, timezone
from functools import lru_cache
from pathlib import Path

import numpy as np
import pandas as pd
from scipy.special import betainc, betaln

from analysis.offline_research_proof import (
    LEDGER_SELECTION,
    SELF_LAG,
    Protocol,
    bh_adjusted,
    build_family_rows,
    digest,
    excluded,
    protocol_from_payload,
    run_proof,
    stamp,
)

LEDGER_VERSION = 1
SELF_LAG_CLASS = "SELF_LAG"
KEY_SEPARATOR = "::"
SPENDING = "alpha_k = q / (k * (k + 1)), k = 1, 2, ... (sums to q * k / (k + 1) < q)"
WITHIN_RUN = "holm"
WINDOW_RULE = (
    "a trial identity (feature x target x horizon) may not be declared on a run "
    "whose label window [start, end) overlaps any window it touched before: earlier "
    "runs' [start, end) and forward verdicts' [run end, evaluated_through]"
)
CANONICAL_LEDGER_ID = "grid-hypothesis-loop"
FORWARD_LOG_SOURCE = "hypothesis_forward_v1"
# Scored hypothesis batches (intelligence.hypothesis_trials; files only here).
HYPOTHESIS_BATCH_KIND = "hypothesis_batch"
HYPOTHESIS_TRIAL_STATUSES = ("tested", "untestable", "ineligible")
HYPOTHESIS_VERDICTS = ("confirmed", "invalidated", "expired")
# Module factory ledgers (analysis.module_factory; files only here).
FACTORY_PROGRAM = "module_factory"
FACTORY_DECLARED = "factory_run_declared"
FACTORY_RESULT = "factory_run_result"
FACTORY_ABANDONED = "factory_run_abandoned"
FACTORY_FORWARD = "factory_forward_outcome"
FACTORY_FORWARD_WITNESS = "factory_forward_witness"
FACTORY_RETIREMENT_READING = "factory_retirement_reading"   # what a nightly receipt showed of each passed slot's retirement checks (#1163)
FACTORY_PRESCREEN = "factory_prescreen_outcome"
FACTORY_PRESCREEN_REGISTERED = "factory_prescreen_registered"
FACTORY_KINDS = (FACTORY_DECLARED, FACTORY_RESULT, FACTORY_ABANDONED, FACTORY_FORWARD, FACTORY_FORWARD_WITNESS,
                 FACTORY_PRESCREEN, FACTORY_PRESCREEN_REGISTERED, FACTORY_RETIREMENT_READING)
PRESCREEN_MAX_LOOKS = 10      # registrations one older-data store takes, ever; also the k its alpha is split over
PRESCREEN_ALPHA = 0.05        # across the store's looks: PRESCREEN_ALPHA / PRESCREEN_MAX_LOOKS per look
PRESCREEN_MIN_FIRES = 40      # below this the bootstrap bound passes noise two to three times too often (measured)
PRESCREEN_EVIDENCE = "screen on previously exposed older data; not independent evidence"
FACTORY_VERDICT_SCHEMA = "panel-factory-verdict/2"   # the export line gex-signals writes; the only contract between the two
FACTORY_VERDICT_FIELDS = (
    "schema", "slot_trial_id", "family", "registered_at", "row_hash", "source", "rule", "verdict", "n", "mean_net",
    "lower_bound", "alpha_per_test", "resolved_fires", "sessions", "looked_at", "through_day", "look_sha256", "chain",
    "exported_at",
)
FACTORY_SLOT_FAMILY = "panel-factory"
FACTORY_SLOT_ALPHA = 0.05 / 10    # the slot family's alpha over its ten slots, fixed at registration
# What a live verdict IS. Two imports that agree on all of these are the same verdict, whatever file or time carried them.
FACTORY_FORWARD_SUBSTANCE = ("result_sha256", "look_sha256", "slot", "rule", "verdict", "n", "mean_net", "lower_bound",
                             "alpha_per_test", "resolved_fires", "sessions", "looked_at", "through_day")
FACTORY_VERDICTS = {"PASS": "pass", "FAIL": "fail", "UNDERPOWERED": "underpowered"}
FACTORY_MIN_N = 100   # resolved fires a slot's one look needs (panel-factory registration)
FACTORY_SPENDING = "none: ranking runs claim no discovery; the evidence is forward live recording"
REPO = Path(__file__).resolve().parent.parent
MAX_Q = 0.10
PERMS_CAP = 20000
# The minimum attainable permutation p must sit this many times below the
# smallest threshold a run can need (Holm's first step, alpha_k / m).
PERMS_MARGIN = 10.0
STATUSES = ("tested", "untestable", SELF_LAG)
HOLDOUT_OUTCOMES = ("survived", "failed", "not_selected")
FORWARD_OUTCOMES = ("pass", "fail", "inconclusive")
SCORED_FORWARD = {"pass": True, "fail": False}  # inconclusive: no score update
FORWARD_OUTCOME_FIELDS = (
    "trial_id",  # the ledger trial (digest([run_id, family, feature]))
    "candidate_sha256",  # the frozen candidate the forward log followed
    "outcome",  # final verdict after the stop rule: pass | fail | inconclusive
    "n",  # forward observations evaluated
    "evaluated_through",  # tz-aware ISO timestamp of the last forward outcome
    "prereg_sha256",  # the forward log's pre-registration hash
)
EXTENSION_FIELDS = {
    "kind",
    "seq",
    "prev_sha256",
    "prior_catalog_sha256",
    "catalog",
    "catalog_sha256",
    "approved_by",
    "approval_ref",
    "promotion_allowed",
    "recorded_at",
}
CATALOG_SCHEMA_FIELDS = {"families", "features", "classes", "self_lag"}
# Feature class of a real-panel series: its publication source (research_real_panel).
SOURCE_CLASSES = {
    "FRB_H15": "rates",
    "FRED_H15_SPREAD": "curve",
    "ICE_BOFA": "credit",
    "CBOE_VIX": "volatility",
    "FRB_H10": "fx",
    "FRB_H41": "liquidity",
    "NYFED_RRP": "liquidity",
    "FREDDIE_PMMS": "housing",
    "AAII": "sentiment",
}


class PermutationBudgetError(ValueError):
    """The permutation cap cannot resolve the smallest threshold a run can need."""


def min_attainable_p(perms: int) -> float:
    """Smallest value of a ``(1 + extreme) / (perms + 1)`` permutation p-value."""
    if int(perms) != perms or perms < 1:
        raise ValueError("perms must be a positive integer")
    return 1.0 / (int(perms) + 1)


def perms_for_threshold(
    threshold: float,
    *,
    margin: float = PERMS_MARGIN,
    floor: int = 0,
    cap: int = PERMS_CAP,
) -> int:
    """Fewest permutations whose minimum attainable p is <= ``threshold / margin``.

    At least ``floor`` (but never above ``cap`` because of it). Raises
    :class:`PermutationBudgetError` when the count needed exceeds ``cap``.
    """
    if not (math.isfinite(threshold) and 0 < threshold < 1):
        raise ValueError("threshold must be in (0, 1)")
    if not (math.isfinite(margin) and margin >= 1):
        raise ValueError("margin must be >= 1")
    target = threshold / margin
    needed = max(1, math.ceil(1 / target) - 1)
    while min_attainable_p(needed) > target:  # guard float rounding
        needed += 1
    if needed > cap:
        raise PermutationBudgetError(
            f"threshold {threshold:.3g} needs a minimum attainable p <= {target:.3g} "
            f"({margin:g}x margin), i.e. >= {needed} permutations, above the cap "
            f"{cap}: declare fewer trials or raise the cap"
        )
    return max(needed, min(floor, cap))


def first_step_threshold(record: dict) -> float:
    """Holm's first (smallest) threshold in a run: ``alpha_k / m``.

    The holdout's Bonferroni threshold ``alpha / selections`` is no smaller
    whenever the protocol's holdout alpha >= ``alpha_k`` (the 0.05 default
    always is, since ``alpha_k <= q / 2 <= 0.05``).
    """
    return record["alpha"] / max(1, record["trial_count"])


def run_alpha(k: int, q: float) -> float:
    """The alpha issued to the k-th run (1-based) out of the global level q."""
    if k < 1:
        raise ValueError("runs are counted from 1")
    return q / (k * (k + 1))


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def canonical(record: dict) -> bytes:
    return json.dumps(
        record, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode("utf-8")


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def trial_id(run_id: str, family: str, feature: str) -> str:
    """Same id the contract's ``discover`` gives the trial."""
    return digest([run_id, family, feature])


def scientific_identity(family: str, feature: str) -> dict:
    """Feature x target x horizon, independent of class labels, scan and direction.

    The same shape as ``research_forward_log.scientific_identity`` (S10): target
    series, label kind, horizon in sessions, feature series and transform
    suffix, so ledger and forward-log keys agree.
    """
    parts = family.rsplit("|", 2)
    if len(parts) != 3 or not parts[2].startswith("fwd") or not parts[2][3:].isdigit():
        raise ValueError(f"unknown family shape {family!r} (TARGET|label|fwdH)")
    target, label, fwd = parts
    # a feature without a transform suffix is its own series (S10 names always carry one)
    series, suffix = feature.rsplit("|", 1) if "|" in feature else (feature, "")
    return {
        "target": target,
        "label": label,
        "horizon_sessions": int(fwd[3:]),
        "feature_series": series,
        "feature_suffix": suffix,
    }


@lru_cache(maxsize=65536)
def identity(family: str, feature: str) -> str:
    """The registry key: sha256 of :func:`scientific_identity` (S10's identity_sha256)."""
    return digest(scientific_identity(family, feature))


def catalog_from_dict(payload: dict) -> Catalog:
    """Reconstitute a frozen Catalog instance from a dict payload with strict schema validation."""
    if not isinstance(payload, dict):
        raise ValueError("catalog payload must be a dict")
    if set(payload.keys()) != CATALOG_SCHEMA_FIELDS:
        raise ValueError(
            f"catalog payload keys must be exactly {sorted(CATALOG_SCHEMA_FIELDS)}; got {sorted(payload.keys())}"
        )
    families = payload["families"]
    features = payload["features"]
    classes = payload["classes"]
    self_lag = payload["self_lag"]
    if not isinstance(families, (list, tuple)) or not all(isinstance(x, str) and x for x in families):
        raise ValueError("families must be a list/tuple of non-empty strings")
    if not isinstance(features, (list, tuple)) or not all(isinstance(x, str) and x for x in features):
        raise ValueError("features must be a list/tuple of non-empty strings")
    if not isinstance(classes, (list, tuple)):
        raise ValueError("classes must be a list/tuple of (feature, class) pairs")
    norm_classes = []
    for pair in classes:
        if not isinstance(pair, (list, tuple)) or len(pair) != 2 or not all(isinstance(x, str) and x for x in pair):
            raise ValueError("each class entry must be a 2-tuple of non-empty strings")
        norm_classes.append((pair[0], pair[1]))
    if not isinstance(self_lag, (list, tuple)):
        raise ValueError("self_lag must be a list/tuple of (family, feature) pairs")
    norm_self_lag = []
    for pair in self_lag:
        if not isinstance(pair, (list, tuple)) or len(pair) != 2 or not all(isinstance(x, str) and x for x in pair):
            raise ValueError("each self_lag entry must be a 2-tuple of non-empty strings")
        norm_self_lag.append((pair[0], pair[1]))
    cat = Catalog(
        families=tuple(families),
        features=tuple(features),
        classes=tuple(norm_classes),
        self_lag=tuple(norm_self_lag),
    )
    cat.validate()
    return cat


def validate_catalog_extension(prior: Catalog, new_cat: Catalog) -> None:
    """Validate that new_cat is a strict, valid add-only extension of prior.

    Enforces:
    1. Exact prefix preservation for families, features, classes, and self_lag.
    2. At least one new family or feature (no-ops rejected).
    3. New self_lag pairs only reference at least one newly introduced family or feature.
    4. Newly introduced pairs cannot collide with prior scientific identities or each other.
    """
    prior.validate()
    new_cat.validate()

    if (
        new_cat.families[: len(prior.families)] != prior.families
        or new_cat.features[: len(prior.features)] != prior.features
        or new_cat.classes[: len(prior.classes)] != prior.classes
        or new_cat.self_lag[: len(prior.self_lag)] != prior.self_lag
    ):
        raise ValueError(
            "catalog extension must preserve prior families, features, classes, and self_lag as exact prefixes"
        )

    if len(new_cat.families) == len(prior.families) and len(new_cat.features) == len(prior.features):
        raise ValueError("catalog extension must add at least one new family or feature")

    new_families_set = set(new_cat.families[len(prior.families) :])
    new_features_set = set(new_cat.features[len(prior.features) :])
    for pair in new_cat.self_lag[len(prior.self_lag) :]:
        if pair[0] not in new_families_set and pair[1] not in new_features_set:
            raise ValueError(
                f"new self_lag pair {pair} only references existing families and features; "
                "cannot reclassify existing catalog entries"
            )

    prior_pairs = {(fam, feat) for fam in prior.families for feat in prior.features}
    prior_identities = {identity(fam, feat) for fam, feat in prior_pairs}

    new_identities: dict[str, tuple[str, str]] = {}
    for fam in new_cat.families:
        for feat in new_cat.features:
            if (fam, feat) not in prior_pairs:
                sci_id = identity(fam, feat)
                if sci_id in prior_identities:
                    raise ValueError(
                        f"newly introduced pair {(fam, feat)} aliases existing scientific identity"
                    )
                if sci_id in new_identities:
                    raise ValueError(
                        f"newly introduced pair {(fam, feat)} collides with new pair {new_identities[sci_id]}"
                    )
                new_identities[sci_id] = (fam, feat)


def validate_extension_record(
    record: dict,
    current_catalog: Catalog | None,
    current_catalog_sha: str | None,
    has_open_allocation: bool,
    *,
    is_appended_line: bool = True,
) -> tuple[Catalog, str]:
    """Shared semantic validation for catalog_extension records across _append and verify_chain."""
    if current_catalog is None or current_catalog_sha is None:
        raise ValueError("cannot extend catalog: ledger genesis has no catalog")
    if has_open_allocation:
        raise ValueError("cannot extend catalog with open allocation")

    expected_fields = EXTENSION_FIELDS if is_appended_line else (EXTENSION_FIELDS - {"seq", "prev_sha256"})
    if set(record.keys()) != expected_fields:
        unexpected = set(record.keys()) - expected_fields
        missing = expected_fields - set(record.keys())
        raise ValueError(
            f"catalog_extension record keys invalid: unexpected={sorted(unexpected)}, missing={sorted(missing)}"
        )

    if record.get("kind") != "catalog_extension":
        raise ValueError(f"expected kind catalog_extension, got {record.get('kind')}")
    if record.get("promotion_allowed") is not False:
        raise ValueError("catalog_extension promotion_allowed must be False")

    for field in ("approved_by", "approval_ref"):
        val = record.get(field)
        if not isinstance(val, str) or not val.strip():
            raise ValueError(f"catalog_extension requires non-empty string for {field}")

    rec_at = record.get("recorded_at")
    if not isinstance(rec_at, str) or not rec_at.strip():
        raise ValueError("catalog_extension requires non-empty string for recorded_at")
    try:
        stamp(rec_at)
    except Exception as exc:
        raise ValueError(
            f"catalog_extension recorded_at must be valid timezone-aware ISO timestamp: {exc}"
        ) from exc

    if record.get("prior_catalog_sha256") != current_catalog_sha:
        raise ValueError(
            f"catalog_extension prior_catalog_sha256 {record.get('prior_catalog_sha256')} "
            f"does not match current catalog digest {current_catalog_sha}"
        )

    ext_cat = catalog_from_dict(record["catalog"])
    if ext_cat.sha256() != record.get("catalog_sha256"):
        raise ValueError(
            f"catalog_extension catalog_sha256 {record.get('catalog_sha256')} "
            f"does not match payload hash {ext_cat.sha256()}"
        )

    validate_catalog_extension(current_catalog, ext_cat)
    return ext_cat, ext_cat.sha256()


# --- catalog ------------------------------------------------------------------------


@dataclass(frozen=True)
class Catalog:
    """The declared universe the allocator may draw trials from.

    ``families`` are contract target families (``TARGET|label|fwdH``: target x
    horizon). ``classes`` maps every feature to its feature class. A
    (family, feature) pair in ``self_lag`` belongs to the ``SELF_LAG`` class
    for that family, whatever the feature's class is elsewhere.
    """

    families: tuple[str, ...]
    features: tuple[str, ...]
    classes: tuple[tuple[str, str], ...]
    self_lag: tuple[tuple[str, str], ...] = ()

    def validate(self) -> None:
        mapping = dict(self.classes)
        if (
            not self.families
            or not self.features
            or len(set(self.families)) != len(self.families)
            or len(set(self.features)) != len(self.features)
            or len(mapping) != len(self.classes)
            or set(mapping) != set(self.features)
        ):
            raise ValueError("catalog needs unique families/features and one class each")
        if any(
            not cls or cls == SELF_LAG_CLASS or KEY_SEPARATOR in cls
            for cls in mapping.values()
        ):
            raise ValueError("feature classes must be named and may not be SELF_LAG")
        if any(
            pair[0] not in self.families or pair[1] not in self.features
            for pair in self.self_lag
        ) or len(set(self.self_lag)) != len(self.self_lag):
            raise ValueError("self_lag pairs must name catalog families and features")
        for family in self.families:
            scientific_identity(family, self.features[0])  # refuses a bad family shape

    def sha256(self) -> str:
        return digest(asdict(self))

    def feature_class(self, family: str, feature: str) -> str:
        if (family, feature) in set(self.self_lag):
            return SELF_LAG_CLASS
        return dict(self.classes)[feature]

    def family_key(self, family: str, feature: str) -> str:
        return f"{self.feature_class(family, feature)}{KEY_SEPARATOR}{family}"

    def arms(self) -> dict[str, dict]:
        """Every family key with its feature pool and whether it may ever be allocated."""
        out: dict[str, dict] = {}
        for family in self.families:
            for feature in self.features:
                key = self.family_key(family, feature)
                arm = out.setdefault(
                    key,
                    {
                        "family": family,
                        "feature_class": key.split(KEY_SEPARATOR, 1)[0],
                        "pool": [],
                        "excluded": [],
                    },
                )
                (arm["excluded"] if excluded(feature) else arm["pool"]).append(feature)
        for arm in out.values():
            if arm["feature_class"] == SELF_LAG_CLASS:
                arm["never"] = "self_lag: a target or its declared near-copy"
            elif not arm["pool"]:
                arm["never"] = "no allocatable features (excluded telemetry only)"
        return dict(sorted(out.items()))


def catalog_from_specs(features, targets, horizons) -> Catalog:
    """A catalog over a real-panel universe (no DB): class = publication source.

    Feature and family names and the ``self_lag`` pairs are derived exactly as
    ``analysis.research_real_panel.LatestVintagePanel`` derives them.
    """
    from analysis.research_real_panel import FEATURE_SUFFIXES, self_lag_pairs

    names, classes = [], []
    for spec in features:
        for suffix in FEATURE_SUFFIXES:
            name = f"{spec.series_id}|{suffix}"
            names.append(name)
            classes.append((name, SOURCE_CLASSES[spec.source]))
    families = tuple(f"{t.series_id}|{t.label}|fwd{h}" for t in targets for h in horizons)
    catalog = Catalog(
        families=families,
        features=tuple(names),
        classes=tuple(classes),
        self_lag=self_lag_pairs(families, tuple(names)),
    )
    catalog.validate()
    return catalog


# --- ledger -------------------------------------------------------------------------


class Anchor:
    """External append-only, hash-chained anchor of one ledger's (seq, head).

    One canonical JSON record per line: ``seq``, ``prev_sha256``, the pinned
    ``ledger_id`` and the ledger's ``ledger_seq`` / ``ledger_head_sha256``
    after each append. The first record pins the ledger id for good.
    """

    def __init__(self, path: str | Path) -> None:
        self.path = Path(path)

    def lines(self) -> list[bytes]:
        if not self.path.exists():
            return []
        data = self.path.read_bytes()
        if not data:
            return []
        if not data.endswith(b"\n"):
            raise ValueError("anchor file is truncated (no trailing newline)")
        return data[:-1].split(b"\n")

    def records(self) -> list[dict]:
        records, previous = [], None
        for seq, line in enumerate(self.lines()):
            record = json.loads(line)
            if canonical(record) != line:
                raise ValueError(f"anchor record {seq}: not canonical JSON")
            if record.get("seq") != seq or record.get("prev_sha256") != previous:
                raise ValueError(f"anchor record {seq}: hash chain broken")
            if records and record.get("ledger_id") != records[0]["ledger_id"]:
                raise ValueError(f"anchor record {seq}: a second ledger id")
            records.append(record)
            previous = sha256_bytes(line)
        return records

    def append(self, ledger_id: str, ledger_seq: int, ledger_head: str) -> None:
        lines = self.lines()
        self.records()  # refuses a broken anchor
        record = {
            "kind": "anchor",
            "seq": len(lines),
            "prev_sha256": sha256_bytes(lines[-1]) if lines else None,
            "ledger_id": ledger_id,
            "ledger_seq": ledger_seq,
            "ledger_head_sha256": ledger_head,
        }
        with self.path.open("ab") as stream:
            stream.write(canonical(record) + b"\n")


class Ledger:
    """Append-only, hash-chained JSONL ledger (one canonical JSON record per line).

    Every record carries ``seq`` and ``prev_sha256`` (the sha256 of the
    previous line's bytes; ``None`` for the genesis record). The chain alone
    detects an edited, reordered or inserted *interior* record, but not a
    file truncated at a line boundary, an edit of the last record or a fresh
    file restarting the run counter. A file ledger is therefore opened only
    together with its :class:`Anchor`, which must match it line for line (see
    the module docstring). Both files are byte-checked before every append.
    ``path=None`` keeps a ledger in memory, without an anchor (simulations
    only; it cannot be written to disk).
    """

    def __init__(self, path: str | Path, *, anchor: str | Path) -> None:
        if path is None or anchor is None:
            raise ValueError("a file ledger is opened only with its anchor")
        self.path = Path(path)
        self.anchor = Anchor(anchor)
        self._init(self._read_lines())
        self._check_anchor()

    def _init(self, lines: list[bytes]) -> None:
        self._lines: list[bytes] = list(lines)
        self._records: list[dict] = verify_chain(self._lines)

    # --- construction ---------------------------------------------------------------

    @classmethod
    def create(
        cls,
        path: str | Path | None,
        *,
        catalog: Catalog,
        anchor: str | Path | None = None,
        ledger_id: str = CANONICAL_LEDGER_ID,
        q: float = MAX_Q,
        recorded_at: str | None = None,
    ) -> Ledger:
        if not ledger_id or not 0 < q <= MAX_Q:
            raise ValueError(f"ledger needs an id and 0 < q <= {MAX_Q}")
        if (path is None) != (anchor is None):
            raise ValueError("a file ledger needs an anchor; an in-memory one has none")
        catalog.validate()
        if anchor is not None:
            pinned = Anchor(anchor).records()
            if pinned:
                if pinned[0]["ledger_id"] != ledger_id:
                    raise ValueError(
                        f"the anchor pins ledger {pinned[0]['ledger_id']!r}, not {ledger_id!r}"
                    )
                raise ValueError(
                    f"ledger {ledger_id!r} already has an anchor: a new genesis would "
                    "reset its run counter"
                )
        genesis = {
            "kind": "genesis",
            "seq": 0,
            "prev_sha256": None,
            "ledger_version": LEDGER_VERSION,
            "ledger_id": ledger_id,
            "q": q,
            "spending": SPENDING,
            "within_run": WITHIN_RUN,
            "window_rule": WINDOW_RULE,
            "catalog": asdict(catalog),
            "catalog_sha256": catalog.sha256(),
            "storage": "memory" if path is None else "file+anchor",
            "promotion_allowed": False,
            "recorded_at": recorded_at or now_iso(),
        }
        line = canonical(genesis)
        ledger = cls.__new__(cls)
        ledger.path = None if path is None else Path(path)
        ledger.anchor = None if anchor is None else Anchor(anchor)
        if path is not None:
            with Path(path).open("xb") as stream:  # a new ledger never overwrites one
                stream.write(line + b"\n")
            ledger.anchor.append(ledger_id, 0, sha256_bytes(line))
        ledger._init([line])
        return ledger

    @classmethod
    def create_factory(
        cls,
        path: str | Path | None,
        *,
        ledger_id: str,
        anchor: str | Path | None = None,
        recorded_at: str | None = None,
    ) -> Ledger:
        """Genesis of a module factory ledger: no catalog, no alpha spending, factory records only."""
        if not ledger_id or ledger_id == CANONICAL_LEDGER_ID:
            raise ValueError("a factory ledger needs its own id, never the hypothesis loop's")
        if (path is None) != (anchor is None):
            raise ValueError("a file ledger needs an anchor; an in-memory one has none")
        if anchor is not None and Anchor(anchor).records():
            raise ValueError(f"ledger {ledger_id!r} already has an anchor: a new genesis would reset it")
        genesis = {
            "kind": "genesis",
            "seq": 0,
            "prev_sha256": None,
            "ledger_version": LEDGER_VERSION,
            "ledger_id": ledger_id,
            "program": FACTORY_PROGRAM,
            "q": MAX_Q,
            "spending": FACTORY_SPENDING,
            "within_run": "max_t",
            "storage": "memory" if path is None else "file+anchor",
            "promotion_allowed": False,
            "recorded_at": recorded_at or now_iso(),
        }
        line = canonical(genesis)
        ledger = cls.__new__(cls)
        ledger.path = None if path is None else Path(path)
        ledger.anchor = None if anchor is None else Anchor(anchor)
        if path is not None:
            with Path(path).open("xb") as stream:
                stream.write(line + b"\n")
            ledger.anchor.append(ledger_id, 0, sha256_bytes(line))
        ledger._init([line])
        return ledger

    @property
    def is_factory(self) -> bool:
        return self.genesis.get("program") == FACTORY_PROGRAM

    def _read_lines(self) -> list[bytes]:
        data = self.path.read_bytes()
        if not data.endswith(b"\n"):
            raise ValueError("ledger file is truncated (no trailing newline)")
        return data[:-1].split(b"\n")

    def _check_anchor(self) -> None:
        anchored = self.anchor.records()
        if not anchored:
            raise ValueError("the anchor is empty: this ledger was never anchored")
        if anchored[0]["ledger_id"] != self.genesis["ledger_id"]:
            raise ValueError("the anchor pins a different ledger id")
        if [a["ledger_seq"] for a in anchored] != list(range(len(anchored))):
            raise ValueError("the anchor skips ledger records")
        if len(anchored) != len(self._lines):
            raise ValueError(
                f"ledger has {len(self._lines)} records but its anchor has "
                f"{len(anchored)}: truncated, extended or restarted"
            )
        for a in anchored:
            if a["ledger_head_sha256"] != sha256_bytes(self._lines[a["ledger_seq"]]):
                raise ValueError(f"ledger record {a['ledger_seq']} differs from its anchor")

    # --- chain ----------------------------------------------------------------------

    @property
    def records(self) -> tuple[dict, ...]:
        return tuple(json.loads(line) for line in self._lines)

    @property
    def head(self) -> str:
        return sha256_bytes(self._lines[-1])

    @property
    def genesis(self) -> dict:
        return self._records[0]

    @property
    def q(self) -> float:
        return self.genesis["q"]

    def _effective_catalog_record(self) -> dict:
        for line in reversed(self._lines):
            record = json.loads(line)
            if record.get("kind") in ("catalog_extension", "genesis") and "catalog" in record:
                return record
        return self.genesis

    @property
    def catalog_payload(self) -> dict:
        rec = self._effective_catalog_record()
        if "catalog" in rec:
            return json.loads(canonical(rec["catalog"]))
        raise ValueError("ledger has no catalog")

    @property
    def effective_catalog(self) -> Catalog:
        return catalog_from_dict(self.catalog_payload)

    @property
    def catalog_sha256(self) -> str:
        rec = self._effective_catalog_record()
        return rec.get("catalog_sha256", self.genesis.get("catalog_sha256", ""))

    def line_sha(self, seq: int) -> str:
        return sha256_bytes(self._lines[seq])

    def verify(self, full: bool = False) -> None:
        """Ledger and anchor files still match this ledger (``full``: re-walk the chain).

        The chain is verified on load, and ``_append`` only ever extends it
        canonically, so the per-append check is a byte comparison plus the
        anchor match.
        """
        if full:
            verify_chain(self._lines)
        if self.path is not None:
            if self.path.read_bytes() != self._file_bytes():
                raise ValueError("ledger file changed outside this ledger")
            self._check_anchor()

    def _file_bytes(self) -> bytes:
        return b"".join(line + b"\n" for line in self._lines)

    def _append(self, record: dict) -> tuple[dict, str]:
        self.verify()
        if record.get("promotion_allowed", False) is not False:
            raise ValueError("the ledger never allows promotion")
        kind = record.get("kind")
        if self.is_factory != (kind in FACTORY_KINDS):
            raise ValueError(
                f"a {'factory' if self.is_factory else 'S11'} ledger refuses {kind!r} records"
            )
        if kind == FACTORY_FORWARD:
            validate_factory_forward(record, factory_result_index(self), factory_forward_seen(self))
        elif kind == FACTORY_FORWARD_WITNESS:
            validate_factory_forward_witness(record, factory_forward_index(self), self.of_kind(FACTORY_FORWARD_WITNESS))
        elif kind == FACTORY_RETIREMENT_READING:
            validate_factory_retirement_reading(record, factory_forward_index(self), self.of_kind(FACTORY_RETIREMENT_READING))
        elif kind == FACTORY_PRESCREEN_REGISTERED:
            validate_factory_prescreen_registered(record, factory_result_index(self),
                                                  self.of_kind(FACTORY_PRESCREEN_REGISTERED))
        elif kind == FACTORY_PRESCREEN:
            validate_factory_prescreen(record, factory_result_index(self), factory_prescreen_registrations(self),
                                       self.of_kind(FACTORY_PRESCREEN), [self.line_sha(i) for i in range(len(self._lines))])
        elif kind in FACTORY_KINDS:
            validate_factory_record(record, factory_open_run(self))
        if kind == HYPOTHESIS_BATCH_KIND:
            validate_hypothesis_batch(record, self.q, hypothesis_batch_trials(self))
        if kind == "catalog_extension":
            has_open = self.open_allocation() is not None
            current_cat = self.effective_catalog if "catalog" in self.genesis else None
            current_sha = self.catalog_sha256 if "catalog" in self.genesis else None
            validate_extension_record(
                record, current_cat, current_sha, has_open, is_appended_line=False
            )
        elif "catalog" in self.genesis:
            if kind == "allocation":
                if self.open_allocation() is not None:
                    raise ValueError("the previous allocation is still open: record or abandon it")
                if record.get("catalog_sha256") != self.catalog_sha256:
                    raise ValueError(
                        f"allocation pins stale or invalid catalog_sha256 {record.get('catalog_sha256')}, "
                        f"expected {self.catalog_sha256}"
                    )
            elif kind in ("run_result", "abandoned"):
                open_alloc = self.open_allocation()
                if open_alloc is None or record.get("allocation_sha256") != open_alloc[1]:
                    raise ValueError(
                        f"{kind} references {record.get('allocation_sha256')}, but open allocation is "
                        f"{open_alloc[1] if open_alloc else None}"
                    )

        record = {**record, "seq": len(self._lines), "prev_sha256": self.head}
        record.setdefault("promotion_allowed", False)
        if record["promotion_allowed"] is not False:
            raise ValueError("the ledger never allows promotion")
        line = canonical(record)
        if self.path is not None:
            with self.path.open("ab") as stream:
                stream.write(line + b"\n")
            self.anchor.append(self.genesis["ledger_id"], record["seq"], sha256_bytes(line))
        self._lines.append(line)
        self._records.append(json.loads(line))
        return self._records[-1], sha256_bytes(line)

    # --- state ----------------------------------------------------------------------

    def of_kind(self, kind: str) -> list[dict]:
        return [r for r in self._records if r["kind"] == kind]

    def allocations(self) -> list[dict]:
        return self.of_kind("allocation")

    def open_allocation(self) -> tuple[dict, str] | None:
        """The last allocation if no result or abandonment has closed it."""
        allocations = self.allocations()
        if not allocations:
            return None
        last = allocations[-1]
        closed = {
            r["allocation_sha256"]
            for r in self._records
            if r["kind"] in ("run_result", "abandoned")
        }
        sha = self.line_sha(last["seq"])
        return None if sha in closed else (last, sha)

    def alpha_spent(self) -> float:
        return float(sum(a["alpha"] for a in self.allocations()))

    def touched_windows(self) -> dict[str, list[dict]]:
        """Label windows each trial identity has touched.

        Allocated = touched (``[start, end)``, abandoned runs included); a
        forward verdict touches ``[run end, evaluated_through]`` (closed).
        """
        out: dict[str, list[dict]] = {}
        for allocation in self.allocations():
            window = {
                "start": allocation["windows"]["start"],
                "end": allocation["windows"]["end"],
                "closed": False,
                "source": allocation["run_id"],
            }
            for t in allocation["trials"]:
                out.setdefault(identity(t["family"], t["feature"]), []).append(window)
        for verdict in self.of_kind("forward_outcome"):
            out.setdefault(verdict["identity_sha256"], []).append(
                {**verdict["forward_window"], "closed": True, "source": "forward"}
            )
        return out

    def trial_results(self) -> list[dict]:
        return [t for r in self.of_kind("run_result") for t in r["trials"]]

    def outcomes(self) -> dict[str, dict]:
        """Per family key and per (family key, feature): successes and failures."""
        families: dict[str, dict] = {}
        features: dict[tuple[str, str], dict] = {}

        def tally(key, feature, success):
            for bucket, k in ((families, key), (features, (key, feature))):
                entry = bucket.setdefault(k, {"successes": 0, "failures": 0})
                entry["successes" if success else "failures"] += 1

        by_id = {}
        for trial in self.trial_results():
            by_id[trial["trial_id"]] = trial
            tally(
                trial["family_key"],
                trial["feature"],
                trial["holdout_outcome"] == "survived",
            )
        for verdict in self.of_kind("forward_outcome"):
            if verdict["scored"] and verdict["outcome"] in SCORED_FORWARD:
                trial = by_id[verdict["trial_id"]]
                tally(trial["family_key"], trial["feature"], SCORED_FORWARD[verdict["outcome"]])
        return {"families": families, "features": features}


def verify_chain(lines: list[bytes]) -> list[dict]:
    if not lines:
        raise ValueError("empty ledger")
    records, previous = [], None
    current_catalog: Catalog | None = None
    current_catalog_sha: str | None = None
    open_allocation_sha: str | None = None
    hypotheses_seen: set[str] = set()
    factory = False
    open_factory: tuple[dict, str] | None = None
    factory_results: dict[str, dict] = {}
    factory_forward: set[tuple[str, str]] = set()
    factory_forward_lines: dict[str, dict] = {}
    factory_witnesses: list[dict] = []
    factory_readings: list[dict] = []
    factory_prescreens: list[dict] = []
    factory_registrations: dict[str, dict] = {}
    line_shas: list[str] = []

    for seq, line in enumerate(lines):
        record = json.loads(line)
        if canonical(record) != line:
            raise ValueError(f"record {seq}: not canonical JSON")
        if record.get("seq") != seq or record.get("prev_sha256") != previous:
            raise ValueError(f"record {seq}: hash chain broken")
        if (seq == 0) != (record.get("kind") == "genesis"):
            raise ValueError(f"record {seq}: genesis must be first and only first")
        if record.get("promotion_allowed") is not False:
            raise ValueError(f"record {seq}: promotion is never allowed")

        kind = record.get("kind")
        if seq and factory != (kind in FACTORY_KINDS):
            raise ValueError(f"record {seq}: {kind!r} does not belong on this ledger's program")
        if kind == FACTORY_FORWARD:   # closes no run and opens none: the open run, if any, stays open
            validate_factory_forward(record, factory_results, factory_forward)
            factory_forward.add((record["run_id"], record["trial_id"]))
            factory_forward_lines[sha256_bytes(line)] = record
        elif kind == FACTORY_FORWARD_WITNESS:
            validate_factory_forward_witness(record, factory_forward_lines, factory_witnesses)
            factory_witnesses.append(record)
        elif kind == FACTORY_RETIREMENT_READING:   # closes no run and opens none
            validate_factory_retirement_reading(record, factory_forward_lines, factory_readings)
            factory_readings.append(record)
        elif kind == FACTORY_PRESCREEN_REGISTERED:   # like a live verdict: the open run, if any, stays open
            validate_factory_prescreen_registered(record, factory_results, list(factory_registrations.values()))
            factory_registrations[sha256_bytes(line)] = record
        elif kind == FACTORY_PRESCREEN:
            validate_factory_prescreen(record, factory_results, factory_registrations, factory_prescreens, line_shas)
            factory_prescreens.append(record)
        elif kind in FACTORY_KINDS:
            validate_factory_record(record, open_factory)
            open_factory = (record, sha256_bytes(line)) if kind == FACTORY_DECLARED else None
            if kind == FACTORY_RESULT:
                factory_results[sha256_bytes(line)] = record
        if kind == "genesis":
            factory = record.get("program") == FACTORY_PROGRAM
            if "catalog" in record:
                current_catalog = catalog_from_dict(record["catalog"])
                current_catalog.validate()
                current_catalog_sha = record.get("catalog_sha256")
                if current_catalog.sha256() != current_catalog_sha:
                    raise ValueError(f"record {seq}: genesis catalog sha256 mismatch")
        elif kind == "allocation":
            if current_catalog_sha is not None:
                if open_allocation_sha is not None:
                    raise ValueError(
                        f"record {seq}: second allocation opened while allocation {open_allocation_sha} is still open"
                    )
                if record.get("catalog_sha256") != current_catalog_sha:
                    raise ValueError(
                        f"record {seq}: allocation catalog_sha256 {record.get('catalog_sha256')} "
                        f"does not match effective catalog {current_catalog_sha}"
                    )
            open_allocation_sha = sha256_bytes(line)
        elif kind in ("run_result", "abandoned"):
            if current_catalog_sha is not None:
                alloc_ref = record.get("allocation_sha256")
                if open_allocation_sha is None or alloc_ref != open_allocation_sha:
                    raise ValueError(
                        f"record {seq}: {kind} references {alloc_ref}, but open allocation is {open_allocation_sha}"
                    )
            open_allocation_sha = None
        elif kind == HYPOTHESIS_BATCH_KIND:
            ids = [t.get("hypothesis_id") for t in record.get("trials", [])]
            if len(set(ids)) != len(ids) or hypotheses_seen & set(ids):
                raise ValueError(f"record {seq}: a hypothesis is tested twice")
            hypotheses_seen.update(ids)
        elif kind == "catalog_extension":
            current_catalog, current_catalog_sha = validate_extension_record(
                record,
                current_catalog,
                current_catalog_sha,
                has_open_allocation=(open_allocation_sha is not None),
                is_appended_line=True,
            )

        records.append(record)
        previous = sha256_bytes(line)
        line_shas.append(previous)
    return records


# --- allocation ---------------------------------------------------------------------


@dataclass(frozen=True)
class Policy:
    """Thompson-sampling allocation over family arms with an exploration floor.

    ``prior`` is the Beta prior on every arm's yield (>= 1 keeps the densities
    bounded for the quadrature); ``grid`` is the quadrature resolution; ``seed``
    breaks exact ties and orders untested features.
    """

    budget: int
    floor: int = 1
    prior: tuple[float, float] = (1.0, 1.0)
    grid: int = 4096
    seed: int = 20260926

    def validate(self) -> None:
        if (
            self.budget < 1
            or self.floor < 1
            or self.grid < 256
            or len(self.prior) != 2
            or min(self.prior) < 1
        ):
            raise ValueError("invalid allocation policy")


@lru_cache(maxsize=65536)
def cached_stamp(value: str) -> datetime:
    return stamp(value)


def overlaps(window: tuple[str, str], touched: dict) -> bool:
    """Does the half-open ``window`` overlap a touched window (closed if flagged)?"""
    start, end = cached_stamp(window[0]), cached_stamp(window[1])
    t_start, t_end = cached_stamp(touched["start"]), cached_stamp(touched["end"])
    before_end = start <= t_end if touched.get("closed") else start < t_end
    return before_end and t_start < end


def validate_windows(windows: dict) -> dict:
    if set(windows) != {"start", "split", "end"}:
        raise ValueError("a run declares start, split and end")
    if not stamp(windows["start"]) < stamp(windows["split"]) < stamp(windows["end"]):
        raise ValueError("windows must satisfy start < split < end")
    return {k: windows[k] for k in ("start", "split", "end")}


def probability_best(posteriors: dict[str, tuple[float, float]], grid: int) -> dict:
    """Thompson sampling's allocation probability: P(arm has the highest yield).

    ``P(i best) = integral pdf_i(x) prod_{j != i} cdf_j(x) dx`` over Beta
    posteriors, by the midpoint rule on ``grid`` points, normalised to 1.
    """
    keys = sorted(posteriors)
    x = (np.arange(grid) + 0.5) / grid
    a = np.array([posteriors[k][0] for k in keys], dtype=float)[:, None]
    b = np.array([posteriors[k][1] for k in keys], dtype=float)[:, None]
    pdf = np.exp((a - 1) * np.log(x) + (b - 1) * np.log1p(-x) - betaln(a, b))
    log_cdf = np.log(np.clip(betainc(a, b, x), 1e-300, 1.0))
    others = np.exp(log_cdf.sum(axis=0) - log_cdf)
    mass = (pdf * others).sum(axis=1)
    return {k: float(v) for k, v in zip(keys, mass / mass.sum())}


def split_budget(
    shares: dict[str, float],
    capacity: dict[str, int],
    budget: int,
    floor: int,
    tiebreak: dict[str, str] | None = None,
) -> dict[str, int]:
    """Floor for every arm, then the pot by share (largest remainder), under caps.

    ``budget`` is a maximum. Each arm wants ``min(room, pot * share)`` extra
    trials; the part of the pot owned by an arm that is already at its pool
    size is left unspent instead of being pushed onto arms the posterior does
    not favour (exploration is the floor's job). Fewer trials in a run means a
    larger Holm level per trial. Exact remainder ties go to the arm with the
    smallest ``tiebreak`` value (default: its name).
    """
    tiebreak = tiebreak or {k: k for k in shares}
    keys = sorted(shares)
    counts = {k: min(floor, capacity[k]) for k in keys}
    if sum(counts.values()) > budget:
        raise ValueError(
            f"budget {budget} is below the exploration floor of {len(counts)} arms"
        )
    pot = budget - sum(counts.values())
    total_share = sum(shares.values())
    want = {
        k: min(capacity[k] - counts[k], pot * shares[k] / total_share if total_share else 0.0)
        for k in keys
    }
    extra = {k: math.floor(want[k]) for k in keys}
    left = math.floor(sum(want.values()) + 0.5) - sum(extra.values())
    for k in sorted(keys, key=lambda k: (-(want[k] - extra[k]), tiebreak[k]))[:left]:
        extra[k] += 1
    return {k: counts[k] + extra[k] for k in keys}


def extend_catalog(
    ledger: Ledger,
    catalog: Catalog,
    *,
    approved_by: str,
    approval_ref: str,
    recorded_at: str | None = None,
) -> dict:
    """Extend the ledger's catalog with new families or features.

    Requires non-empty evidence strings bound to the new catalog digest.
    Recorded approved_by and approval_ref are supplied audit evidence,
    not authenticated cryptographic authority; extension execution requires
    explicit owner authorization.
    Prior families, features, classes, and self_lag pairs must be preserved
    as exact prefixes.
    """
    ledger.verify()
    catalog.validate()
    if not isinstance(approved_by, str) or not approved_by.strip():
        raise ValueError("extend_catalog requires non-empty string for approved_by")
    if not isinstance(approval_ref, str) or not approval_ref.strip():
        raise ValueError("extend_catalog requires non-empty string for approval_ref")
    if ledger.open_allocation() is not None:
        raise ValueError("cannot extend catalog while an allocation is open: record or abandon it")
    if "catalog" not in ledger.genesis:
        raise ValueError("cannot extend catalog: ledger genesis has no catalog")

    record = {
        "kind": "catalog_extension",
        "prior_catalog_sha256": ledger.catalog_sha256,
        "catalog": json.loads(canonical(asdict(catalog))),
        "catalog_sha256": catalog.sha256(),
        "approved_by": approved_by.strip(),
        "approval_ref": approval_ref.strip(),
        "promotion_allowed": False,
        "recorded_at": now_iso() if recorded_at is None else recorded_at,
    }
    rec, sha = ledger._append(record)
    return {"record": json.loads(canonical(rec)), "sha256": sha}


def allocate(
    ledger: Ledger,
    catalog: Catalog,
    policy: Policy,
    *,
    run_id: str,
    windows: dict,
    recorded_at: str | None = None,
) -> dict:
    """Freeze the next run's declared trials, alpha and windows from the ledger alone.

    Returns ``{"record": ..., "sha256": ...}``; the sha256 is the allocation's
    ledger line hash, which the run's protocol must carry.
    """
    ledger.verify()
    catalog.validate()
    if catalog.sha256() != ledger.catalog_sha256:
        if not ledger.of_kind("catalog_extension"):
            raise ValueError("catalog differs from the one frozen at the ledger's genesis")
        raise ValueError("catalog differs from the effective catalog of the ledger")
    policy.validate()
    windows = validate_windows(windows)
    if ledger.open_allocation() is not None:
        raise ValueError("the previous allocation is still open: record or abandon it")
    if not run_id or any(a["run_id"] == run_id for a in ledger.allocations()):
        raise ValueError("run ids must be unique in the ledger")
    k = len(ledger.allocations()) + 1
    alpha = run_alpha(k, ledger.q)
    if ledger.alpha_spent() + alpha > ledger.q * (1 + 1e-12):
        raise ValueError("global alpha budget exhausted")
    touched = ledger.touched_windows()
    history = ledger.outcomes()
    window = (windows["start"], windows["end"])
    arms, fresh = {}, {}
    for key, arm in catalog.arms().items():
        stats = history["families"].get(key, {"successes": 0, "failures": 0})
        reason = arm.get("never")
        fresh[key] = [
            feature
            for feature in arm["pool"]
            if not any(
                overlaps(window, w)
                for w in touched.get(identity(arm["family"], feature), [])
            )
        ]
        if reason is None and not fresh[key]:
            reason = "no fresh window: every identity of this family touched it before"
        arms[key] = {
            "family": arm["family"],
            "feature_class": arm["feature_class"],
            "pool": len(fresh[key]) if reason is None else 0,
            "stale": len(arm["pool"]) - len(fresh[key]),
            "successes": stats["successes"],
            "failures": stats["failures"],
            "posterior": [
                policy.prior[0] + stats["successes"],
                policy.prior[1] + stats["failures"],
            ],
            "eligible": reason is None,
            **({"ineligible": reason} if reason else {}),
        }
    eligible = {k2: a for k2, a in arms.items() if a["eligible"]}
    if not eligible:
        raise ValueError("no eligible family for this window")
    shares = probability_best(
        {k2: tuple(a["posterior"]) for k2, a in eligible.items()}, policy.grid
    )
    counts = split_budget(
        shares,
        {k2: a["pool"] for k2, a in eligible.items()},
        policy.budget,
        policy.floor,
        {k2: digest([policy.seed, run_id, k2]) for k2 in eligible},
    )
    trials = []
    for key in sorted(eligible):
        arms[key]["p_best"] = shares[key]
        arms[key]["count"] = counts[key]
        ranked = sorted(
            fresh[key],
            key=lambda feature: (
                -history["features"].get((key, feature), {}).get("successes", 0),
                sum(history["features"].get((key, feature), {}).values()),
                sha256_bytes(f"{policy.seed}|{run_id}|{key}|{feature}".encode()),
            ),
        )
        family = arms[key]["family"]
        for feature in ranked[: counts[key]]:
            if catalog.feature_class(family, feature) == SELF_LAG_CLASS:
                raise AssertionError("self_lag trial allocated")  # unreachable by arms()
            trials.append(
                {
                    "trial_id": trial_id(run_id, family, feature),
                    "family": family,
                    "feature": feature,
                    "family_key": key,
                    "identity_sha256": identity(family, feature),
                }
            )
    m = len(trials)
    record = {
        "kind": "allocation",
        "run_id": run_id,
        "run_index": k,
        "alpha": alpha,
        "alpha_spent_after": ledger.alpha_spent() + alpha,
        "q": ledger.q,
        "spending": SPENDING,
        "within_run": WITHIN_RUN,
        "windows": windows,
        "policy": asdict(policy),
        "catalog_sha256": catalog.sha256(),
        "arms": arms,
        "trials": trials,
        "trial_count": m,
        # smallest perms whose resolution 1/(perms+1) reaches Holm's first step
        "min_perms_for_first_step": math.ceil(m / alpha),
        "recorded_at": recorded_at or now_iso(),
    }
    record, sha = ledger._append(record)
    # the catalog snapshot reflects the effective catalog at allocation time; handed on for the protocol
    return {"record": record, "sha256": sha, "catalog": ledger.catalog_payload}


def abandon(ledger: Ledger, reason: str, recorded_at: str | None = None) -> dict:
    """Close an open allocation without results: its alpha stays spent, its windows touched."""
    open_allocation = ledger.open_allocation()
    if open_allocation is None:
        raise ValueError("no open allocation")
    if not reason:
        raise ValueError("an abandonment needs a reason")
    record, sha = ledger._append(
        {
            "kind": "abandoned",
            "run_id": open_allocation[0]["run_id"],
            "allocation_sha256": open_allocation[1],
            "reason": reason,
            "recorded_at": recorded_at or now_iso(),
        }
    )
    return {"record": record, "sha256": sha}


def protocol_for_allocation(allocation: dict, **settings) -> Protocol:
    """The run's frozen protocol: the allocation's trials, alpha, windows and hash.

    ``settings`` carries the remaining protocol fields (origin, perms, seed,
    sampling, statistic, min_n, alpha, read_receipt, ...). Features are the
    whole catalog universe (every row carries them); families are those with
    at least one declared trial; ``self_lag`` is the catalog's, restricted to
    those families.
    """
    record = allocation["record"]
    catalog = allocation["catalog"]
    declared = {t["family"] for t in record["trials"]}
    families = tuple(f for f in catalog["families"] if f in declared)
    for key in ("run_id", "features", "families", "trials", "self_lag", "selection",
                "selection_alpha", "allocation_sha256", "start", "split", "end"):
        if key in settings:
            raise ValueError(f"{key} is fixed by the allocation")
    protocol = Protocol(
        run_id=record["run_id"],
        features=tuple(catalog["features"]),
        families=families,
        split=record["windows"]["split"],
        end=record["windows"]["end"],
        start=record["windows"]["start"],
        self_lag=tuple(
            tuple(pair) for pair in catalog["self_lag"] if pair[0] in declared
        ),
        trials=tuple((t["family"], t["feature"]) for t in record["trials"]),
        selection=LEDGER_SELECTION,
        selection_alpha=record["alpha"],
        allocation_sha256=allocation["sha256"],
        **settings,
    )
    protocol.validate()
    return protocol


def default_perms(
    allocation: dict,
    floor: int = 999,
    cap: int = PERMS_CAP,
    *,
    margin: float = PERMS_MARGIN,
) -> int:
    """Permutations whose minimum attainable p is ``margin`` x below Holm's first step.

    At least ``floor``. Raises :class:`PermutationBudgetError` when ``cap``
    cannot reach it: a derived count is never silently resolution-limited.
    """
    return perms_for_threshold(
        first_step_threshold(allocation["record"]), margin=margin, floor=floor, cap=cap
    )


# --- results ------------------------------------------------------------------------


def status_of(raw: str) -> str:
    if raw == "tested":
        return "tested"
    if raw == SELF_LAG:
        return SELF_LAG
    return "untestable"


def record_run(
    ledger: Ledger, frozen: dict, holdout_result: dict, recorded_at: str | None = None
) -> dict:
    """Append the run's results after checking them against the open allocation.

    ``frozen`` is the persisted discovery manifest (``discovery-frozen.json``),
    ``holdout_result`` the contract's ``evaluate_holdout`` output.
    """
    open_allocation = ledger.open_allocation()
    if open_allocation is None:
        raise ValueError("no open allocation to record against")
    allocation, allocation_sha = open_allocation
    payload = frozen["payload"]
    if digest(payload) != frozen["sha256"]:
        raise ValueError("frozen discovery manifest changed")
    if holdout_result.get("discovery_manifest") != frozen["sha256"]:
        raise ValueError("holdout result is not for this discovery manifest")
    protocol = protocol_from_payload(payload["protocol"])
    windows = allocation["windows"]
    if (
        protocol.run_id != allocation["run_id"]
        or protocol.selection != LEDGER_SELECTION
        or protocol.allocation_sha256 != allocation_sha
        or protocol.selection_alpha != allocation["alpha"]
        or (protocol.start, protocol.split, protocol.end)
        != (windows["start"], windows["split"], windows["end"])
    ):
        raise ValueError("manifest protocol does not match the open allocation")
    declared = {(t["family"], t["feature"]): t for t in allocation["trials"]}
    if set(protocol.trials) != set(declared) or len(protocol.trials) != len(declared):
        raise ValueError("manifest trials differ from the allocation")
    measured = {(t["family"], t["feature"]): t for t in payload["ledger"]}
    if set(measured) != set(declared) or len(payload["ledger"]) != len(declared):
        raise ValueError("discovery ledger differs from the declared trials")
    checks = {c["trial_id"]: c for c in holdout_result["holdout_checks"]}
    candidates = {
        (c["specification"]["family"], c["specification"]["feature"]): c["sha256"]
        for c in holdout_result["candidates"]
    }
    trials = []
    for pair, allocated in declared.items():
        trial = measured[pair]
        if trial["trial_id"] != allocated["trial_id"]:
            raise ValueError("trial id differs from the allocation")
        if status_of(trial["status"]) == SELF_LAG:
            raise ValueError("a self_lag trial reached a ledger run")
        check = checks.get(trial["trial_id"])
        if trial["selected"] != (check is not None):
            raise ValueError("holdout checks differ from the frozen selections")
        outcome = (
            "not_selected"
            if check is None
            else "survived" if check["retrospective_survivor"] else "failed"
        )
        trials.append(
            {
                **allocated,
                "status": status_of(trial["status"]),
                "raw_status": trial["status"],
                "n": trial["n"],
                "r": trial["r"],
                "p": trial["p"],
                "adjusted_p": trial["adjusted_p"],
                "selected": trial["selected"],
                "holdout_outcome": outcome,
                "holdout_p": None if check is None else check["p"],
                "holdout_adjusted_p": None if check is None else check["adjusted_p"],
                "candidate_sha256": candidates.get(pair) if outcome == "survived" else None,
            }
        )
    return _append_run_result(
        ledger,
        allocation,
        allocation_sha,
        trials,
        {
            "discovery_manifest_sha256": frozen["sha256"],
            "holdout_sha256": holdout_result["holdout_sha256"],
            "state": holdout_result["state"],
            "perms": protocol.perms,
            "min_attainable_p": min_attainable_p(protocol.perms),
            "first_step_threshold": allocation["alpha"] / max(1, len(trials)),
            "resolution_limited": 1 / (protocol.perms + 1)
            > allocation["alpha"] / max(1, len(trials)),
            "method": payload["method"],
        },
        recorded_at,
    )


def _append_run_result(ledger, allocation, allocation_sha, trials, extra, recorded_at):
    """Shared by :func:`record_run` and the simulations: trials must be the allocation's."""
    if {t["trial_id"] for t in trials} != {t["trial_id"] for t in allocation["trials"]}:
        raise ValueError("results must cover exactly the declared trials")
    for t in trials:
        if t["status"] not in STATUSES or t["holdout_outcome"] not in HOLDOUT_OUTCOMES:
            raise ValueError("unknown trial status or holdout outcome")
    order = {t["trial_id"]: i for i, t in enumerate(allocation["trials"])}
    trials = sorted(trials, key=lambda t: order[t["trial_id"]])
    record, sha = ledger._append(
        {
            "kind": "run_result",
            "run_id": allocation["run_id"],
            "run_index": allocation["run_index"],
            "allocation_sha256": allocation_sha,
            "alpha": allocation["alpha"],
            "trials": trials,
            "selected": sum(t["selected"] for t in trials),
            "survived": sum(t["holdout_outcome"] == "survived" for t in trials),
            **extra,
            "recorded_at": recorded_at or now_iso(),
        }
    )
    return {"record": record, "sha256": sha}


def ingest_forward_outcomes(
    ledger: Ledger, path: str | Path, recorded_at: str | None = None
) -> int:
    """Append final forward-log verdicts (S10 output) for holdout survivors.

    All lines are validated before any is appended. Each verdict touches its
    identity's forward window ``[end of the trial's run, evaluated_through]``;
    ``inconclusive`` updates no score, and a verdict whose window overlaps a
    window a later run declared for the same identity is recorded with
    ``scored: false``. Returns the count appended.
    """
    data = Path(path).read_bytes()
    source_sha = sha256_bytes(data)
    lines = [line for line in data.decode("utf-8").splitlines() if line.strip()]
    trials = {t["trial_id"]: t for t in ledger.trial_results()}
    run_end = {
        t["trial_id"]: a["windows"]["end"] for a in ledger.allocations() for t in a["trials"]
    }
    run_of = {
        t["trial_id"]: a["run_id"] for a in ledger.allocations() for t in a["trials"]
    }
    seen = {v["trial_id"] for v in ledger.of_kind("forward_outcome")} | {
        v["candidate_id"] for v in ledger.of_kind("forward_outcome")
    }
    touched = ledger.touched_windows()
    verdicts = []
    for number, line in enumerate(lines, 1):
        entry = json.loads(line)
        if set(entry) != set(FORWARD_OUTCOME_FIELDS):
            raise ValueError(f"line {number}: fields must be {FORWARD_OUTCOME_FIELDS}")
        trial = trials.get(entry["trial_id"])
        if trial is None or trial["holdout_outcome"] != "survived":
            raise ValueError(f"line {number}: not a ledger holdout survivor")
        if entry["candidate_sha256"] != trial["candidate_sha256"]:
            raise ValueError(f"line {number}: candidate hash differs from the ledger")
        if entry["outcome"] not in FORWARD_OUTCOMES:
            raise ValueError(f"line {number}: only final pass/fail/inconclusive verdicts")
        if not isinstance(entry["n"], int) or entry["n"] < 0:
            raise ValueError(f"line {number}: n must be a non-negative integer")
        if entry["outcome"] != "inconclusive" and entry["n"] < 1:
            raise ValueError(f"line {number}: a pass/fail verdict needs n >= 1")
        start = run_end[entry["trial_id"]]
        if stamp(entry["evaluated_through"]) < stamp(start):
            raise ValueError(f"line {number}: evaluated_through precedes the run's end")
        if not isinstance(entry["prereg_sha256"], str) or len(entry["prereg_sha256"]) != 64:
            raise ValueError(f"line {number}: prereg_sha256 must be a sha256")
        if entry["trial_id"] in seen or entry["candidate_sha256"] in seen:
            raise ValueError(f"line {number}: trial already has a forward verdict")
        seen.update((entry["trial_id"], entry["candidate_sha256"]))
        forward_window = {"start": start, "end": entry["evaluated_through"]}
        key = identity(trial["family"], trial["feature"])
        reused = [
            w["source"]
            for w in touched.get(key, [])
            if w["source"] != run_of[entry["trial_id"]]
            and overlaps((w["start"], w["end"]), {**forward_window, "closed": True})
        ]
        verdicts.append((entry, key, forward_window, reused))
    for entry, key, forward_window, reused in verdicts:
        ledger._append(
            {
                "kind": "forward_outcome",
                "source": "file",
                **entry,
                "candidate_id": entry["candidate_sha256"],
                "family": trials[entry["trial_id"]]["family"],
                "feature": trials[entry["trial_id"]]["feature"],
                "family_key": trials[entry["trial_id"]]["family_key"],
                "identity_sha256": key,
                "forward_window": forward_window,
                "scored": entry["outcome"] in SCORED_FORWARD and not reused,
                **(
                    {"unscored_reason": f"forward window re-used by {sorted(reused)}"}
                    if reused
                    else {}
                ),
                "source_sha256": source_sha,
                "recorded_at": recorded_at or now_iso(),
            }
        )
    return len(verdicts)


def ingest_forward_log(
    ledger: Ledger,
    log_dir: str | Path,
    *,
    external_anchors: str | Path | None = None,
    repo_root: str | Path | None = None,
    recorded_at: str | None = None,
) -> dict:
    """Ingest S10 verdicts straight from the ``hypothesis_forward_v1`` log.

    Before anything is read as evidence: the log's hash chain and its chained
    anchor file (and ``external_anchors``, an off-host copy, when given) must
    verify; the pre-registration file must hash to the pinned
    ``PREREG_SHA256``, as must the log header and every verdict; each verdict's
    ``log_head_sha256`` must equal its ``prev_sha256``; its identity must be the
    scientific identity of its family/feature with the stated sha256; and its
    admission record must carry the same identity and plan hash. Only anchored
    verdicts are taken (a crash between the log and anchor appends leaves an
    unanchored tail, which waits for the next run).

    Mapping: ``FORWARD_SUPPORTED_REVIEW_REQUIRED`` -> ``pass`` (a success),
    ``FORWARD_FAILED`` -> ``fail`` (a failure), ``FORWARD_INCONCLUSIVE_STOPPED``
    -> ``inconclusive`` (no score update). Every ingested verdict touches its
    identity's forward window ``[first decision (or the ledger run's end, if
    earlier), last label end]``, where the last label end is that of the last
    resolved decision. A verdict for a candidate that is not a ledger holdout
    survivor still touches the window (the data was used) but scores nothing,
    and so does one whose window a later ledger run already used. Re-ingesting
    the same log is idempotent. Returns counts and the verified log head.
    """
    from analysis import research_forward_log as rfl

    log = rfl.ForwardLog(Path(log_dir))
    if external_anchors is not None and not Path(external_anchors).is_file():
        raise ValueError("forward log refused: the external anchor copy is missing")
    check = log.verify_chain(Path(external_anchors) if external_anchors else None)
    if not check["ok"]:
        raise ValueError(f"forward log refused: {check['detail']}")
    if rfl.prereg_file_sha256(Path(repo_root) if repo_root else REPO) != rfl.PREREG_SHA256:
        raise ValueError("the pre-registration file does not hash to the pinned sha256")
    lines = [line for line in log.path.read_bytes().split(b"\n") if line]
    records = [json.loads(line) for line in lines]
    if records and records[0].get("prereg_sha256") != rfl.PREREG_SHA256:
        raise ValueError("forward log header names another pre-registration")
    states = {rfl.SUPPORTED: "pass", rfl.FAILED: "fail", rfl.INCONCLUSIVE: "inconclusive"}
    admissions = {r["candidate_id"]: r for r in records if r.get("kind") == "admission"}
    previous = ledger.of_kind("forward_outcome")
    ingested = {v.get("verdict_sha256") for v in previous}
    seen = {v["candidate_id"] for v in previous}
    survivors = {
        t["candidate_sha256"]: t
        for t in ledger.trial_results()
        if t["holdout_outcome"] == "survived"
    }
    run_end = {t["trial_id"]: a["windows"]["end"] for a in ledger.allocations() for t in a["trials"]}
    run_of = {t["trial_id"]: a["run_id"] for a in ledger.allocations() for t in a["trials"]}
    touched = ledger.touched_windows()
    new, unanchored = [], 0
    for index, (line, record) in enumerate(zip(lines, records)):
        if record.get("kind") != "verdict":
            continue
        verdict_sha = sha256_bytes(line)
        if verdict_sha in ingested:
            continue
        if index >= check["anchored_records"]:
            unanchored += 1
            continue
        cid = record["candidate_id"]
        where = f"verdict for candidate {cid[:12]}"
        if record.get("log_head_sha256") != record.get("prev_sha256"):
            raise ValueError(f"{where}: log_head_sha256 is not its prev_sha256")
        if record.get("prereg_sha256") != rfl.PREREG_SHA256:
            raise ValueError(f"{where}: names another pre-registration")
        family, feature = record["family"], record["feature"]
        expected = scientific_identity(family, feature)
        if (
            record.get("identity") != expected
            or rfl.scientific_identity(family, feature) != expected
            or record.get("identity_sha256") != identity(family, feature)
        ):
            raise ValueError(f"{where}: identity differs from its family/feature")
        admission = admissions.get(cid)
        if (
            admission is None
            or admission.get("identity_sha256") != record["identity_sha256"]
            or admission.get("plan_sha256") != record.get("plan_sha256")
            or digest(admission["plan"]) != record.get("plan_sha256")
        ):
            raise ValueError(f"{where}: no matching admission")
        if record.get("state") not in states:
            raise ValueError(f"{where}: unknown verdict state {record.get('state')!r}")
        if cid in seen:
            raise ValueError(f"{where}: already has a forward verdict in the ledger")
        seen.add(cid)
        plan, windows = admission["plan"], record["windows"]
        resolved = int(record["decisions_resolved"])
        ends = [windows["first_decision_at"]]
        if windows.get("pairs_last_label_end"):
            ends.append(windows["pairs_last_label_end"])
        if resolved:
            ends.append(rfl.label_end(plan, resolved - 1).isoformat())
        start = windows["first_decision_at"]
        trial = survivors.get(cid)
        if trial is not None:
            if trial["identity_sha256"] != record["identity_sha256"]:
                raise ValueError(f"{where}: identity differs from the ledger trial")
            start = min(start, run_end[trial["trial_id"]], key=stamp)
        forward_window = {"start": start, "end": max(ends, key=stamp)}
        own_run = run_of.get(trial["trial_id"]) if trial else None
        reused = sorted(
            w["source"]
            for w in touched.get(record["identity_sha256"], [])
            if w["source"] != own_run
            and overlaps((w["start"], w["end"]), {**forward_window, "closed": True})
        )
        outcome = states[record["state"]]
        reason = (
            "candidate is not a ledger holdout survivor"
            if trial is None
            else f"forward window re-used by {reused}" if reused else None
        )
        entry = {
            "kind": "forward_outcome",
            "source": FORWARD_LOG_SOURCE,
            "candidate_id": cid,
            "trial_id": None if trial is None else trial["trial_id"],
            "family": family,
            "feature": feature,
            "family_key": None if trial is None else trial["family_key"],
            "identity_sha256": record["identity_sha256"],
            "direction": record.get("direction"),
            "state": record["state"],
            "outcome": outcome,
            "n": record.get("n"),
            "alpha": record.get("alpha"),
            "family_size": record.get("family_size"),
            "forward_window": forward_window,
            "prereg_sha256": record["prereg_sha256"],
            "plan_sha256": record["plan_sha256"],
            "log_head_sha256": record["log_head_sha256"],
            "verdict_sha256": verdict_sha,
            "source_log_head_sha256": check["head_sha256"],
            "scored": reason is None and outcome in SCORED_FORWARD,
            **({"unscored_reason": reason} if reason else {}),
            "recorded_at": recorded_at or now_iso(),
        }
        new.append(entry)
        touched.setdefault(record["identity_sha256"], []).append(
            {**forward_window, "closed": True, "source": "forward"}
        )
    for entry in new:
        ledger._append(entry)
    return {
        "ingested": len(new),
        "scored": sum(e["scored"] for e in new),
        "by_outcome": {o: sum(e["outcome"] == o for e in new) for o in FORWARD_OUTCOMES},
        "unanchored_skipped": unanchored,
        "log_head_sha256": check["head_sha256"],
    }


# --- overfitting gate (W2-3) --------------------------------------------------------

OVERFIT_GATE_KIND = "overfit_gate"
OVERFIT_GATE_RESULTS = ("pass", "provisional", "fail", "refused")
# The pre-registration the gate runs under; its digest is pinned below and
# written into every gate record. Changing a value is a new gate version.
OVERFIT_GATE_PREREG = {
    "version": "s11-overfit-gate-v2",
    "pbo": "CSCV (Bailey et al. 2017), S=16, per-period Sharpe; pass iff PBO < 0.5",
    "max_sharpe": (
        "largest per-trial t statistic under a joint circular block bootstrap of the centred "
        "trial returns (White 2000), B=4999, seed 20261230, block = max autocorrelation_block "
        "of the mean trial and every column, each recorded with its cap; every declared trial "
        "without a column adds Phi(-t/s) to p (union bound); pass iff 1 - p > 0.95 for every "
        "candidate trial; rule max-sharpe/1; provisional, not pass, where MIN_BLOCKS caps a "
        "series' block beyond what the declared overlap explains"
    ),
    "dsr": "Bailey & Lopez de Prado (2014) via alpha_research.validation.gauntlet; reported only",
    "cpcv": "N=10 groups, k=2 test groups (45 splits, 9 paths), purge + embargo; reported",
    "embargo": "max(ceil(0.01 T), autocorrelation_block(mean trial return) - 1) rows",
    "matrix": "columns = exactly the tested trials of every recorded S11 run",
    "n_trials": "every trial declared by every S11 allocation (abandoned, untestable included)",
    "stale": "a gate is void once the ledger declares a trial after it",
}
OVERFIT_GATE_PREREG_SHA256 = "b1a07fe3c381fdd83b41df1c94ecfceb80dcf29dc0c290769300f7e03012afb0"


class OverfitGateRefused(ValueError):
    """No passing, current overfitting gate for these trials."""


def overfit_gate_prereg_sha256() -> str:
    """The gate's pre-registration digest; refuses a pre-registration edited in place."""
    sha = digest(OVERFIT_GATE_PREREG)
    if sha != OVERFIT_GATE_PREREG_SHA256:
        raise ValueError("OVERFIT_GATE_PREREG changed without a new pinned sha256")
    return sha


def declared_trial_count(ledger: Ledger) -> int:
    """Every trial the ledger ever declared (abandoned and untestable included).

    S11 allocations plus every scored hypothesis trial of every
    ``hypothesis_batch``: the luck test counts all of them.
    """
    return int(
        sum(a["trial_count"] for a in ledger.allocations())
        + sum(b["trial_count"] for b in ledger.of_kind(HYPOTHESIS_BATCH_KIND))
        + sum(r["trial_count"] for r in ledger.of_kind(FACTORY_DECLARED))
    )


def ledgered_tested_trials(ledger: Ledger) -> dict[str, dict]:
    """``trial_id -> trial`` for every ``tested`` trial of every recorded run."""
    return {t["trial_id"]: t for t in ledger.trial_results() if t["status"] == "tested"}


def _finite(value):
    """JSON-safe copy (the ledger's canonical JSON refuses NaN/inf and numpy scalars)."""
    if isinstance(value, dict):
        return {str(k): _finite(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_finite(v) for v in value]
    if isinstance(value, (bool, np.bool_)):
        return bool(value)
    if isinstance(value, (int, np.integer)):
        return int(value)
    if isinstance(value, (float, np.floating)):
        return float(value) if math.isfinite(value) else None
    return value


def evaluate_overfit_gate(
    ledger: Ledger,
    candidate_trial_ids,
    trial_returns: pd.DataFrame,
    *,
    overlap_depth: int = 0,
    config=None,
    as_of: str | None = None,
) -> dict:
    """The gate's verdict, without writing: ``pass``, ``provisional``, ``fail`` or ``refused``.

    ``provisional``: every check held, but some trial is too serially dependent
    for the luck test's 95% to hold. It does not satisfy the gate.

    ``trial_returns``: per-period returns, one column per ledgered trial id,
    on a common tz-aware index whose last row is not after ``as_of`` (default
    now). ``overlap_depth``: rows each label overlaps the next ones by (0 for
    horizon-spaced rows). ``config``: an ``OverfitGateConfig`` (default the
    pre-registered one). See the module docstring for the refusal rules.
    """
    from alpha_research.validation import overfitting as ovf

    config = config or ovf.OverfitGateConfig()
    config.validate()
    if int(overlap_depth) != overlap_depth or overlap_depth < 0:
        raise ValueError("overlap_depth must be a non-negative integer")
    ledger.verify()
    candidates = sorted({str(c) for c in candidate_trial_ids})
    tested = ledgered_tested_trials(ledger)
    declared = declared_trial_count(ledger)
    reasons: list[str] = []
    if not candidates:
        reasons.append("no candidate trials")
    if ledger.open_allocation() is not None:
        reasons.append("an allocation is open: its declared trials are not measured yet")
    outside = [c for c in candidates if c not in tested]
    if outside:
        reasons.append(
            f"{len(outside)} candidate trial(s) are not tested trials of a recorded S11 run"
        )
    matrix_info: dict = {}
    if not isinstance(trial_returns, pd.DataFrame):
        reasons.append("the trial matrix is not a DataFrame")
    else:
        columns = {str(c) for c in trial_returns.columns}
        extra = sorted(columns - set(tested))
        missing = sorted(set(tested) - columns)
        if extra:
            reasons.append(f"trial matrix has {len(extra)} column(s) outside the S11 ledger")
        if missing:
            reasons.append(
                f"trial matrix is missing {len(missing)} of {len(tested)} ledgered trials: "
                "PBO over a subset of the trials is meaningless"
            )
        try:
            ovf.validate_matrix(trial_returns)
            if len(trial_returns) == 0:
                raise ovf.OverfitInputError("no rows")
            matrix_info = {
                "rows": len(trial_returns),
                "columns": int(trial_returns.shape[1]),
                "first": trial_returns.index[0].isoformat(),
                "last": trial_returns.index[-1].isoformat(),
                "sha256": ovf.matrix_sha256(trial_returns),
            }
            if trial_returns.index[-1] > stamp(as_of or now_iso()):
                reasons.append("trial matrix has rows after the gate's as-of time (look-ahead)")
        except ovf.OverfitInputError as exc:
            reasons.append(f"trial matrix invalid: {exc}")
    result = {
        "gate_version": ovf.GATE_VERSION,
        "prereg_sha256": overfit_gate_prereg_sha256(),
        "config": config.as_dict(),
        "candidate_trial_ids": candidates,
        "candidates": [
            {
                "trial_id": c,
                "family": tested[c]["family"],
                "feature": tested[c]["feature"],
                "holdout_outcome": tested[c]["holdout_outcome"],
                "candidate_sha256": tested[c].get("candidate_sha256"),
            }
            for c in candidates
            if c in tested
        ],
        "n_trials_declared": declared,
        "n_trials_tested": len(tested),
        "tested_trials_sha256": digest(sorted(tested)),
        "ledger_head_sha256": ledger.head,
        "overlap_depth": int(overlap_depth),
        "matrix": matrix_info,
    }
    if not reasons:
        try:
            numbers = ovf.evaluate_trial_matrix(
                trial_returns[sorted(tested)],
                candidates,
                n_trials=declared,
                overlap_depth=int(overlap_depth),
                config=config,
            )
        except ovf.OverfitInputError as exc:
            reasons.append(f"trial matrix cannot support the checks: {exc}")
        else:
            return _finite(
                {
                    **result,
                    "result": "pass" if numbers["passed"]
                    else "provisional" if numbers["provisional"] else "fail",
                    **numbers,
                }
            )
    return _finite({**result, "result": "refused", "passed": False, "reasons": reasons})


def record_overfit_gate(
    ledger: Ledger,
    candidate_trial_ids,
    trial_returns: pd.DataFrame,
    *,
    overlap_depth: int = 0,
    config=None,
    recorded_at: str | None = None,
) -> dict:
    """Evaluate the gate and append its ``overfit_gate`` record, whatever the result.

    Returns ``{"record": ..., "sha256": ...}``; ``record["passed"]`` is the verdict.
    """
    recorded_at = recorded_at or now_iso()
    verdict = evaluate_overfit_gate(
        ledger,
        candidate_trial_ids,
        trial_returns,
        overlap_depth=overlap_depth,
        config=config,
        as_of=recorded_at,
    )
    record, sha = ledger._append(
        {"kind": OVERFIT_GATE_KIND, **verdict, "recorded_at": recorded_at}
    )
    return {"record": record, "sha256": sha}


def require_overfit_gate(ledger: Ledger, candidate_trial_ids) -> dict:
    """The latest gate record for exactly these trials, if it passed and is current.

    Raises :class:`OverfitGateRefused` when there is none, when it did not
    pass, when it ran under another pre-registration, or when the ledger has
    declared or measured trials since (the trial count it deflated by is stale).
    """
    ledger.verify()
    wanted = sorted({str(c) for c in candidate_trial_ids})
    gates = [
        r for r in ledger.of_kind(OVERFIT_GATE_KIND) if r.get("candidate_trial_ids") == wanted
    ]
    if not wanted or not gates:
        raise OverfitGateRefused("no overfitting gate on record for these trials")
    gate = gates[-1]
    if gate["result"] != "pass":
        raise OverfitGateRefused(
            f"latest overfitting gate is {gate['result']}: {'; '.join(gate.get('reasons', []))}"
        )
    if gate.get("prereg_sha256") != overfit_gate_prereg_sha256():
        raise OverfitGateRefused("latest overfitting gate ran under another pre-registration")
    if gate["n_trials_declared"] != declared_trial_count(ledger) or gate[
        "tested_trials_sha256"
    ] != digest(sorted(ledgered_tested_trials(ledger))):
        raise OverfitGateRefused(
            "overfitting gate is stale: the ledger has new trials since it ran"
        )
    return gate


# --- scored hypothesis batches (intelligence.hypothesis_trials) -----------------------

HYPOTHESIS_TRIAL_FIELDS = (
    "hypothesis_id", "identity_sha256", "pattern_type", "test_kind", "created_at",
    "status", "p_value", "effect_ok",
)


def hypothesis_batch_trials(ledger: Ledger) -> dict[str, dict]:
    """``hypothesis_id -> trial`` for every hypothesis any batch has declared."""
    return {
        t["hypothesis_id"]: t
        for record in ledger.of_kind(HYPOTHESIS_BATCH_KIND)
        for t in record["trials"]
    }


def _hypothesis_verdicts(trials: list[dict], q: float) -> list[dict]:
    """BH q-values over every declared trial and the verdict each implies."""
    q_values = bh_adjusted([float(t["p_value"]) for t in trials])
    out = []
    for trial, q_value in zip(trials, q_values):
        if trial["status"] != "tested":
            verdict = "expired"
        elif q_value <= q and trial["effect_ok"]:
            verdict = "confirmed"
        else:
            verdict = "invalidated"
        out.append({**trial, "q_value": float(q_value), "verdict": verdict})
    return out


def validate_hypothesis_batch(record: dict, q: float, seen: dict[str, dict]) -> None:
    """Refuse a batch that is malformed, re-tests a hypothesis or misstates its BH verdicts."""
    trials = record.get("trials")
    if not isinstance(trials, list) or not trials:
        raise ValueError("a hypothesis batch declares at least one trial")
    if record.get("trial_count") != len(trials):
        raise ValueError("hypothesis batch trial_count must equal its declared trials")
    if record.get("q") != q or record.get("selection") != "bh_batch":
        raise ValueError("hypothesis batch must use BH over the batch at the ledger's q")
    ids = [t.get("hypothesis_id") for t in trials]
    if len(set(ids)) != len(ids):
        raise ValueError("a hypothesis appears twice in one batch")
    again = sorted(set(ids) & set(seen))
    if again:
        raise ValueError(f"{len(again)} hypothesis(es) already tested: one look per hypothesis")
    for t in trials:
        missing = [f for f in HYPOTHESIS_TRIAL_FIELDS if f not in t]
        if missing:
            raise ValueError(f"hypothesis trial missing {missing}")
        if t["status"] not in HYPOTHESIS_TRIAL_STATUSES:
            raise ValueError(f"unknown hypothesis trial status {t['status']!r}")
        p = t["p_value"]
        if not isinstance(p, (int, float)) or not math.isfinite(p) or not 0 < p <= 1:
            raise ValueError("hypothesis trial p-values must lie in (0, 1]")
        if t["status"] != "tested" and (p != 1.0 or t["effect_ok"]):
            raise ValueError("untestable and ineligible trials carry p = 1 and no effect")
    if [
        (t["q_value"], t["verdict"]) for t in trials
    ] != [(v["q_value"], v["verdict"]) for v in _hypothesis_verdicts(trials, q)]:
        raise ValueError("hypothesis batch q-values or verdicts do not follow from its p-values")


def record_hypothesis_batch(
    ledger: Ledger,
    *,
    scorer_version: str,
    evaluated_at: str,
    trials: list[dict],
    recorded_at: str | None = None,
) -> dict:
    """Append one scored batch of hypothesis trials; returns ``{record, sha256}``.

    The ledger, not the caller, computes Benjamini-Hochberg q-values over every
    declared trial of the batch (``untestable``/``ineligible`` at p = 1 are in
    the denominator) at its frozen level ``q``. A trial is ``confirmed`` when
    it was tested, its q-value is <= q and its effect condition holds;
    ``invalidated`` when tested otherwise; ``expired`` when not testable. Each
    hypothesis may be declared in one batch only (single-use holdout). The
    batch draws nothing from the S11 alpha-spending schedule; its trials do
    count toward :func:`declared_trial_count`. ``promotion_allowed`` stays false.
    """
    declared = _hypothesis_verdicts([dict(t) for t in trials], ledger.q)
    record = _finite({
        "kind": HYPOTHESIS_BATCH_KIND,
        "scorer_version": scorer_version,
        "evaluated_at": evaluated_at,
        "selection": "bh_batch",
        "q": ledger.q,
        "trial_count": len(declared),
        "n_trials_declared_before": declared_trial_count(ledger),
        "trials": declared,
        "recorded_at": recorded_at or now_iso(),
    })
    appended, sha = ledger._append(record)
    return {"record": appended, "sha256": sha}


def summarize_hypothesis_batches(ledger: Ledger) -> dict:
    """Counts over every recorded hypothesis batch (files only)."""
    batches = ledger.of_kind(HYPOTHESIS_BATCH_KIND)
    trials = [t for b in batches for t in b["trials"]]
    return {
        "ledger_id": ledger.genesis["ledger_id"],
        "head_sha256": ledger.head,
        "q": ledger.q,
        "hypothesis_batches": len(batches),
        "hypothesis_trials": len(trials),
        "by_status": {s: sum(t["status"] == s for t in trials) for s in HYPOTHESIS_TRIAL_STATUSES},
        "by_verdict": {v: sum(t["verdict"] == v for t in trials) for v in HYPOTHESIS_VERDICTS},
        "n_trials_declared_total": declared_trial_count(ledger),
        "promotion_allowed": False,
    }


def factory_open_run(ledger: Ledger) -> tuple[dict, str] | None:
    """The last ``factory_run_declared`` record and its line sha256, if no result or abandonment closed it."""
    last = None
    for record in ledger.records:
        if record["kind"] == FACTORY_DECLARED:
            last = (record, ledger.line_sha(record["seq"]))
        elif record["kind"] in (FACTORY_RESULT, FACTORY_ABANDONED):
            last = None
    return last


def validate_factory_record(record: dict, open_run: tuple[dict, str] | None) -> None:
    """One run open at a time; a result or abandonment closes exactly the open declared run."""
    kind = record.get("kind")
    if kind == FACTORY_DECLARED:
        if open_run is not None:
            raise ValueError(f"factory run {open_run[0]['run_id']!r} is still open: record or abandon it")
        sha = record.get("run_file_sha256", "")
        if (
            not record.get("run_id")
            or len(sha) != 64
            or digest(record.get("run_file")) != sha
            or len(record.get("data_manifest_sha256", "")) != 64
            or not isinstance(record.get("trial_count"), int)
            or record["trial_count"] < 1
        ):
            raise ValueError("a declared factory run needs a run id, its run file and hash, the data manifest hash and a trial count")
        return
    if open_run is None or record.get("declared_sha256") != open_run[1]:
        raise ValueError(f"{kind} must close the open declared factory run")
    if record.get("run_id") != open_run[0]["run_id"]:
        raise ValueError(f"{kind} names a different run id than the open declared run")
    if kind == FACTORY_RESULT:
        trials = record.get("trials")
        if not isinstance(trials, list) or record.get("trial_count") != len(trials):
            raise ValueError("a factory result lists every trial it measured")
        if record["trial_count"] != open_run[0]["trial_count"]:
            raise ValueError("a factory result measures exactly the trials its run file declared")
        if record.get("run_file_sha256") != open_run[0]["run_file_sha256"]:
            raise ValueError("a factory result must carry its declared run file hash")
    elif not record.get("reason"):
        raise ValueError("an abandoned factory run states its reason")


def factory_result_index(ledger: Ledger) -> dict[str, dict]:
    """{line sha256: record} of every ``factory_run_result`` on the ledger."""
    return {ledger.line_sha(r["seq"]): r for r in ledger.of_kind(FACTORY_RESULT)}


def factory_forward_seen(ledger: Ledger) -> set[tuple[str, str]]:
    """(run_id, trial_id) of every live verdict already on the ledger."""
    return {(r["run_id"], r["trial_id"]) for r in ledger.of_kind(FACTORY_FORWARD)}


def _hex64(value) -> bool:
    return isinstance(value, str) and len(value) == 64 and all(c in "0123456789abcdef" for c in value)


def _number(value) -> bool:
    return isinstance(value, (int, float)) and not isinstance(value, bool) and math.isfinite(value)


def factory_rule_names(rule) -> tuple[str, str] | None:
    """(family, feature) as the factory names a slot's rule; None when the rule is not a complete slot rule."""
    try:
        if rule["op"] not in (">=", "<=") or rule["side"] not in ("long", "short") or not _number(rule["k"]):
            return None
        return (f"SPY|change|{rule['decision']}+{rule['horizon']}", f"{rule['feature']}|z{rule['op']}{rule['k']:g}|{rule['side']}")
    except (KeyError, TypeError):
        return None


def factory_forward_index(ledger: Ledger) -> dict[str, dict]:
    """{line sha256: record} of every live verdict on the ledger."""
    return {ledger.line_sha(r["seq"]): r for r in ledger.of_kind(FACTORY_FORWARD)}


def validate_factory_forward(record: dict, results: dict[str, dict], seen: set[tuple[str, str]]) -> None:
    """A live verdict names one trial of a recorded result, once, for that trial's rule, with numbers its verdict allows."""
    result = results.get(record.get("result_sha256") or "")
    if result is None:
        raise ValueError("a live verdict must name a factory_run_result on this ledger by its line sha256")
    run_id, trial_id = record.get("run_id"), record.get("trial_id")
    if result["run_id"] != run_id:
        raise ValueError("a live verdict's run id is not the run of the result it names")
    trial = next((t for t in result["trials"] if t["trial_id"] == trial_id), None)
    if trial is None:
        raise ValueError(f"trial {trial_id!r} is not a trial of run {run_id!r}")
    if (run_id, trial_id) in seen:
        raise ValueError("this trial already has a live verdict: a slot has one look")
    slot = record.get("slot")
    if not isinstance(slot, dict) or not all(isinstance(slot.get(k), str) and slot[k] for k in ("trial_id", "registered_at")) \
            or slot.get("family") != FACTORY_SLOT_FAMILY or not _hex64(slot.get("row_hash")):
        raise ValueError(f"a live verdict carries its slot's trial id, the {FACTORY_SLOT_FAMILY} family, registration hash and time")
    if factory_rule_names(record.get("rule")) != (trial.get("family"), trial.get("feature")):
        raise ValueError("the verdict's rule is not the rule of the trial it names")
    if not _hex64(record.get("look_sha256")):
        raise ValueError("a live verdict carries the sha256 of the exact stored look")
    if record.get("alpha_per_test") != FACTORY_SLOT_ALPHA:
        raise ValueError(f"the per-slot alpha is fixed at {FACTORY_SLOT_ALPHA}")
    verdict, n, fires, sessions = (record.get(k) for k in ("verdict", "n", "resolved_fires", "sessions"))
    if verdict not in FACTORY_VERDICTS.values():
        raise ValueError("a live verdict is pass, fail or underpowered")
    if any(type(x) is not int or x < 0 for x in (n, fires, sessions)) or fires < n or sessions < fires:
        raise ValueError("n, resolved_fires and sessions are nonnegative integers with n <= resolved_fires <= sessions")
    lower, mean = record.get("lower_bound"), record.get("mean_net")
    if verdict == "underpowered":
        if n >= FACTORY_MIN_N or n != fires or lower is not None or mean is not None:
            raise ValueError(f"underpowered means fewer than {FACTORY_MIN_N} resolved fires, all counted, and no mean or bound")
    elif n != FACTORY_MIN_N or not _number(lower) or not _number(mean):
        raise ValueError(f"pass and fail are decided on exactly {FACTORY_MIN_N} resolved fires, with a finite mean and lower bound")
    elif (verdict == "pass") != (lower > 0):
        raise ValueError("pass means the lower bound as recorded is above zero; fail means it is not")
    if not isinstance(record.get("looked_at"), str) or not isinstance(record.get("through_day"), str):
        raise ValueError("a live verdict carries the time of its look and the last day it covers")
    if stamp(record["looked_at"]) < stamp(result["recorded_at"]) or stamp(record["looked_at"]) < stamp(slot["registered_at"]):
        raise ValueError("a live verdict cannot predate the result it follows or its slot's registration")
    chain = record.get("source_chain")
    if not isinstance(chain, dict) or not isinstance(chain.get("head"), str) or type(chain.get("rows")) is not int:
        raise ValueError("a live verdict carries the live trial ledger's head and row count")
    if not _hex64(record.get("source_sha256")):
        raise ValueError("a live verdict carries the sha256 of the export file it came from")


def validate_receipt_reference(receipt, checked) -> None:
    """The shape a record's reference to a verified Desk receipt must have (see ``analysis.desk_receipt_witness``).

    The session is a date; the receipt's head, its payload and the anchor copy are named by sha256; the anchor copy
    covered the receipt; the receipt's read time is there; and the record says in words what code checked and what a
    person must. A bare head hash, a free-text location or a caller's statement is not this.
    """
    if not isinstance(receipt, dict) or not isinstance(receipt.get("session"), str) \
            or not _hex64(receipt.get("head_sha256")) or not _hex64(receipt.get("payload_sha256")):
        raise ValueError("a witness names its receipt: session, receipt head sha256 and payload sha256")
    try:
        date.fromisoformat(receipt["session"])
    except ValueError:
        raise ValueError("a witness names its receipt: the session is an ISO date") from None
    outside = receipt.get("external_anchor")
    records = receipt.get("log_records")
    if not isinstance(outside, dict) or not _hex64(outside.get("sha256")) or not isinstance(records, int) or records < 2 \
            or not isinstance(outside.get("witnessed_records"), int) or outside["witnessed_records"] < records:
        raise ValueError("a witness names the anchor copy that covered its receipt (external_anchor: sha256, "
                         "witnessed_records at or beyond the receipt's place in the log)")
    if not isinstance(checked, dict) or not isinstance(checked.get("by_code"), list) or not checked["by_code"] \
            or not isinstance(checked.get("by_a_person"), str) or len(checked["by_a_person"].strip()) < 20:
        raise ValueError("a witness says what code checked and what a person must check (checked: by_code, by_a_person)")
    if not isinstance(receipt.get("read_finished_at"), str):
        raise ValueError("a witness carries the time it arrived and the time its receipt was read")
    stamp(receipt["read_finished_at"])


def validate_factory_forward_witness(record: dict, forward: dict[str, dict], earlier: list[dict]) -> None:
    """A witness names one live verdict on this ledger and the verified receipt that retains the same look. Once.

    The ledger cannot open the receipt log again on a reload, so what it holds to here is the record's own shape:
    the receipt's session is a date, its head, its payload and the anchor copy are named by sha256, the anchor copy
    covered the receipt, the witness arrived after the receipt was read, and the record says in words what code
    checked and what a person must. A record without those is not a witness.
    """
    verdict = forward.get(record.get("forward_sha256") or "")
    if verdict is None:
        raise ValueError("a witness must name a live verdict on this ledger by its line sha256")
    if (record.get("run_id"), record.get("trial_id"), record.get("look_sha256")) != (
            verdict["run_id"], verdict["trial_id"], verdict["look_sha256"]):
        raise ValueError("the witness is for another verdict or another stored look")
    if any(w["forward_sha256"] == record["forward_sha256"] for w in earlier):
        raise ValueError("this verdict already has its witness")
    receipt = record.get("receipt")
    validate_receipt_reference(receipt, record.get("checked"))
    if not isinstance(record.get("witnessed_at"), str):
        raise ValueError("a witness carries the time it arrived and the time its receipt was read")
    if stamp(record["witnessed_at"]) < stamp(receipt["read_finished_at"]):
        raise ValueError("a witness cannot arrive before its receipt was read")


def factory_look_differs(stored: dict, verdict: dict) -> list[str]:
    """The fields in which an imported verdict differs from the look gex-signals stored (its exact text, parsed).

    The stored look is the original: its verdict, n, mean, bound, alpha and resolved-fire count are what was
    decided, for this slot and registration row, at this time. ``sessions`` is counted at export and is not in it.
    """
    slot = verdict["slot"]
    final = FACTORY_VERDICTS.get(stored.get("verdict"))
    differs = [name for name, ours, theirs in (
        ("slot_trial_id", slot["trial_id"], stored.get("trial_id")),
        ("row_hash", slot["row_hash"], stored.get("row_hash")),
        ("looked_at", verdict["looked_at"], stored.get("looked_at")),
        ("through_day", verdict["through_day"], stored.get("through_day")),
        ("verdict", verdict["verdict"], final),
        ("resolved_fires", verdict["resolved_fires"], stored.get("resolved_fires")),
    ) if ours != theirs]
    if stored.get("verdict") == "UNDERPOWERED":
        expected = (("n", stored.get("resolved_fires")), ("mean_net", None), ("lower_bound", None))
    else:
        expected = (("n", stored.get("n")), ("mean_net", stored.get("mean_net")), ("lower_bound", stored.get("lower_bound")),
                    ("alpha_per_test", stored.get("alpha_per_test")))
    return differs + [name for name, theirs in expected if verdict.get(name) != theirs]


def witness_factory_verdicts(ledger: Ledger, receipts: str | Path, external_anchors: str | Path, session: str) -> int:
    """Append a witness for every unwitnessed live verdict whose stored look a verified Desk receipt retains.

    Nothing is taken on the caller's word. The receipt log at ``receipts`` is opened and verified against the anchor
    copy at ``external_anchors`` (:func:`analysis.desk_receipt_witness.verified_receipt`); the ``panel_trials``
    payload is read from the log, not handed in. A verdict is witnessed only when that payload, read against the
    log's own history, holds the same slot registration (row hash and time, with its contents bound by digest in
    the receipt) and a look with the same digest, time and last day; the
    digest is recomputed from the look's exact text in the payload; and the imported verdict, n, mean, bound, alpha
    and resolved-fire count equal the stored look's. A verdict whose look the receipt does not hold stays
    unwitnessed. A verdict that names the same look and differs from it is refused, and names the fields.
    Returns the number appended.
    """
    if not ledger.is_factory:
        raise ValueError("live factory verdicts belong on a factory ledger")
    from analysis.desk_receipt_witness import verified_receipt

    receipt = verified_receipt(Path(receipts), Path(external_anchors), session, "panel_trials")
    body = json.loads(receipt["payload"])
    if not isinstance(body, dict) or body.get("store") != "panel_trials" \
            or body.get("continuity") not in ("first_read", "extends_last_receipt"):
        raise ValueError("that receipt's panel_trials payload was not read against the receipt log's own history")
    if not isinstance(body.get("trials"), list) or not body["trials"]:
        raise ValueError("that receipt's panel_trials payload does not bind its registrations by content")
    slots = {x.get("trial_id"): x for x in body.get("factory_slots") or [] if isinstance(x, dict)}
    looks = {x.get("trial_id"): x for x in body.get("factory_looks") or [] if isinstance(x, dict)}
    done = {w["forward_sha256"] for w in ledger.of_kind(FACTORY_FORWARD_WITNESS)}
    pending = []
    for sha, v in factory_forward_index(ledger).items():
        slot = v["slot"]
        held, look = slots.get(slot["trial_id"]), looks.get(slot["trial_id"])
        if sha in done or held is None or held.get("row_hash") != slot["row_hash"] or look is None:
            continue
        # The registration itself, as the receipt retains it: the same row must carry the same registration time,
        # and its contents must be bound by digest (the receipt source refuses a row whose contents later change).
        if held.get("registered_at") != slot["registered_at"] or not _hex64(held.get("content_sha256")):
            raise ValueError(f"the receipt retains slot {slot['trial_id']}'s registration row with another time, "
                             "or without its content digest: the import is not that registration")
        text = look.get("result")
        if not isinstance(text, str) or sha256_bytes(text.encode("utf-8")) != look.get("result_sha256"):
            raise ValueError(f"the receipt's look for slot {slot['trial_id']} is not the text its digest names")
        if (look["result_sha256"], look.get("looked_at"), look.get("through_day")) != (
                v["look_sha256"], v["looked_at"], v["through_day"]):
            continue   # the receipt retains another look than the one this verdict names: unwitnessed, not witnessed
        try:
            stored = json.loads(text)
        except ValueError:
            raise ValueError(f"the receipt's look for slot {slot['trial_id']} is not JSON") from None
        differs = factory_look_differs(stored if isinstance(stored, dict) else {}, v)
        if differs:
            raise ValueError(f"the verdict imported for slot {slot['trial_id']} differs from the look the receipt "
                             f"retains in {differs}: the import is not that look")
        pending.append((sha, v, held["content_sha256"]))
    at = now_iso()
    for sha, v, registration in pending:
        ledger._append({
            "kind": FACTORY_FORWARD_WITNESS, "run_id": v["run_id"], "trial_id": v["trial_id"], "forward_sha256": sha,
            "look_sha256": v["look_sha256"], "registration_content_sha256": registration,
            "receipt": {k: receipt[k] for k in ("session", "head_sha256", "log_records", "read_finished_at",
                                                 "payload_sha256", "external_anchor")},
            "checked": receipt["checked"], "look_recomputed": True,
            "witnessed_at": at, "recorded_at": at,
        })
    return len(pending)


LAPSE_FIELDS = ("at_fires", "checked_at", "through_day", "result_sha256", "n", "lower_bound", "floor_usd", "bound_basis")
CHECK_ID_FIELDS = ("at_fires", "checked_at", "through_day", "lapsed", "result_sha256", "version", "cohort_sha256")
BOUND_PRODUCER_REPORTED = "producer_reported"   # the bound is gex-signals' own number: read from its text, not recomputed here
# The slot terms a registration can be under. One that is neither is unknown: never read as "no rule".
SLOT_TERMS_WITHOUT_RETIREMENT = ("panel-factory/1",)   # the known earlier terms: no retirement rule, so no checks
SLOT_TERMS_WITH_RETIREMENT = ("panel-factory/2",)
RETIREMENT_RULE_FIELDS = ("every_fires", "window_fires", "level", "floor_usd")
RULE_FROM_REGISTRATION = "registration"   # the rule in the slot's own registration text, as the receipt retains it
RULE_NONE_REGISTERED = "none_registered"  # the registration names no retirement rule: such a slot has no checks
CHECKS_BASELINE = "baseline"              # the first receipt that read the checks: first seen then, not witnessed as written
CHECKS_EXTEND = "extends_last_receipt"


def _number(x) -> bool:
    return isinstance(x, (int, float)) and not isinstance(x, bool) and math.isfinite(x)


def _whole(x) -> bool:
    return isinstance(x, int) and not isinstance(x, bool)


def _retirement_rule_problem(rule) -> str | None:
    if not isinstance(rule, dict) or not _whole(rule.get("every_fires")) or rule["every_fires"] < 1 \
            or not _whole(rule.get("window_fires")) or rule["window_fires"] < 1 \
            or not _number(rule.get("level")) or not _number(rule.get("floor_usd")):
        return "a slot's registered retirement rule is not a rule: " + ", ".join(RETIREMENT_RULE_FIELDS)
    return None


def _registered_retirement(params_text) -> tuple[str, dict | None]:
    """(the terms version, the retirement rule) of a slot's registration, read from its exact parameter text.

    The receipt binds that text to the registration row by a content digest and refuses a row whose contents later
    change, so this is the rule the slot was registered with, not one a check reports about itself. The rule is
    None only for the known earlier terms, which have none. Anything that cannot be read as one or the other is
    refused: text that is not JSON, JSON that is not an object, terms this ledger does not know, a rule under terms
    that have none, or no rule under terms that require one. Unknown is never "no rule"."""
    try:
        params = json.loads(params_text)
    except (TypeError, ValueError):
        raise ValueError("a slot's registration parameters are not JSON: its retirement rule is unknown, not absent") from None
    if not isinstance(params, dict):
        raise ValueError("a slot's registration parameters are not a JSON object: its retirement rule is unknown, not absent")  # noqa: TRY004
    version, rule = params.get("version"), params.get("retirement")
    if version in SLOT_TERMS_WITHOUT_RETIREMENT:
        if rule is not None:
            raise ValueError(f"a slot registered under {version} carries no retirement rule, and this registration has one")
        return version, None
    if version not in SLOT_TERMS_WITH_RETIREMENT:
        raise ValueError(f"a slot registered under terms {version!r} is not one whose retirement this ledger can read: "
                         "unknown, not absent")
    problem = _retirement_rule_problem(rule)
    if problem:
        raise ValueError(problem)
    return version, {k: rule[k] for k in RETIREMENT_RULE_FIELDS}


def _check_sequence(checks: list, rule: dict, verdict: dict, read_finished_at: str) -> None:
    """Raise unless ``checks`` (each one's identity, by checkpoint) can be a passed slot's checks as that receipt read them.

    Every clock is compared with the receipt's own read clock, not with its session: a check dated after the source
    read finished cannot have been in that read, whatever the session. The checkpoints are the registered ones, in
    order with none skipped; each check comes after the look and no earlier than the one before it; its last day is
    a date, not after the day it was made and not before the look's or the previous check's; only the last may lapse.
    """
    if rule["basis"] == RULE_NONE_REGISTERED and checks:
        raise ValueError("a slot whose registration names no retirement rule has no retirement checks")
    looked, read = stamp(verdict["looked_at"]), stamp(read_finished_at)
    last_at, last_day = looked, verdict["through_day"]
    for i, check in enumerate(checks):
        if not isinstance(check, dict) or tuple(sorted(check)) != tuple(sorted(CHECK_ID_FIELDS)) or not _whole(check["at_fires"]) \
                or not isinstance(check["lapsed"], bool) or not _hex64(check["result_sha256"]) \
                or not isinstance(check["checked_at"], str) or not isinstance(check["through_day"], str) \
                or not _hex64(check["cohort_sha256"]):
            raise ValueError(f"a retirement check is named by: {', '.join(CHECK_ID_FIELDS)}")
        if check["version"] != rule["registration_version"]:
            raise ValueError(f"the check at {check['at_fires']} fires was made under {check['version']!r}, and the slot is "
                             f"registered under {rule['registration_version']!r}")
        expected = verdict["n"] + (i + 1) * rule["every_fires"]
        if check["at_fires"] != expected:
            raise ValueError(f"check {i + 1} is at {check['at_fires']} fires; the registered checkpoints after a look at "
                             f"{verdict['n']} are every {rule['every_fires']}, in order, so this one is at {expected}")
        try:
            at, day = stamp(check["checked_at"]), date.fromisoformat(check["through_day"]).isoformat()
        except (TypeError, ValueError):
            raise ValueError("a retirement check's time is an ISO time with a zone and its last day an ISO date") from None
        if day != check["through_day"]:
            raise ValueError("a retirement check's last day is an ISO date")
        if at > read:
            raise ValueError(f"the check at {check['at_fires']} fires is dated {check['checked_at']}, after the receipt's "
                             f"source read finished ({read_finished_at}): it cannot have been in that read")
        if at < last_at:
            raise ValueError("a retirement check comes after the look and no earlier than the check before it")
        if day < last_day or day > at.astimezone(timezone.utc).date().isoformat():
            raise ValueError("a retirement check's last day is not after the day it was made, and not before the look's "
                             "or the previous check's")
        if check["lapsed"] and i != len(checks) - 1:
            raise ValueError("only a slot's last check can be the one that lapsed it")
        last_at, last_day = at, day


def validate_factory_retirement_reading(record: dict, forward: dict[str, dict], earlier: list[dict]) -> None:
    """A reading says what one verified nightly receipt showed of each passed slot's retirement checks (#1163).

    A slot that passed its look goes on recording, and gex-signals re-checks it at registered checkpoints; a check
    whose bound is below the registered floor lapses the slot for good. The verdict export carries no lapse, so the
    ledger learns of one from the receipt that read the checks. A reading covers every passed verdict whose
    registration and look that receipt retains, lapsed or not, so "not lapsed" is a statement as of that read and
    never an absence. It is an observation at the receipt's read time: what the checks were before a slot's first
    reading was not witnessed, and the record says so (``first_read``, ``checks_continuity``). Held to here, on
    append and on every reload:

    * the receipt reference has the shape a witness's has, and its session is after the last reading's;
    * every slot names a passed live verdict on this ledger, once, by line sha256, with that verdict's run, trial
      and stored look, and carries the retirement rule of its registration (or says the registration names none);
    * every check is named (checkpoint, time, last day, lapse flag, digest of its stored text), sits at a registered
      checkpoint in order, and is dated no later than the receipt's source read finished (``_check_sequence``);
    * a lapsed slot's last check is the lapse, and its numbers are carried: a bound below the registered floor, on
      the registered window. The bound is the producer's own number and is marked so (``bound_basis``); the floor
      it is judged on is the registration's. A slot that has not lapsed carries none;
    * nothing is taken back: a slot an earlier reading covered is covered, with the same rule, and the checks that
      reading named are still the first checks named here, each unchanged.
    """
    receipt = record.get("receipt")
    validate_receipt_reference(receipt, record.get("checked"))
    if not isinstance(receipt.get("read_finished_at"), str):
        raise ValueError("a retirement reading names the time its receipt's source read finished")  # noqa: TRY004  (the ledger refuses with ValueError throughout)
    if earlier and not receipt["session"] > earlier[-1]["receipt"]["session"]:
        raise ValueError("a retirement reading's receipt is for a session after the last reading's")
    if not isinstance(record.get("read_at"), str) or stamp(record["read_at"]) < stamp(receipt["read_finished_at"]):
        raise ValueError("a retirement reading cannot arrive before its receipt was read")
    if record.get("checks_continuity") not in (CHECKS_BASELINE, CHECKS_EXTEND):
        raise ValueError("a retirement reading says whether its receipt was the first to read the checks (a baseline) "
                         "or extends the last receipt that read them")
    slots = record.get("slots")
    if not isinstance(slots, list) or not slots or not all(isinstance(x, dict) for x in slots):
        raise ValueError("a retirement reading names at least one passed slot")
    last = {s["forward_sha256"]: s for s in earlier[-1]["slots"]} if earlier else {}
    seen: dict[str, dict] = {}
    for slot in slots:
        verdict = forward.get(slot.get("forward_sha256") or "")
        if verdict is None or verdict["verdict"] != "pass":
            raise ValueError("a retirement reading's slot must name a passed live verdict on this ledger by its line sha256")
        if slot["forward_sha256"] in seen:
            raise ValueError("a retirement reading names each slot once")
        if (slot.get("run_id"), slot.get("trial_id"), slot.get("look_sha256"), slot.get("slot_trial_id")) != (
                verdict["run_id"], verdict["trial_id"], verdict["look_sha256"], verdict["slot"]["trial_id"]):
            raise ValueError("the reading's slot is for another verdict, another stored look or another slot")
        rule, checks, lapsed, lapse = slot.get("rule"), slot.get("checks"), slot.get("lapsed"), slot.get("lapse")
        if not isinstance(rule, dict) or rule.get("basis") not in (RULE_FROM_REGISTRATION, RULE_NONE_REGISTERED) \
                or not _hex64(rule.get("registration_content_sha256")):
            raise ValueError("a reading's slot carries the retirement rule of its registration, or says it names none")
        named = ("basis", "registration_content_sha256", "registration_version")
        if rule["basis"] == RULE_FROM_REGISTRATION:
            if tuple(sorted(rule)) != tuple(sorted((*RETIREMENT_RULE_FIELDS, *named))) \
                    or rule["registration_version"] not in SLOT_TERMS_WITH_RETIREMENT:
                raise ValueError("a registered retirement rule is: " + ", ".join(RETIREMENT_RULE_FIELDS)
                                 + ", under slot terms that have one")
            problem = _retirement_rule_problem(rule)
            if problem:
                raise ValueError(problem)
        elif tuple(sorted(rule)) != tuple(sorted(named)) or rule["registration_version"] not in SLOT_TERMS_WITHOUT_RETIREMENT:
            raise ValueError("a slot has no registered retirement rule only under the known earlier slot terms, which the record names")
        if not isinstance(checks, list) or not isinstance(lapsed, bool) or not isinstance(slot.get("first_read"), bool):
            raise ValueError("a reading's slot names its checks, says whether one lapsed it, and whether this is its first reading")  # noqa: TRY004
        _check_sequence(checks, rule, verdict, receipt["read_finished_at"])
        if lapsed != bool(checks and checks[-1]["lapsed"]):
            raise ValueError("a slot is lapsed exactly when its last check lapsed it")
        if lapsed:
            if not isinstance(lapse, dict) or tuple(sorted(lapse)) != tuple(sorted(LAPSE_FIELDS)) or not _whole(lapse["n"]) \
                    or not _number(lapse["lower_bound"]) or not _number(lapse["floor_usd"]) \
                    or lapse["bound_basis"] != BOUND_PRODUCER_REPORTED \
                    or any(lapse[k] != checks[-1][k] for k in ("at_fires", "checked_at", "through_day", "result_sha256")):
                raise ValueError(f"a lapsed slot carries its lapsing check, the last one it names: {', '.join(LAPSE_FIELDS)}")
            if not lapse["lower_bound"] < lapse["floor_usd"]:
                raise ValueError("a lapse is a check whose bound is below the registered floor; this one is not")
            if (lapse["floor_usd"], lapse["n"]) != (rule["floor_usd"], rule["window_fires"]):
                raise ValueError("a lapse is judged against the registered floor, on the registered window of fires")
        elif lapse is not None:
            raise ValueError("a slot that has not lapsed carries no lapsing check")
        if slot["first_read"] != (slot["forward_sha256"] not in last):
            raise ValueError("first_read marks a slot no earlier reading covered, and only that")
        seen[slot["forward_sha256"]] = slot
    _reading_takes_nothing_back(list(last.values()), seen)


def _reading_takes_nothing_back(last: list[dict], now_by_verdict: dict[str, dict]) -> None:
    """Raise unless every slot the last reading covered is covered now, with the same rule, and every check that
    reading named is still, unchanged, among the first checks named now. Checks are only ever added."""
    for was in last:
        now = now_by_verdict.get(was["forward_sha256"])
        if now is None:
            raise ValueError("a slot the last reading covered is missing from this one")
        if now["rule"] != was["rule"] or now["checks"][:len(was["checks"])] != was["checks"]:
            raise ValueError("a reading takes nothing back: a check an earlier reading named is still that check, "
                             "a recorded lapse stays that lapse, and checks are only added")


def read_factory_retirement(ledger: Ledger, receipts: str | Path, external_anchors: str | Path, session: str) -> dict:
    """Append what a verified Desk receipt shows of every passed slot's retirement checks. One reading, or none.

    As for a witness, nothing is taken on the caller's word: the receipt log is opened and verified against the
    anchor copy, and the ``panel_trials`` payload is read from the log. A passed verdict is covered only when that
    payload retains its slot's registration row and the same stored look. Each of the slot's checks is then read
    from its exact stored text, whose digest is recomputed. The text must be that slot's check at that checkpoint;
    the row's time and last day must be the text's own; its level, floor and window must be the ones in the slot's
    registration (read from the registration's own parameter text in the receipt); its lapse flag must be the one
    its bound and that floor give; it must be made under the registration's own terms version and name the fires it
    counted; and its time must not be after the receipt's source read finished. A registration whose parameters
    cannot be read, or whose terms this ledger does not know, is refused: unknown is never "no rule".

    Returns ``{"appended": bool, "reason": str | None, ...}``. Nothing is appended, and the reason says why, when:
    no verdict on the ledger passed; the receipt's session is not after the last reading's; the receipt did not
    read a retirement table (an earlier generation, or an earlier receipt format: unknown, not "none lapsed"); the
    receipt retains none of the passed slots; or every passed slot it could cover is already recorded as lapsed.
    A payload that contradicts the ledger, the registration, the clock or itself is refused with ValueError, and
    nothing is written.
    """
    if not ledger.is_factory:
        raise ValueError("retirement readings belong on a factory ledger")
    from analysis.desk_receipt_witness import verified_receipt

    forward = factory_forward_index(ledger)
    passed = {sha: v for sha, v in forward.items() if v["verdict"] == "pass"}
    earlier = ledger.of_kind(FACTORY_RETIREMENT_READING)
    last = earlier[-1]["slots"] if earlier else []
    covered = {s["forward_sha256"] for s in last}

    def nothing(reason: str) -> dict:
        return {"appended": False, "reason": reason, "session": session, "passed": len(passed)}

    if not passed:
        return nothing("no live verdict on this ledger passed: nothing can lapse")
    if earlier and not session > earlier[-1]["receipt"]["session"]:
        return nothing("the last reading is for this session or a later one")
    receipt = verified_receipt(Path(receipts), Path(external_anchors), session, "panel_trials")
    body = json.loads(receipt["payload"])
    if not isinstance(body, dict) or body.get("store") != "panel_trials" \
            or body.get("continuity") not in ("first_read", "extends_last_receipt"):
        raise ValueError("that receipt's panel_trials payload was not read against the receipt log's own history")
    if body.get("factory_retirement_checks_table") != "present" or not isinstance(body.get("factory_retirement_checks"), list):
        return nothing("that receipt read no retirement checks table: whether a passed slot has lapsed is unknown, not no")
    if body.get("factory_retirement_checks_continuity") not in (CHECKS_BASELINE, CHECKS_EXTEND):
        raise ValueError("that receipt's retirement checks were not read against the receipt log's own history")
    slots = {x.get("trial_id"): x for x in body.get("factory_slots") or [] if isinstance(x, dict)}
    looks = {x.get("trial_id"): x for x in body.get("factory_looks") or [] if isinstance(x, dict)}
    by_slot: dict[str, list] = {}
    for check in body["factory_retirement_checks"]:
        if isinstance(check, dict):
            by_slot.setdefault(check.get("trial_id"), []).append(check)
    read = []
    for sha, v in passed.items():
        slot = v["slot"]
        held, look = slots.get(slot["trial_id"]), looks.get(slot["trial_id"])
        if held is None or held.get("row_hash") != slot["row_hash"] or held.get("registered_at") != slot["registered_at"] \
                or not _hex64(held.get("content_sha256")) or look is None or look.get("result_sha256") != v["look_sha256"]:
            continue   # the receipt does not retain this registration and this look: not covered, so unknown
        terms, registered = _registered_retirement(held.get("params"))   # refuses what it cannot read: unknown is not "no rule"
        rule = ({"basis": RULE_NONE_REGISTERED} if registered is None else {"basis": RULE_FROM_REGISTRATION, **registered})
        rule.update(registration_content_sha256=held["content_sha256"], registration_version=terms)
        ids, lapse = [], None
        for check in sorted(by_slot.get(slot["trial_id"], []), key=lambda c: c.get("at_fires") if _whole(c.get("at_fires")) else 0):
            text, where = check.get("result"), f"slot {slot['trial_id']} at {check.get('at_fires')} fires"
            if registered is None:
                raise ValueError(f"the receipt holds a retirement check for {where}, and that slot is registered under "
                                 f"{terms}, which has no retirement rule")
            if not isinstance(text, str) or sha256_bytes(text.encode("utf-8")) != check.get("result_sha256"):
                raise ValueError(f"the receipt's retirement check for {where} is not the text its digest names")
            try:
                stored = json.loads(text)
            except ValueError:
                raise ValueError(f"the receipt's retirement check for {where} is not JSON") from None
            if not isinstance(stored, dict) or (stored.get("trial_id"), stored.get("at_fires")) != (slot["trial_id"], check.get("at_fires")):
                raise ValueError(f"the receipt's retirement check for {where} is not that slot's check at that checkpoint")
            if (stored.get("checked_at"), stored.get("through_day")) != (check.get("checked_at"), check.get("through_day")):
                raise ValueError(f"the receipt's retirement check for {where} has a row time or last day that is not its text's")
            if not _number(stored.get("lower_bound")) or not _whole(stored.get("n")) \
                    or (stored.get("floor_usd"), stored.get("level"), stored["n"]) != (
                        registered["floor_usd"], registered["level"], registered["window_fires"]):
                raise ValueError(f"the receipt's retirement check for {where} was not made on the registered rule "
                                 f"(floor {registered['floor_usd']}, level {registered['level']}, window {registered['window_fires']})")
            if stored.get("lapsed") is not (stored["lower_bound"] < registered["floor_usd"]) or check.get("lapsed") is not stored["lapsed"]:
                raise ValueError(f"the receipt's retirement check for {where} has a lapse flag that is not what its own "
                                 "bound and the registered floor give")
            cohort = stored.get("cohort")
            if stored.get("version") != terms or not isinstance(cohort, dict) or not _hex64(cohort.get("sha256")):
                raise ValueError(f"the receipt's retirement check for {where} was not made under the slot's registered terms "
                                 f"({terms}), or does not name the fires it counted")
            ids.append({"at_fires": check["at_fires"], "checked_at": check["checked_at"], "through_day": check["through_day"],
                        "lapsed": stored["lapsed"], "result_sha256": check["result_sha256"],
                        "version": stored["version"], "cohort_sha256": cohort["sha256"]})
            if stored["lapsed"]:
                lapse = {**{k: ids[-1][k] for k in ("at_fires", "checked_at", "through_day", "result_sha256")},
                         "n": stored["n"], "lower_bound": stored["lower_bound"], "floor_usd": registered["floor_usd"],
                         "bound_basis": BOUND_PRODUCER_REPORTED}
        _check_sequence(ids, rule, v, receipt["read_finished_at"])   # the checkpoints, the order and every clock against the read
        read.append({"forward_sha256": sha, "run_id": v["run_id"], "trial_id": v["trial_id"], "look_sha256": v["look_sha256"],
                     "slot_trial_id": slot["trial_id"], "rule": rule, "checks": ids,
                     "lapsed": bool(ids and ids[-1]["lapsed"]), "lapse": lapse if ids and ids[-1]["lapsed"] else None,
                     "first_read": sha not in covered})
    if not read:
        return nothing("that receipt retains none of the passed slots' registrations and looks")
    # A receipt that contradicts the last reading is refused before anything else is decided about it.
    _reading_takes_nothing_back(last, {s["forward_sha256"]: s for s in read})
    if len(read) == len(last) and all(s["lapsed"] for s in last):
        return nothing("every passed slot this receipt covers is already recorded as lapsed")
    at = now_iso()
    _record, sha = ledger._append({
        "kind": FACTORY_RETIREMENT_READING, "slots": read,
        "receipt": {k: receipt[k] for k in ("session", "head_sha256", "log_records", "read_finished_at",
                                             "payload_sha256", "external_anchor")},
        "checked": receipt["checked"], "checks_recomputed": True,
        "checks_continuity": body["factory_retirement_checks_continuity"], "read_at": at, "recorded_at": at,
    })
    return {"appended": True, "reason": None, "session": session, "passed": len(passed), "covered": len(read),
            "lapsed": sum(s["lapsed"] for s in read), "first_read": sum(s["first_read"] for s in read),
            "checks_continuity": body["factory_retirement_checks_continuity"], "sha256": sha}


def _factory_retirement(ledger: Ledger, forward: dict[str, dict]) -> dict:
    """Lapses as the last reading shows them: a count only when every passed verdict was covered, else unknown."""
    readings = ledger.of_kind(FACTORY_RETIREMENT_READING)
    latest = readings[-1] if readings else None
    state = {s["forward_sha256"]: s for s in latest["slots"]} if latest else {}
    since: dict[str, str] = {}
    for r in readings:
        for s in r["slots"]:
            since.setdefault(s["forward_sha256"], r["receipt"]["session"])
    passed = [sha for sha, r in forward.items() if r["verdict"] == "pass"]
    not_read = [sha for sha in passed if sha not in state]

    def status(sha: str) -> dict:
        if sha not in state:
            return {"status": "not_read"}
        s = state[sha]
        out = {"status": "lapsed", **s["lapse"]} if s["lapsed"] else {"status": "not_lapsed_at_last_reading"}
        return {**out, "checks": len(s["checks"]), "rule_basis": s["rule"]["basis"], "first_read_session": since[sha]}

    return {
        "lapsed": None if not_read else sum(state[sha]["lapsed"] for sha in passed),
        "detail": {
            "as_of_session": latest["receipt"]["session"] if latest else None,
            "as_of_read": latest["receipt"]["read_finished_at"] if latest else None,
            "receipt_head_sha256": latest["receipt"]["head_sha256"] if latest else None,
            "checks_continuity": latest["checks_continuity"] if latest else None,
            "baseline_session": readings[0]["receipt"]["session"] if readings else None,
            "readings": len(readings),
            "passed": len(passed), "passed_read": len(passed) - len(not_read), "passed_not_read": len(not_read),
            "lapsed_among_read": sum(state[sha]["lapsed"] for sha in passed if sha in state),
            "note": "lapsed is what the last retirement reading showed, at the time its receipt's source read finished; a "
                    "passed verdict no reading covers is unknown, so the count is null until every one is covered; with no "
                    "passed verdict it is 0. A slot's first reading is a baseline: the checks in it were first seen then, "
                    "and nothing attests what they were before. A count is an observation from that reading on, not an "
                    "earlier zero",
        },
        "by_verdict": {sha: status(sha) for sha in passed},
    }


def _prescreen_trial(record: dict, results: dict[str, dict]) -> dict:
    """The recorded result a pre-screen record names; its trial must be a selected representative."""
    result = results.get(record.get("result_sha256") or "")
    if result is None:
        raise ValueError("a pre-screen must name a factory_run_result on this ledger by its line sha256")
    run_id, trial_id = record.get("run_id"), record.get("trial_id")
    if result["run_id"] != run_id:
        raise ValueError("a pre-screen's run id is not the run of the result it names")
    trial = next((t for t in result["trials"] if t["trial_id"] == trial_id), None)
    if trial is None:
        raise ValueError(f"trial {trial_id!r} is not a trial of run {run_id!r}")
    if not trial.get("selected") or trial.get("representative") is False:
        raise ValueError("only a selected trial, the representative of its cluster, takes a pre-screen look")
    rule = record.get("rule")
    if not isinstance(rule, dict) or (rule.get("family"), rule.get("feature")) != (trial["family"], trial["feature"]):
        raise ValueError("a pre-screen carries the rule of its trial, unchanged")
    store = record.get("store")
    if not isinstance(store, dict) or not isinstance(store.get("id"), str) or not store["id"] \
            or not _hex64(store.get("data_sha256")):
        raise ValueError("a pre-screen names its store and the sha256 of the data file it read")
    if not _hex64(record.get("registration_sha256")):
        raise ValueError("a pre-screen carries the sha256 of its registration file")
    return result


def validate_factory_prescreen_registered(record: dict, results: dict[str, dict], earlier: list[dict]) -> None:
    """A registration: a selected representative, once, on a store that has registrations left."""
    result = _prescreen_trial(record, results)
    if any((r["run_id"], r["trial_id"]) == (record["run_id"], record["trial_id"]) for r in earlier):
        raise ValueError("this trial is already registered for a pre-screen look")
    store = record["store"]
    same_store = [r for r in earlier if r["store"]["id"] == store["id"]]
    if len(same_store) >= PRESCREEN_MAX_LOOKS:
        raise ValueError(f"store {store['id']!r} has had its {PRESCREEN_MAX_LOOKS} registrations")
    if any(r["store"]["data_sha256"] != store["data_sha256"] for r in same_store):
        raise ValueError("a store's data file cannot change between looks")
    if not _hex64(record.get("terms_sha256")) or not isinstance(record.get("version"), str) or not record["version"]:
        raise ValueError("a registration carries the version and the sha256 of the terms it was written under")
    if not isinstance(record.get("prior_use"), str) or len(record["prior_use"].strip()) < 40:
        raise ValueError("a registration states, in words, what its store has already been looked at for")
    if not isinstance(record.get("registered_at"), str) or stamp(record["registered_at"]) < stamp(result["recorded_at"]):
        raise ValueError("a registration cannot predate the result it follows")


def factory_prescreen_registrations(ledger: Ledger) -> dict[str, dict]:
    """{line sha256: record} of every pre-screen registration on the ledger."""
    return {ledger.line_sha(r["seq"]): r for r in ledger.of_kind(FACTORY_PRESCREEN_REGISTERED)}


def validate_factory_prescreen(record: dict, results: dict[str, dict], registrations: dict[str, dict],
                               earlier: list[dict], line_shas: list[str]) -> None:
    """The look of one registration: bound to it, once, with a verdict its numbers allow."""
    result = _prescreen_trial(record, results)
    registered = registrations.get(record.get("registered_sha256") or "")
    if registered is None:
        raise ValueError("a look must name its registration record on this ledger by its line sha256")
    for key in ("run_id", "trial_id", "result_sha256", "registration_sha256", "rule", "version", "terms_sha256"):
        if record.get(key) != registered.get(key):
            raise ValueError(f"the look's {key} is not its registration's")
    if record["store"].get("id") != registered["store"]["id"] \
            or record["store"].get("data_sha256") != registered["store"]["data_sha256"]:
        raise ValueError("the look's store or data file is not its registration's")
    if any(r["registered_sha256"] == record["registered_sha256"] for r in earlier):
        raise ValueError("this registration already had its look")
    witness = record.get("registration_witness")
    count = witness.get("ledger_records") if isinstance(witness, dict) else None
    if type(count) is not int or not registered["seq"] < count <= len(line_shas) \
            or line_shas[count - 1] != witness.get("ledger_head_sha256"):
        raise ValueError("a look names a head of this ledger at or after its registration that a Desk receipt read "
                         "(registration_witness: ledger_records, ledger_head_sha256)")
    # A head the caller states, with a place in words, is not a witness: the look names the verified receipt that
    # read that head, and the anchor copy that covered it (analysis.factory_prescreen.ledger_witness).
    validate_receipt_reference(witness.get("receipt"), witness.get("checked"))
    read_at = stamp(witness["receipt"]["read_finished_at"])
    if read_at < stamp(registered["recorded_at"]):
        raise ValueError("the receipt was read before the registration it is said to cover")
    if not isinstance(record.get("looked_at"), str) or stamp(record["looked_at"]) < read_at:
        raise ValueError("a look cannot come before the receipt that witnesses its registration was read")
    if record.get("alpha_per_test") != PRESCREEN_ALPHA / PRESCREEN_MAX_LOOKS:
        raise ValueError(f"the per-look alpha is fixed at {PRESCREEN_ALPHA} / {PRESCREEN_MAX_LOOKS}")
    verdict, n = record.get("verdict"), record.get("n")
    if verdict not in FACTORY_VERDICTS.values():
        raise ValueError("a pre-screen verdict is pass, fail or underpowered")
    if type(n) is not int or n < 0:
        raise ValueError("n must be a nonnegative integer")
    bounds = [record.get(k) for k in ("lower_bound", "excess_lower_bound", "trimmed_mean_net")]
    if verdict == "underpowered":
        if n >= PRESCREEN_MIN_FIRES:
            raise ValueError(f"underpowered means fewer than {PRESCREEN_MIN_FIRES} fires")
    elif n < PRESCREEN_MIN_FIRES or not all(_number(x) for x in bounds):
        raise ValueError(f"pass and fail need {PRESCREEN_MIN_FIRES} fires, both lower bounds and the trimmed mean")
    elif (verdict == "pass") != all(x > 0 for x in bounds):
        raise ValueError("pass means both lower bounds and the trimmed mean are above zero; fail means one is not")
    if record.get("evidence") != PRESCREEN_EVIDENCE:
        raise ValueError(f"a look is labelled {PRESCREEN_EVIDENCE!r}")
    if not isinstance(record.get("looked_at"), str):
        raise ValueError("a pre-screen carries the time of its look")
    if stamp(record["looked_at"]) < stamp(result["recorded_at"]) or stamp(record["looked_at"]) < stamp(registered["recorded_at"]):
        raise ValueError("a pre-screen cannot predate the result it follows or its own registration")


def record_factory_prescreen_registered(ledger: Ledger, registration: dict, recorded_at: str | None = None) -> dict:
    """Append one pre-screen registration; returns ``{record, sha256}``. No older data is read to make it."""
    if not ledger.is_factory:
        raise ValueError("pre-screen registrations belong on a factory ledger")
    record = _finite({**registration, "kind": FACTORY_PRESCREEN_REGISTERED, "recorded_at": recorded_at or now_iso()})
    appended, sha = ledger._append(record)
    return {"record": appended, "sha256": sha}


def record_factory_prescreen(ledger: Ledger, outcome: dict, recorded_at: str | None = None) -> dict:
    """Append one pre-screen look (:func:`analysis.factory_prescreen.look`); returns ``{record, sha256}``."""
    if not ledger.is_factory:
        raise ValueError("pre-screen looks belong on a factory ledger")
    record = _finite({**outcome, "kind": FACTORY_PRESCREEN, "recorded_at": recorded_at or now_iso()})
    appended, sha = ledger._append(record)
    return {"record": appended, "sha256": sha}


def ingest_factory_verdicts(ledger: Ledger, path: str | Path, recorded_at: str | None = None) -> int:
    """Append the final live verdicts in a gex-signals export (``panel-factory-verdict/2`` JSONL).

    All lines are checked before any is appended. A line whose trial already has its verdict with the same substance
    (:data:`FACTORY_FORWARD_SUBSTANCE`) is skipped, whatever export time, chain head or file carried it: a re-import
    or a repackaged export is not an error. A different substance for that trial is refused as a conflict and names
    the fields that differ. Returns the number appended.

    Writer control: every append re-checks that the ledger file is byte for byte what this object loaded and then
    re-applies the record's rules. If another writer got in first, the append raises and this batch stops; the lines
    already appended stay, and running the same import again on a reopened ledger completes it.
    """
    if not ledger.is_factory:
        raise ValueError("live factory verdicts belong on a factory ledger")
    raw = Path(path).read_bytes()
    source_sha = sha256_bytes(raw)
    results, seen = factory_result_index(ledger), factory_forward_seen(ledger)
    have = {(r["run_id"], r["trial_id"]): r for r in ledger.of_kind(FACTORY_FORWARD)}
    pending: list[dict] = []
    for number, line in enumerate((x for x in raw.splitlines() if x.strip()), start=1):
        entry = json.loads(line)
        if not isinstance(entry, dict) or set(entry) != set(FACTORY_VERDICT_FIELDS) or entry["schema"] != FACTORY_VERDICT_SCHEMA:
            raise ValueError(f"line {number}: fields must be exactly {FACTORY_VERDICT_FIELDS} with schema {FACTORY_VERDICT_SCHEMA}")
        if canonical(entry) != line.strip():
            raise ValueError(f"line {number}: not canonical JSON")
        if entry["verdict"] not in FACTORY_VERDICTS:
            raise ValueError(f"line {number}: only final verdicts are exported ({', '.join(FACTORY_VERDICTS)})")
        source = entry["source"] if isinstance(entry["source"], dict) else {}
        record = {
            "kind": FACTORY_FORWARD,
            "run_id": source.get("run_id"),
            "trial_id": source.get("trial_id"),
            "result_sha256": source.get("result_sha256"),
            "look_sha256": entry["look_sha256"],
            "verdict": FACTORY_VERDICTS[entry["verdict"]],
            "n": entry["n"],
            "mean_net": entry["mean_net"],
            "lower_bound": entry["lower_bound"],
            "alpha_per_test": entry["alpha_per_test"],
            "resolved_fires": entry["resolved_fires"],
            "sessions": entry["sessions"],
            "looked_at": entry["looked_at"],
            "through_day": entry["through_day"],
            "rule": entry["rule"],
            "slot": {"trial_id": entry["slot_trial_id"], "family": entry["family"], "row_hash": entry["row_hash"],
                     "registered_at": entry["registered_at"]},
            "source_chain": entry["chain"],
            "export_schema": entry["schema"],
            "exported_at": entry["exported_at"],
            "source_sha256": source_sha,
        }
        key = (record["run_id"], record["trial_id"])
        earlier = have.get(key) or next((p for p in pending if (p["run_id"], p["trial_id"]) == key), None)
        if earlier is not None:
            differs = [k for k in FACTORY_FORWARD_SUBSTANCE if earlier.get(k) != record[k]]
            if differs:
                raise ValueError(f"line {number}: this trial already has a live verdict that differs in {differs}: "
                                 "a conflict, not a retry")
            continue
        try:
            validate_factory_forward(record, results, seen | {(p["run_id"], p["trial_id"]) for p in pending})
        except (ValueError, TypeError) as exc:
            raise ValueError(f"line {number}: {exc}") from None
        pending.append(record)
    stamp_now = recorded_at or now_iso()
    for done, record in enumerate(pending):
        try:
            ledger._append({**record, "recorded_at": stamp_now})
        except ValueError as exc:
            raise ValueError(f"{done} of {len(pending)} verdicts appended, then: {exc}") from None
    return len(pending)


def record_factory_declared(ledger, *, run_id, run_file, data_manifest_sha256, trial_count,
                            recorded_at=None) -> dict:
    """Declare a factory run before its data is read; returns ``{record, sha256}``."""
    record = _finite({
        "kind": FACTORY_DECLARED,
        "run_id": run_id,
        "run_file": run_file,
        "run_file_sha256": digest(run_file),
        "data_manifest_sha256": data_manifest_sha256,
        "trial_count": int(trial_count),
        "n_trials_declared_before": declared_trial_count(ledger),
        "recorded_at": recorded_at or now_iso(),
    })
    appended, sha = ledger._append(record)
    return {"record": appended, "sha256": sha}


def record_factory_result(ledger, *, trials, max_t, report_sha256, frozen_sha256, recorded_at=None) -> dict:
    """Close the open factory run with its measured trials; returns ``{record, sha256}``."""
    open_run = factory_open_run(ledger)
    if open_run is None:
        raise ValueError("no open factory run")
    declared, declared_sha = open_run
    record = _finite({
        "kind": FACTORY_RESULT,
        "run_id": declared["run_id"],
        "declared_sha256": declared_sha,
        "run_file_sha256": declared["run_file_sha256"],
        "trial_count": len(trials),
        "tested_count": sum(t["status"] == "tested" for t in trials),
        "selected_count": sum(bool(t["selected"]) for t in trials),
        "max_t": max_t,
        "frozen_sha256": frozen_sha256,
        "report_sha256": report_sha256,
        "trials": trials,
        "recorded_at": recorded_at or now_iso(),
    })
    appended, sha = ledger._append(record)
    return {"record": appended, "sha256": sha}


def record_factory_abandoned(ledger, *, reason, recorded_at=None) -> dict:
    """Close the open factory run without a result (its trials stay counted)."""
    open_run = factory_open_run(ledger)
    if open_run is None:
        raise ValueError("no open factory run")
    record = {
        "kind": FACTORY_ABANDONED,
        "run_id": open_run[0]["run_id"],
        "declared_sha256": open_run[1],
        "reason": str(reason),
        "recorded_at": recorded_at or now_iso(),
    }
    appended, sha = ledger._append(record)
    return {"record": appended, "sha256": sha}


def _factory_classes(trials: list[dict]) -> dict | None:
    """{class: {trials, tested, selected}} of one factory result; None when its trials carry no class."""
    if not any(t.get("class") for t in trials):
        return None
    out: dict[str, dict] = {}
    for t in trials:
        c = out.setdefault(t.get("class") or "unclassed", {"trials": 0, "tested": 0, "selected": 0})
        c["trials"] += 1
        c["tested"] += t["status"] == "tested"
        c["selected"] += bool(t["selected"])
    return dict(sorted(out.items()))


def _factory_live(ledger: Ledger, trials: list[dict]) -> dict:
    """Live verdicts on the ledger: how many candidates were sent live and looked at, how the looks came out, and
    which of them a nightly receipt has witnessed."""
    forward = factory_forward_index(ledger)
    witness = {w["forward_sha256"]: w for w in ledger.of_kind(FACTORY_FORWARD_WITNESS)}
    selected = {t["trial_id"] for t in trials if t.get("selected")}
    class_of = {t["trial_id"]: t.get("class") or "unclassed" for t in trials}
    retirement = _factory_retirement(ledger, forward)
    by_class: dict[str, dict] = {}
    for r in forward.values():
        c = by_class.setdefault(class_of[r["trial_id"]], {"looked": 0, "passed": 0, "failed": 0, "underpowered": 0})
        c["looked"] += 1
        c[{"pass": "passed", "fail": "failed"}.get(r["verdict"], "underpowered")] += 1
    return {
        "looked": len(forward),
        "passed": sum(r["verdict"] == "pass" for r in forward.values()),
        "failed": sum(r["verdict"] == "fail" for r in forward.values()),
        "underpowered": sum(r["verdict"] == "underpowered" for r in forward.values()),
        "witnessed": sum(sha in witness for sha in forward),
        "unwitnessed": sum(sha not in witness for sha in forward),
        "looked_not_selected_in_run": sum(r["trial_id"] not in selected for r in forward.values()),
        "lapsed": retirement["lapsed"],   # None = unknown: a passed verdict no retirement reading covers (#1163)
        "retirement": retirement["detail"],
        "by_class": dict(sorted(by_class.items())),   # feature class of the trial (factory 3); "unclassed" before classes
        "verdicts": [
            {"run_id": r["run_id"], "trial_id": r["trial_id"], "verdict": r["verdict"], "n": r["n"],
             "lower_bound": r["lower_bound"], "looked_at": r["looked_at"], "slot": r["slot"]["trial_id"],
             "look_sha256": r["look_sha256"], "arrived_at": r["recorded_at"],
             "witness": ({"status": "witnessed", "receipt_session": witness[sha]["receipt"]["session"],
                          "receipt_head_sha256": witness[sha]["receipt"]["head_sha256"],
                          "witnessed_at": witness[sha]["witnessed_at"]}
                         if sha in witness else {"status": "unwitnessed"}),
             "retirement": retirement["by_verdict"].get(sha)}   # None for a verdict that did not pass: nothing to retire
            for sha, r in forward.items()
        ],
        "note": "a pass is one forward look at alpha / k of its slot family; candidates still recording are not on this "
                "ledger; an unwitnessed verdict has not been matched to a nightly receipt and is not independently confirmed",
        "prescreen": _factory_prescreen(ledger),
    }


def _factory_prescreen(ledger: Ledger) -> dict:
    """Older-data pre-screens on the ledger: registered, looked at, how they came out, what each store has left."""
    registered, looks = ledger.of_kind(FACTORY_PRESCREEN_REGISTERED), ledger.of_kind(FACTORY_PRESCREEN)
    stores: dict[str, int] = {}
    for r in registered:
        stores[r["store"]["id"]] = stores.get(r["store"]["id"], 0) + 1
    looked = {r["registered_sha256"] for r in looks}
    return {
        "registered": len(registered),
        "registered_not_looked": sum(ledger.line_sha(r["seq"]) not in looked for r in registered),
        "looked": len(looks),
        "passed": sum(r["verdict"] == "pass" for r in looks),
        "failed": sum(r["verdict"] == "fail" for r in looks),
        "underpowered": sum(r["verdict"] == "underpowered" for r in looks),
        "stores": {k: {"registered": n, "left": PRESCREEN_MAX_LOOKS - n} for k, n in sorted(stores.items())},
        "verdicts": [
            {"run_id": r["run_id"], "trial_id": r["trial_id"], "verdict": r["verdict"], "n": r["n"],
             "lower_bound": r["lower_bound"], "excess_lower_bound": r["excess_lower_bound"],
             "trimmed_mean_net": r["trimmed_mean_net"], "store": r["store"]["id"], "looked_at": r["looked_at"]}
            for r in looks
        ],
        "evidence": PRESCREEN_EVIDENCE,
        "note": "a pass held on older sessions the factory never read but another search has; it earns a live slot "
                "and is not the live test",
    }


def summarize_factory(ledger: Ledger) -> dict:
    """Files-only status of a factory ledger: every run and every candidate it ever declared."""
    results = ledger.of_kind(FACTORY_RESULT)
    trials = [t for r in results for t in r["trials"]]
    open_run = factory_open_run(ledger)
    return {
        "ledger_id": ledger.genesis["ledger_id"],
        "program": FACTORY_PROGRAM,
        "head_sha256": ledger.head,
        "records": len(ledger.records),
        "runs_declared": len(ledger.of_kind(FACTORY_DECLARED)),
        "runs_recorded": len(results),
        "runs_abandoned": len(ledger.of_kind(FACTORY_ABANDONED)),
        "run_open": open_run[0]["run_id"] if open_run else None,
        "candidates_declared": declared_trial_count(ledger),
        "candidates_measured": len(trials),
        "candidates_tested": sum(t["status"] == "tested" for t in trials),
        "candidates_selected": sum(bool(t["selected"]) for t in trials),
        "live": _factory_live(ledger, trials),
        "runs": [
            {"run_id": r["run_id"], "trial_count": r["trial_count"], "tested": r["tested_count"],
             "selected": r["selected_count"], "critical_t": (r.get("max_t") or {}).get("critical_t"),
             # fire-overlap clusters (factory 2); None for a run recorded before they existed
             "clusters": len({t["cluster"] for t in r["trials"] if t.get("cluster")}) or None,
             "representatives_selected": sum(bool(t.get("representative") and t["selected"]) for t in r["trials"]),
             # feature classes (factory 3); None for a run recorded before trials carried a class
             "classes": _factory_classes(r["trials"])}
            for r in results
        ],
        "error_control": (
            "per run: Westfall-Young step-down max-T over the run's tested trials at its "
            "run-file alpha; across runs: none claimed (ranking only, every run counted); "
            "the evidence is forward live recording"
        ),
        "spending": FACTORY_SPENDING,
        "promotion_allowed": False,
    }


def summarize(ledger: Ledger) -> dict:
    """Files-only status: runs, trials, alpha spent, discoveries, family yields."""
    ledger.verify()
    if ledger.is_factory:
        return summarize_factory(ledger)
    results = ledger.trial_results()
    outcomes = ledger.outcomes()["families"]
    return {
        "ledger_id": ledger.genesis["ledger_id"],
        "head_sha256": ledger.head,
        "records": len(ledger.records),
        "q": ledger.q,
        "runs_allocated": len(ledger.allocations()),
        "runs_recorded": len(ledger.of_kind("run_result")),
        "runs_abandoned": len(ledger.of_kind("abandoned")),
        "alpha_spent": ledger.alpha_spent(),
        "alpha_remaining": ledger.q - ledger.alpha_spent(),
        "trials": len(results),
        "trials_by_status": {s: sum(t["status"] == s for t in results) for s in STATUSES},
        "discoveries": sum(t["selected"] for t in results),
        "holdout_survivors": sum(t["holdout_outcome"] == "survived" for t in results),
        "forward_verdicts": {
            o: sum(v["outcome"] == o for v in ledger.of_kind("forward_outcome"))
            for o in FORWARD_OUTCOMES
        },
        "forward_unscored": sum(
            not v["scored"] for v in ledger.of_kind("forward_outcome")
        ),
        "overfit_gates": {
            r: sum(g["result"] == r for g in ledger.of_kind(OVERFIT_GATE_KIND))
            for r in OVERFIT_GATE_RESULTS
        },
        "families": {
            key: {**stats, "trials": stats["successes"] + stats["failures"]}
            for key, stats in sorted(outcomes.items())
        },
        "error_control": (
            f"P(any false discovery over every run) <= sum_k alpha_k < q = {ledger.q} "
            "(Holm per run, arbitrary dependence); nominal: assumes valid null "
            "p-values, and the block-permutation null is ~7% at 5% when its block "
            "cap binds in small samples"
        ),
        "promotion_allowed": False,
    }


def allocation_counts(allocation: dict) -> dict[str, int]:
    return {
        key: arm.get("count", 0) for key, arm in allocation["record"]["arms"].items()
    }


# --- synthetic dry runs -------------------------------------------------------------

SYNTHETIC_TARGETS = ("T1", "T2")
SYNTHETIC_CLASSES = ("alpha", "beta", "gamma")
SYNTHETIC_OWN = "T1|chg1"  # T1's own change: a self_lag feature for T1's family


def synthetic_catalog(per_class: int = 6) -> Catalog:
    """Three feature classes x two targets at horizon 1, plus T1's own change."""
    features = [f"{cls}{i}|x" for cls in SYNTHETIC_CLASSES for i in range(1, per_class + 1)]
    classes = [(f, f.split("|")[0].rstrip("0123456789")) for f in features]
    features.append(SYNTHETIC_OWN)
    classes.append((SYNTHETIC_OWN, "own"))
    families = tuple(f"{t}|change|fwd1" for t in SYNTHETIC_TARGETS)
    catalog = Catalog(
        families=families,
        features=tuple(features),
        classes=tuple(classes),
        self_lag=(("T1|change|fwd1", SYNTHETIC_OWN),),
    )
    catalog.validate()
    return catalog


@dataclass(frozen=True)
class Epoch:
    features: pd.DataFrame
    levels: pd.DataFrame
    windows: dict


def synthetic_epoch(
    catalog: Catalog,
    epoch: int,
    *,
    seed: int = 20260926,
    planted: tuple[str, str] | None = ("alpha", "T1"),
    effect: float = 0.5,
    sessions: int = 300,
    discovery: int = 200,
) -> Epoch:
    """A fresh, disjoint block of business days (new data arriving for run ``epoch``).

    Every class's features share a class factor (so trials inside a run are
    dependent). With ``planted=(cls, target)``, that class's factor drives the
    target's next-session change; everything else is pure noise.
    """
    rng = np.random.default_rng([seed, epoch])
    first = pd.Timestamp("2000-01-03") + pd.offsets.BDay(epoch * (sessions + 10))
    index = pd.bdate_range(first, periods=sessions, tz="UTC")
    factors = {cls: rng.normal(size=sessions) for cls in SYNTHETIC_CLASSES}
    columns = {}
    for feature, cls in catalog.classes:
        if feature == SYNTHETIC_OWN:
            continue
        columns[feature] = factors[cls] + 0.5 * rng.normal(size=sessions)
    increments = {t: rng.normal(size=sessions) for t in SYNTHETIC_TARGETS}
    if planted is not None:
        cls, target = planted
        # the level moves from session t to t+1 by effect * factor_t + noise
        increments[target][1:] += effect * factors[cls][:-1]
    levels = pd.DataFrame(
        {t: 100 + np.cumsum(increments[t]) for t in SYNTHETIC_TARGETS}, index=index
    )
    own = levels["T1"].diff()
    own.iloc[0] = np.nan
    columns[SYNTHETIC_OWN] = own.to_numpy()
    features = pd.DataFrame(columns, index=index)[list(catalog.features)]
    windows = {
        "start": index[0].isoformat(),
        "split": index[discovery].isoformat(),
        "end": (index[-1] + pd.Timedelta(days=1)).isoformat(),
    }
    return Epoch(features=features, levels=levels, windows=windows)


def run_synthetic_step(
    ledger: Ledger,
    catalog: Catalog,
    policy: Policy,
    epoch: Epoch,
    output: str | Path,
    *,
    run_id: str,
    perms_cap: int | None = None,
    seed: int = 20260926,
    recorded_at: str | None = None,
) -> dict:
    """allocate -> protocol -> rows -> contract run (files) -> ledger result.

    Permutations follow the run's Holm first step (:func:`default_perms`, 10x
    margin). With ``perms_cap=None`` a run the cap cannot resolve is abandoned
    (its alpha stays spent) and :class:`PermutationBudgetError` is raised. An
    explicit ``perms_cap`` opts into a cheaper, possibly resolution-limited
    synthetic run: the count is clipped to it and the run is recorded with its
    ``min_attainable_p`` (and ``resolution_limited`` when it cannot reach
    ``alpha_k / m``).
    """
    allocation = allocate(
        ledger, catalog, policy, run_id=run_id, windows=epoch.windows, recorded_at=recorded_at
    )
    try:
        perms = default_perms(allocation, cap=PERMS_CAP if perms_cap is None else perms_cap)
    except PermutationBudgetError as exc:
        if perms_cap is None:
            abandon(ledger, f"permutation budget: {exc}", recorded_at=recorded_at)
            raise
        perms = perms_cap
    protocol = protocol_for_allocation(
        allocation,
        origin="synthetic_fixture",
        sampling="horizon_spaced",
        step=1,
        perms=perms,
        seed=seed,
        statistic="pearson",
    )
    rows = {
        window: {
            family: build_family_rows(
                protocol,
                epoch.features,
                epoch.levels[family.split("|")[0]],
                int(family.rsplit("fwd", 1)[1]),
                window,
                label="change",
            )
            for family in protocol.families
        }
        for window in ("discovery", "holdout")
    }
    output = Path(output)
    result = run_proof(protocol, rows["discovery"], rows["holdout"], output)
    frozen = json.loads((output / "discovery-frozen.json").read_text(encoding="utf-8"))
    recorded = record_run(ledger, frozen, result, recorded_at=recorded_at)
    return {"allocation": allocation, "result": recorded}


def run_synthetic_dry_runs(
    output: str | Path,
    *,
    runs: int = 2,
    planted: tuple[str, str] | None = ("alpha", "T1"),
    policy: Policy | None = None,
    q: float = MAX_Q,
    seed: int = 20260926,
    perms_cap: int | None = None,
) -> dict:
    """Consecutive synthetic dry runs on one new ledger in a new directory.

    ``perms_cap`` as in :func:`run_synthetic_step` (None: strict, 10x margin).
    """
    output = Path(output)
    output.mkdir(parents=True, exist_ok=False)
    catalog = synthetic_catalog()
    policy = policy or Policy(budget=21, floor=1, seed=seed)
    ledger = Ledger.create(
        output / "ledger.jsonl",
        catalog=catalog,
        anchor=output / "ledger.anchor.jsonl",
        ledger_id=f"s11-synthetic-{seed}",
        q=q,
    )
    steps = []
    for k in range(1, runs + 1):
        epoch = synthetic_epoch(catalog, k, seed=seed, planted=planted)
        step = run_synthetic_step(
            ledger,
            catalog,
            policy,
            epoch,
            output / f"run-{k:02d}",
            run_id=f"s11-synthetic-{seed}-run{k:02d}",
            perms_cap=perms_cap,
            seed=seed,
        )
        steps.append(
            {
                "run_id": step["allocation"]["record"]["run_id"],
                "alpha": step["allocation"]["record"]["alpha"],
                "counts": allocation_counts(step["allocation"]),
                "p_best": {
                    key: arm.get("p_best")
                    for key, arm in step["allocation"]["record"]["arms"].items()
                },
                "selected": step["result"]["record"]["selected"],
                "survived": step["result"]["record"]["survived"],
                "resolution_limited": step["result"]["record"]["resolution_limited"],
                "min_attainable_p": step["result"]["record"]["min_attainable_p"],
            }
        )
    summary = {"steps": steps, "ledger": summarize(ledger), "planted": planted}
    with (output / "summary.json").open("x", encoding="utf-8") as stream:
        json.dump(summary, stream, indent=2, sort_keys=True, allow_nan=False)
    return summary
