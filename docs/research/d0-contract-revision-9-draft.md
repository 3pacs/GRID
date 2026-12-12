# D0 contract revision 9 (the G15 route for D1 price-only closes, the listing-venue rule, and D1 universe refusals): DRAFT, unsigned

The research owner (Claude) drafted this on 2026-12-11, on four operator rulings on #1129 (three of that day, one of
2026-12-12):
- on G15: "go with both recommendations";
- on the two open G3 questions: "Yes, all three". The third item of that ruling is G13's and is not in this draft;
- on a fourth source for the venue rule: "Yes, add 10-K covers";
- on 2026-12-12, on events whose ticker is on a contested `security_master` row: "Yes, exclude them".

One signature applies all four. The machine-readable form is `d0-contract-revision-9-draft.json`. The signed revision 8 body stays
pinned and is not edited. This draft is a set of anchored replacements that apply mechanically to that body, as revisions
7 and 8 were.

## Why

Revision 2 of the G15 price-only exception (`d0-g15-price-exception-v0.md`, merged in #1645) left two questions for the
operator:

1. **§5.4 and §8 beside §5.1.** Both sections require clock-2 (first availability) and clock-4 (durable visibility)
   receipts. G15 cannot provide either for a historical close. Yet §5.1 names G15 "the only route to a judged historical D1
   result". As written, a qualified G15 exception could never produce a §5.4 verdict or an admission.
2. **OTC scope.** The exception argues from the exchange's official closing print. The G3 universe can hold companies
   that traded over the counter at the event, and GRID had no point-in-time venue source.

The operator accepted both recommendations:

- **Ruling 1.** For price-only closes, G15's checks stand in place of the clock-2 and clock-4 receipts. Those checks are
  the pinned generation snapshot, the per-request window fence and the agreement checks.
- **Ruling 2.** OTC names are excluded by a venue rule built from SEC EDGAR listing filings. The exception is not widened
  to OTC closes.
- **Ruling 2, fourth source.** The rule first read three sources: Form 8-A12B, Form 25 / 25-NSE, and the 8-K cover's
  12(b) table from 2019-05-02. Without an earlier cover, companies listed before EDGAR were UNKNOWN and refused for
  2012–2018. The operator added the 10-K cover's 12(b) table from 2010 ("Yes, add 10-K covers"), with these conditions:
  - only covers of 10-Ks accepted before the event are read;
  - a cover sets the exchanges as of its acceptance, a later 8-A12B, Form 25 or 8-K cover overrides it, and an older
    cover never overrides a later filing;
  - an unreadable cover, or one with no 12(b) table, leaves the state unknown, never listed;
  - "None" or an OTC-only cover means not listed.

  A 10-K/A counts only if it can be shown to state the 12(b) classes as of its own acceptance. Nothing shows that, so
  amendments are not read. A 10-K cover moves the state but is never proof of kind (b) below. A later 10-K cover voids
  an 8-K proof unless it says the same ("None", or the common over the counter only). Its measured effect is in the
  G15 design doc §3.7.

  Listing, removal and registration-change filings (amendments included) split each company's filings into stretches:
  before the first, between two, and after the last. Only two covers are read in each stretch: the first 8-K cover
  and the first 10-K or 10-KT cover. So a later 8-K cover overrides a 10-K cover only when it is the stretch's first
  8-K; a cover not read overrides nothing. Where the unread cover would have refused the company, this leans toward
  a wrong listing, as in limit 1; where it would have listed it, toward refusal (G15 design doc §2.9, limits 1 and 5).

The G3 universe left two questions open. The first was which of its refusals count toward the 10 % exclusion limit of
§5.4 rule 1. The second was whether its identity rule may use facts dated after the acceptance, which §7.7 bars. The
operator decided both:

- **Ruling A.** Refusals split into two kinds:
  - (a) missing data, which counts as an exclusion;
  - (b) provably not a member, where filings before the acceptance show no exchange-listed common equity. These events
    are outside the universe. The draft takes "per the venue rule" strictly. The proof is an 8-K cover saying "None"
    or showing the common only over the counter, with nothing listed or registered open before it and no listing
    filing of any kind after it before the acceptance (an empty table is not proof). A state emptied by a Form 25 is
    not proof, because the rule's state can miss a listing made before EDGAR, and in an exchange transfer the Form 25
    often comes first (reviews of #1671).

  No evidence either way is (a), and (b) is never assumed.
- **Ruling B.** One sealed, pinned run counts the events whose filer-to-price-file link depends on facts after the
  acceptance. Those events are excluded and counted as (a), with no separate threshold. If a cell goes over 10 %, the
  family is HOLD, and a point-in-time identity rebuild is proposed, not built. Its checks look only at the filers
  whose link resolved; a co-registrant that did not resolve can owe that to later facts too, which goes uncounted.
- **Ruling C (2026-12-12).** An event whose link rests on a contested (conflict-flagged) `security_master` ticker row
  is also excluded as (a): the export chose that stretch's primary holder with facts that can postdate the event. G3
  settles a file's owner on its last traded day, so the check covers any contested row, on the file's ticker or on
  another ticker with a file held by any filer of the event (resolved or not), open on or after the session before
  the acceptance. The count under this revision is the second run (`g3_refusals_run2.result.json`, at the
  merge commit of #1676): 70.0 % and 46.2 % for D1-F1 (development, holdout), 85.6 % and 73.6 % for D1-F2,
  every family HOLD. The first run (2b2b4d50, #1674) predates
  ruling C and stays on record. Ticker windows not split by silences stay disclosed: links that rest on them
  can still go uncounted.

## What changes in the contract

| Where | Change |
|---|---|
| Title and header rows | The revision label becomes 9. The research-owner row records the operator's signature and the reviewed head. Placeholders: `{SIGNED_AT}`, `{REVIEWED_HEAD}`, `{OPERATOR_SIG_SHA256}` |
| §5.1, universe | A historical D1 look reads only companies the G15 venue rule shows registered on a US national securities exchange through the event's price request. Every other event is refused and counted |
| §5.1, G15 route | One added sentence. Once G15 is qualified, the prices it covers are read under it, not under `PROXY_EOD_BY_DEADLINE`. Its checks stand in place of their clock-2 and clock-4 receipts, those clocks stay unknown, and its forbidden claims bind every result |
| §5.4 | One added sentence. A historical D1 result enters the verdict table when its price inputs are read under a qualified G15 exception and its every other input has clocks 2, 3 and 4 shown by D |
| §5.4 rule 1 | One added sentence pointing to §10.8 rules 4 and 5 for which D1 refusals count as exclusions |
| §8 | One added paragraph. For a D1 price input read under a qualified G15 exception, the exception's checks stand in place of the first-availability receipt and the durable-visibility status |
| §10.8 (new) | The rulings; the three checks; the venue rule; the two kinds of refusal (rule 4); the identity look-ahead exclusion and what its run may read (rule 5); what the revision does not do |

## What does not change

- Sections 1 to 4, 6 and 7, byte for byte. §7.7 already says a span the event date cannot resolve is excluded; rule 5
  applies that to identity.
- Every rule in §5 and §8 except the sentences named above.
- §9 and §10 to §10.7.
- The frozen admission spec and its pin, the typed G15 closure shape (`qualified_by: reviewer`), `VERIFIER_ACCEPTED` and
  `allowed_signers`.

No outcome has been read, no clock is backfilled, and nothing is admitted or qualified.

## Still needed before any D1 admission (not in this revision)

The admission code refuses an input whose durable-visibility clock applies. `d0_admission.input_errors` and the G14
verifier do this, and `tiingo.eod_incl_delisted` carries a clock-4 status line, which qualifies nothing. Honouring the
§8 paragraph this revision adds needs a separate code change, reviewed on its own, that recognises a price input read
under a qualified G15 exception. Until that change exists, no D1 price input can be `ADMITTED`, even after this revision
is applied. The draft lists this under `needed_before_any_d1_admission_not_in_this_revision`.
`tests/test_d0_contract_revision9_draft.py` checks each of these.

## How it is applied

The steps, in this order:

1. **Source review.** This draft is reviewed with the G15 revision 3 pull request. That review is a source review, not
   §10.7's independent review.
2. **The operator's go is an SSH signature.** The operator signs `docs/research/d0-contract-revision-9.statement` with the
   operator key, under the namespace `grid-d0-contract`:
   - the statement names this draft's sha256 and the revision 8 body pin;
   - an edit to the draft changes its sha256, so the statement must then be re-made and re-signed;
   - a test checks that the statement still names the committed draft.
3. **Independent review.** An independent reviewer session under §10.7 accepts this draft at an exact head. This must be a
   separately started Claude Code session, not a subagent of an author's session.
4. **Applying.** The research owner then applies the draft and fills the placeholders. The owner re-pins the body hash in
   `analysis/d0_manifest.py` and the manifest, and does the items in `at_signing_not_in_this_draft`.

No agent signs the statement, creates a key or edits `allowed_signers`. Verifying the signature needs the operator's
public key. The operator adds that key in their own commit.
