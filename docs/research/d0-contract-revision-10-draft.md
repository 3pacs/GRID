# D0 contract revision 10 (D1 on the forward window): DRAFT, unsigned

Drafted 2026-12-12 by the research owner (Claude), on the operator's rulings on #1129:
- "Park it, go forward" (historical D1);
- "Yes, all three" (items 2, 7 and 8 of `docs/research/d1-forward-readiness-plan-v0.md`);
- "Yes, use SIC codes" (the sector source, which supersedes item 7's Tiingo sector).

The machine-readable form is `d0-contract-revision-10-draft.json`, sha256 `c47cd229bb2609e92ff1ecf35cb9a11171bc36bd2606d63c1b8ba5d4486ac825`. It is a set of anchored replacements against the signed revision 9 body, pinned at `ef7c3ff5830d0ee6322991cc509833009b8ad66ad29f8d355ef488cf15072590`. `tests/test_d0_contract_revision10_draft.py` checks that it applies mechanically, changes only what it names, and only adds text to §5 and §9.

## What it changes
- **§10.9, new, with 12 rules.** Forward D1 is a new registration, D1-F1-FWD and D1-F2-FWD, and historical D1 stays parked. The section also sets:
  - a burn-in of at least 61 sessions, then the window from W₀;
  - inputs proven by D through durable-visibility receipts (`docs/research/d1-forward-visibility-receipts-v0.md`), with one 10 % limit over all input exclusions;
  - per-family burn-in, final span, window-open receipt and W₀;
  - sector from the 8-K header's SIC code, through a fixed SIC-to-Select-Sector-ETF table. Six clean code groups are carved out. The measured share that maps elsewhere (about one in five of 308 S&P 500 companies) is stated, with examples, and accepted. A missing or unmapped SIC makes the event `EXCLUDED_INPUT`, which is counted. This needs no paid upgrade and no new timer;
  - one tier, with breakpoints from burn-in strengths, and input prices from the same raw bars adjusted back from day 0 for splits and dividends;
  - window and final-span membership by day 0, when a horizon counts as matured, exactly which events a look reads, and when a family's verdict is taken;
  - the zero day-0 move and event weeks;
  - a power gate from §5.3's placeholder variances, used as a count trigger for the one look (n_T ≥ 644, 156-week cap);
  - outcome prices read from raw Tiingo bars as total returns;
  - revision 9's rules on the forward window, with rule 4's class order, 10 % denominator and per-cell counts restated for it;
  - the frozen spec's forward entries;
  - the earlier collector plans superseded;
  - what the revision does not do.
- **§5 and §9.** Pointer sentences are added to §5. Two gap rows are added to §9: G16, the forward stores, receipts and producers, and G17, the sector.

## How it is applied
1. **Independent review.** An independent reviewer session under §10.7 accepts this draft at an exact head.
2. **The operator's go is an SSH signature.** The operator signs `docs/research/d0-contract-revision-10.statement` under the namespace `grid-d0-contract`. The statement names this draft's sha256 and the revision 9 body pin. An edit to the draft changes its sha256, so the statement must then be re-made and re-signed.
3. **Applying.** The research owner applies the draft and fills its placeholders. The research owner then re-pins the body hash and does the items in `at_signing_not_in_this_draft`.

No agent signs the statement, creates a key or edits `allowed_signers`. Signing approves no DDL, timer, collector run or burn-in. Each of those is its own approval.
