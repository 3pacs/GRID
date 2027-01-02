# 2027-01-02 · Claude · expire the old grades of signals that name no direction

- Branch `claude/undirected-grades-20270102`, base `31f5a4875`.
- Why: until #421 (2026-09-10) the scorer stored signals it could not read as WRONG. 253,455 such rows remain
  (238,702 off-exchange, 7,175 neutral WSB, 4,729 lobbying, 2,180 legislative, 669 others), and trust and win rates
  count them as misses. None was graded since that fix. All are past the age limit at which the scorer expires a signal.
- Changed: new `scripts/expire_undirected_grades.py` gives those rows EXPIRED and no return, as the scorer does now. It
  uses the planning, evidence, receipt, write and undo of `regrade_stale_price_signals.py`, whose row check and undo now
  also handle a missing return.
- Changed: `trust_scorer` gives a feed that stores hits or misses but has no scored row left its prior and zero counts.
  Before, such a feed was skipped and kept the trust of grades that were gone. 556 feeds need this after the write.
- Measured read-only on 2027-01-02: no feed that keeps other grades moves by more than 0.05 in trust, and the same 530
  feeds pass `get_trusted_sources`. CORRECT goes from 25.3% to 34.8% of all stored grades.
- Verified: focused tests on PostgreSQL 16, one of which has the scorer and the script expire the same rows.
- Left: merge and deploy first, then a read-only dry run on production. The write needs Anik's own yes.
