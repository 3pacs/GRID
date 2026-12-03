# Grading reads settled closes anchored by Tiingo, never Yahoo alone and never live

A prediction's **Realized outcome** is graded only from stored **Settled closes**. Each source (Tiingo, yfinance) is read separately, every vintage is put on the entry's split basis, and the date is refused as **No data** ("sources disagree") when the sources still differ by more than 0.05% after that. Only a Tiingo close establishes a date: Tiingo's close is the price as traded, while a yfinance close carries whatever splits Yahoo had applied by the moment it was pulled, so a yfinance close corroborates a Tiingo close but never prices a date alone (No data, "split basis uncorroborated"). The price is the newest Tiingo close on the entry's split basis. We chose this over trusting the first source that has a close, and over falling back to a live fetch, because a silent pick or a live read cannot be reproduced at the grading instant: a later reader could not tell which price the **Verdict** stood on, or whether it was known then.

**Amended 2026-12-03.** The first wording said "never one source alone". It now says "never Yahoo alone", for consistency with the rule #1550 set for the signal evaluator (`evaluation/prices.CompletedCloseAccessor`), whose coverage cost Anik accepted ("Tiingo anchors"). A date with only a Tiingo close is graded; a date with only a yfinance close is not. The rule is `oracle_expiry_close_v3` in `evaluation/realized_outcomes.py`.

**Exemption, 2026-12-03 (Anik: "Yes, exempt them").** An instrument that cannot split has no split basis to establish: indices (`^`), futures (`=F`), FX pairs (`=X`), crypto pairs (`-USD`) and the ICE dollar index (`DX-Y.NYB`). Its newest close from any source prices the date, after the same rebase and agreement checks. The definition is one shared predicate, `store.observations.cannot_split` (the one #1554 uses for the completed-close readers, widened to crypto and DXY), not a list private to grading. A split recorded for such a symbol contradicts its shape, so the date is refused as No data ("split recorded for a non-splitting symbol"), whichever source has it, Tiingo included.

## Considered Options

- **First source wins (Tiingo, then yfinance)**: the oracle's live rule (`oracle_expiry_close_v2`, and `v2_1` since it moved into `evaluation/realized_outcomes.py`). Simple, and grades more predictions, but a wrong Tiingo or yfinance print becomes a Verdict with nothing to flag it.
- **Both sources required**: refuse any date one source lacks. Rejected: most single stocks are Tiingo-only, so most predictions would be No data.
- **Any single source prices a date**: pool whatever sources have it and refuse only on disagreement. Rejected: a lone yfinance close may already be divided for a split GRID had not recorded, and nothing would flag it.
- **Live fetch when the store has no close**: the legacy signal meter's fallback. Rejected: it cannot fail closed, and the price it reads was not known at the grading instant.
- **Check agreement on raw values, then rebase**: what `read_completed_closes` pooling does. Rejected: a yfinance close pulled after a split differs from Tiingo's as-traded close by the split ratio, so every such date would read as a disagreement.

## Consequences

- Some predictions that a single source could grade become No data, with the reason recorded (`sources_disagree`, `split_basis_uncorroborated`); the counts are reported per reason when v3 runs as a **Rescore**. Whether live grading switches to it is Anik's decision, after reading those counts.
- Instruments Tiingo does not serve but that cannot split (crypto, DXY, indices, futures, FX) are graded on their Yahoo close under the exemption above. Other instruments Tiingo does not serve (dotted non-US listings) are No data ("split basis uncorroborated"); the shadow counts show how many.
- Missing closes are fixed by the pullers, never by the grader.
