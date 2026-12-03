# Grading reads pooled settled closes, never one source alone and never live

A prediction's **Realized outcome** is graded only from stored **Settled closes**. Each source (Tiingo, yfinance) is read separately, every vintage is put on the entry's split basis, and the date is refused as **No data** ("sources disagree") when the sources still differ by more than 0.05% after that. We chose this over trusting the first source that has a close, and over falling back to a live fetch, because a silent pick or a live read cannot be reproduced at the grading instant: a later reader could not tell which price the **Verdict** stood on, or whether it was known then.

## Considered Options

- **First source wins (Tiingo, then yfinance)**: the oracle's rule until `oracle_expiry_close_v3`. Simple, and grades more predictions, but a wrong Tiingo or yfinance print becomes a Verdict with nothing to flag it.
- **Live fetch when the store has no close**: the legacy signal meter's fallback. Rejected: it cannot fail closed, and the price it reads was not known at the grading instant.
- **Check agreement on raw values, then rebase**: what `read_completed_closes` pooling does. Rejected: a yfinance close pulled after a split differs from Tiingo's as-traded close by the split ratio, so every such date would read as a disagreement.

## Consequences

- Some predictions that a single source could grade become No data; the count is reported when v3 is run as a **Rescore**, before live grading switches to it.
- Missing closes are fixed by the pullers, never by the grader.
