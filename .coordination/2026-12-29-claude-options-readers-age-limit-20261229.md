# 2026-12-29 · Claude · one age limit for every "latest options row" reader

- Branch `claude/options-readers-age-limit-20261229`, stacked on #1973 (`claude/spy-options-reader-age-20261229`).
- Why: Schwab days are hidden from served and stored readers, so SPY's newest visible options row is from about
  2026-11-19. #1973 fixed four readers and listed 38 more entries that took that row at any age.
- Changed: new `store/options_age.py` (`options_floor`, 5 calendar days). 26 of the 38 entries now bind it, so an old
  row reads as no row and each caller's existing "no options data" path answers. Readers that price a past day
  (`trust_scorer`, `earnings_intel`, `oracle/publish.py`) count the limit back from that day, not from today.
- The other 12 entries were read and stay, with the reason beside each in `tests/test_options_reader_age_guard.py`:
  they return the row's date, their caller refuses an old day, or (`thesis_tracker`) their only caller is held.
  Two of those also changed: the Options page's market list is bounded, and the Dad score gives an old day no points.
- `ollama/market_briefing.py` is sealed by hash in `oct25-native-compatibility.yml`; its forward hash is re-recorded.
- `store/options_provenance.py` and the Schwab rule are unchanged.
- Left: `_get_spy_price_near` needs the limit in the change that lifts THESIS_SCORING_HELD.
