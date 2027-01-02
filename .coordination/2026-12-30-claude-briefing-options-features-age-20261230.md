# 2026-12-30 claude: old options features leave the hourly briefing

- **Branch:** `claude/briefing-options-features-age-20261230`, base `main`.
- **Why:** #1985 put a 5-day limit on readers of `options_daily_signals`. The briefing also reads options features (`aapl_total_oi`, `nvda_iv_atm` and so on) from `resolved_series`, which Schwab days never reach. Briefing 6286 of 2026-12-30 09:17 UTC listed 11 open-interest figures from 2026-11-19.
- **What changed:** `store/options_age.py` names the options feature endings and says when one has aged out. `ollama/market_briefing.py` leaves those out where it loads the features, so the model's input, the data summary and the saved snapshot agree. Other features keep their dates and are not aged. The recorded hash of `ollama/market_briefing.py` in `oct25-native-compatibility.yml` is updated.
- **Verified:** the new briefing test fails on the old code. A second test fails when the puller writes an options feature that the list lacks.
- **Left:** `intelligence/adapters/feature_adapter.py` and Oracle's feature read use 30-day windows, so an options feature 6 to 30 days old can still count there. Changing that changes Oracle's inputs and needs its own decision. grid-intelligence needs an activation for this change.
