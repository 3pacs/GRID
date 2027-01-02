# 2027-01-02 · Claude · write down the paper size of a fly

- Branch `claude/paper-fly-size-20270102`, docs only.
- The owner chose about 3 % of the engine's initial paper capital for each paper fly instead of 10 % (vault D-b854, 2027-01-02).
- Changed: `docs/reference/SETUP_AGENTS.md` states the size the candidate routing must pass to `open_trade`. That routing is
  not built, so no code opens a paper fly today and nothing else needed a change.
- Checked with a seeded simulation (40,000 runs; +60 % at 25 %, else -15 %; kill at 5 % drawdown or 90 % capital from trade
  20): at 10 % size 92.5 % are killed by trade 20, at 3 % 11.8 %. By trade 80 it is 99.9 % and 59.3 %.
- Left: the drawdown guard itself, before a fly strategy has about 40 closed trades.
