# 2026-12-29: conviction lean tests follow the advisory stress test

- **Agent:** Claude (web)
- **Branch:** `claude/lean-test-advisory-stress-20261229`
- **Base:** `fb2b7dd6`
- **Problem:** `main` fails two tests in `tests/test_conviction_lean_vs_ticket.py`. #1936 added them expecting a missing stress test to block; #1920 made that check advisory on purpose. The two crossed.
- **Changed:** tests only. Both expectations follow #1920. The second also checks that the verdict equals the normal run's, that the reasons say "not stress-tested", and that no ticket is issued. A new test fails the pattern check on a call that otherwise gets a ticket, and expects `no_trade`, no ticket and a visible lean.
- **Verified:** 20 passed in that file. Making `pattern_library` advisory fails the new test; making the stress test required again fails the two updated ones.
- **Left:** CI, Codex's accept, the coordinator's ACK and Anik's word. Open pull requests need a fresh run after it merges.
