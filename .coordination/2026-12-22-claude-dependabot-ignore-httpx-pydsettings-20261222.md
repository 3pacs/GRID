# 2026-12-22 claude: Dependabot ignores for httpx and pydantic-settings

- Owner decision 2026-12-22 (milestone digest item 2): close #1776 and #1780 with Dependabot ignores.
- `.github/dependabot.yml`: ignore `pydantic-settings>=2.16` (2.16.0+ requires Python >=3.11) and `httpx>=0.29` (the 0.29 floor did not resolve on Python 3.10.12 in CI, #1776 review).
- Both packages are already pinned in `deploy/python314/constraints-3.14.txt`, so the lock-advisories scan still covers them.
- Requirement floors are unchanged.
