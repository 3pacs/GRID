# Company list: S&P 500 members on any date, on permanent ids

Code: `analysis/company_list.py`, `ingestion/sp500_sector_history.py`, `ingestion/member_earnings_backfill.py`.
Tests: the three files of the same names under `tests/`. Issue: #1210. It reads no database and holds no price.

One call answers "members on date D, with sector and price file":

```python
from analysis.company_list import CompanyList
cl = CompanyList("/path/to/built/list")
cl.members("2014-06-02")            # one row per member
cl.earnings("BBT", "2014-06-02")    # that company's Item 2.02 filings made while it was a member, and the days not covered
cl.company_filings("BBT", "2014-06-02")   # every filing held for its filers, in or out of the index
cl.last_known()                     # the last members the list can prove, with their day
```

Each row has `symbol`, `status`, `perma`, `basis`, `cik`, `sec_cik`, `price_file`, `file_first`, `file_last`, `sector`,
`sector_seen` and `sector_status`. `price_file` is set only when `status` is `RESOLVED`; it is the path inside a
`smallcap_universe` panel generation. `RESOLVED` covers the file's interval: **a day inside it can still lack a bar**, so a
study checks its own days. `sec_cik` is another filer that SEC data has under the symbol that day, when there is one.
**A study must drop or report every other status, never fill it in.** The module's docstring defines each status and
the two routes (SEC filings, and the index's own change log) that tie a symbol to a file.

## How a list is made

1. `company_list files`: Tiingo's company list and the current panel generation become ids, labels and dates.
2. `company_list build` without `--acceptance`: this gives the members' filer numbers.
3. `member_earnings_backfill` for the years `edgar_acceptance_backfill` does not hold (2010 and 2011), using list 2.
4. `sp500_sector_history fetch`, then `extract`: one version of the Wikipedia member page a month.
5. `company_list build` again with `--sectors` and both `--acceptance` files, each with the filing days it was asked
   for and the filers it was cut to (`all`, or the list of step 2). The output directory must be new.

`summary.json` records the sha256 of every input and output, and `CompanyList` refuses a list whose files changed.
Built lists, Tiingo's list, sector labels and filings stay outside the repository.

`company_list explain` shows what each route saw for `SYMBOL:DAY`. Use it before calling a refusal a bug.

## What a caller must know

- **It is not proof of what was known on D.** It is built today from later renames and each file's last day. It says
  which company a symbol was. It is not an admitted D1 input.
- **It stops where its sources do.** The last day is the earlier of the member history's last row and the last priced
  day. `members` refuses a later one.
- **A ticker is followed only inside one stay.** A rename in the log counts when it joins two stays in the index. Others
  are listed in `summary.json` under `renames_not_joining_stays`.
- **Tiingo's gaps are not random.** Many members that ended before 2016 have no price file, so early years lean
  towards companies that survived. `summary.json` gives the covered share for each year; report it with any result.
- **One share class per company.** Tiingo's list has one entry for most companies with two classes in the index.
  The other class is refused (`SHARED_FILE` or `NO_ID`) and never given the first class's prices.
- **Mergers.** A price file keeps one company's early history under a later parent's ticker, and it need not be the
  side you expect: Tiingo's DD file starts with old DuPont's prices, not Dow Chemical's. `Resolver._filer` refuses
  such days as `UNSURE_HISTORY` instead of picking a side. Two ids for one company count as one only when the same filer
  owns both files.
- **Sectors** are monthly and come from a hand-edited page. A label is used from the day it was public, and one older
  than 100 days reads `STALE`. Before the first label the answer is `NONE_YET`, never a later label.
- **Earnings nights** are 8-K acceptance times with Item 2.02. A company that gave results by press release first and
  filed later is placed on the filing's night. An `intraday` filing has no night. `not_covered` lists the member days no
  file was asked about (2026 so far): no filing there means unknown, not no earnings.

## What the build of 2026-12-29 covers

Built from Tiingo's list of 2026-11-19 and panel generation `g-55610e7331c3126c`. Members with a price file, of
about 500, on 1 January:

| 2010 | 2012 | 2014 | 2016 | 2018 | 2020 | 2022 | 2024 | 2026 |
|---|---|---|---|---|---|---|---|---|
| 433 | 450 | 467 | 475 | 493 | 495 | 496 | 499 | 498 |

Of the seven tickers in #1210, FB, BK, MMC, PARA and BBT resolve to the member by both routes. GENZ and LSI name the
right filer but have no price file: Tiingo's list has no entry for old Genzyme or for LSI Corporation. A study that
needs their prices needs another source. PARA's last member day (2025-08-07) is after its file's last bar.
