#!/bin/sh
# Record the research cards of the recent sessions, then post every run end not yet handed to the agent hub.
#
#   usage: d1_card_record_run.sh <python>
#
# Run by grid-d1-research-cards.service, inside the release tree the unit's gates checked, with PYTHONPATH set to
# it, GRID_D1_RUN_DIR set and the service's database settings loaded (docs/research/d1-forward-timers-v0.md §12).
#
# 0. The headers (GRID #1130). `analysis.d1_edgar_headers` reads clock 1 and the 8-K/A link from the stored
#    EDGAR headers of the same window, so the cards of step 1 carry them. It reads the collector's kept bytes and
#    records each verified header once. With --sec it fetches from SEC the pages whose kept bytes are missing or
#    wrong; the fetcher's rate is per process, so it does that only under the collector's own lock, and only when
#    no poll is due (20:05 to 03:59 New York: after the 19:45 closing poll, two hours before the 06:00 poll, which
#    takes the lock with -n and would skip its slot). At any other time (a hand start after a hand decide, a
#    Persistent catch-up at boot) it reads only the kept bytes and takes no lock. A failure here does not stop
#    the record: the cards then show clock 1 as unknown.
# 1. The record (GRID #1131 item 4). `analysis.d1_research_cards --record` replays the 8-Ks accepted from
#    D1_CARD_WINDOW_DAYS days ago (New York time, default 14) through today at the database clock, and appends to
#    the card record only the card versions that changed. A wide window costs nothing in the record: an unchanged
#    card writes no line. It picks up a session decided late by hand, and any later version or link of an event.
#    The command prints one run line and then one line per card; only the run line goes to the journal (the record
#    holds the cards).
# 2. The witness (review note 3 on #1747). `analysis.d1_card_record --witness` posts each OK run end that has no
#    delivery note through the agent-report wrapper (run id, run_end sha256, cards written; no ticker, card or
#    value). It runs even when step 1 failed, so an earlier run end still waiting is posted.
#
# Exit: 0 when every step succeeds; 2 when the record failed (whatever else did); 5 when the witness failed and
# the record did not (a post not confirmed by the wrapper's "sent" line stays pending and is posted by the next
# run); 6 when only the headers failed.
set -u
PY=${1:?usage: d1_card_record_run.sh <python>}
DAYS=${D1_CARD_WINDOW_DAYS-14}
case "$DAYS" in '' | *[!0-9]*) echo "D1_CARD_WINDOW_DAYS must be a whole number of days" >&2; exit 2 ;; esac
FROM=$(TZ=America/New_York date -d "$DAYS days ago" -I) || exit 2
TO=$(TZ=America/New_York date -d tomorrow -I) || exit 2
OUT=$(mktemp) || exit 2
trap 'rm -f "$OUT"' EXIT
LOCK=${D1_EDGAR_COLLECTOR_LOCK-/tmp/grid-d1-edgar-collector.lock}
HM=$(TZ=America/New_York date +%H%M) || exit 2

case "$HM" in
  200[5-9] | 20[1-5][0-9] | 2[1-3][0-9][0-9] | 0[0-3][0-9][0-9])
    /usr/bin/flock -w 1800 "$LOCK" "$PY" -m analysis.d1_edgar_headers --from "$FROM" --to "$TO" --sec ;;
  *)
    "$PY" -m analysis.d1_edgar_headers --from "$FROM" --to "$TO" ;;
esac
hdr=$?
"$PY" -m analysis.d1_research_cards --from "$FROM" --to "$TO" --record > "$OUT"
rec=$?
head -n 1 "$OUT"
"$PY" -m analysis.d1_card_record --witness
wit=$?
[ "$rec" -eq 0 ] || exit 2
[ "$wit" -eq 0 ] || exit 5
[ "$hdr" -eq 0 ] || exit 6
exit 0
