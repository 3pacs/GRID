#!/bin/sh
# Record the research cards of the recent sessions, then post every run end not yet handed to the agent hub.
#
#   usage: d1_card_record_run.sh <python>
#
# Run by grid-d1-research-cards.service, inside the release tree the unit's gates checked, with PYTHONPATH set to
# it, GRID_D1_RUN_DIR set and the service's database settings loaded (docs/research/d1-forward-timers-v0.md §12).
#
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
# Exit: 0 when both steps succeed; 2 when the record failed (whatever the witness did); 5 when only the witness
# failed (a post not confirmed by the wrapper's "sent" line stays pending and is posted by the next run).
set -u
PY=${1:?usage: d1_card_record_run.sh <python>}
DAYS=${D1_CARD_WINDOW_DAYS-14}
case "$DAYS" in '' | *[!0-9]*) echo "D1_CARD_WINDOW_DAYS must be a whole number of days" >&2; exit 2 ;; esac
FROM=$(TZ=America/New_York date -d "$DAYS days ago" -I) || exit 2
TO=$(TZ=America/New_York date -d tomorrow -I) || exit 2
OUT=$(mktemp) || exit 2
trap 'rm -f "$OUT"' EXIT

"$PY" -m analysis.d1_research_cards --from "$FROM" --to "$TO" --record > "$OUT"
rec=$?
head -n 1 "$OUT"
"$PY" -m analysis.d1_card_record --witness
wit=$?
[ "$rec" -eq 0 ] || exit 2
[ "$wit" -eq 0 ] || exit 5
exit 0
