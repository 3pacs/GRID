from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from ingestion.schwab_capture_contract import (
    OneMinuteReceipt, OneMinuteScope, can_share_one_minute,
)


def at(h, m):
    return datetime(2026, 12, 1, h, m, tzinfo=timezone.utc)


NEED = OneMinuteScope("SPY", "2026-12-01", at(15, 0), at(15, 40), False)
HAVE = replace(NEED, start=at(14, 0), extended=True)
RECEIPT = OneMinuteReceipt(HAVE, at(15, 40))


def accepts(receipt=RECEIPT, need=NEED, now=at(15, 41)):
    return can_share_one_minute(receipt, need, as_of=now, max_age=timedelta(minutes=1))


def test_bounded_superset_preserves_original_clock():
    assert accepts()
    assert accepts(OneMinuteReceipt(NEED, at(15, 40)))
    assert RECEIPT.captured_at == at(15, 40)


@pytest.mark.parametrize("need", [
    replace(NEED, symbol="QQQ"), replace(NEED, session="2026-11-30"),
    replace(NEED, start=at(13, 59)), replace(NEED, end=at(15, 41)),
    replace(NEED, start=at(15, 41)), replace(NEED, end=at(15, 40).replace(tzinfo=None)),
])
def test_wrong_scope_is_not_reused(need):
    assert not accepts(need=need)


def test_regular_only_cannot_feed_extended():
    assert not accepts(OneMinuteReceipt(NEED, at(15, 40)), replace(NEED, extended=True))


@pytest.mark.parametrize("received,now", [
    (at(15, 42), at(15, 41)), (at(15, 40), at(15, 42)),
    (at(15, 39), at(15, 40)), (at(15, 40).replace(tzinfo=None), at(15, 41)),
])
def test_receipt_does_not_substitute_for_clock_or_coverage(received, now):
    assert not accepts(OneMinuteReceipt(HAVE, received), now=now)


def test_delayed_or_public_data_is_not_admitted():
    assert not accepts(replace(RECEIPT, feed="public"))
    assert not accepts(replace(RECEIPT, entitlement="public"))


def test_wide_window_after_receipt_is_not_claimed_complete():
    assert not accepts(replace(RECEIPT, scope=replace(HAVE, end=at(15, 41))))
