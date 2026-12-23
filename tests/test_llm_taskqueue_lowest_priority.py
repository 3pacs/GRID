"""Setup work runs ahead of the old background types (owner decision 2026-12-22).

The background types in ``LOWEST_PRIORITY_TYPES`` took most of the RTX 3090's
day. They are kept, but enqueued at priority 4, so any priority 1-3 task,
including the setup-hunting agents' work, is taken first.
"""

from __future__ import annotations

import heapq
from unittest.mock import MagicMock

import pytest

from orchestration import llm_taskqueue as tq
from orchestration.llm_task_models import (
    LOWEST_PRIORITY_TYPES,
    PRIORITY_BACKGROUND,
    PRIORITY_LOWEST,
    background_priority,
)


@pytest.mark.unit
@pytest.mark.parametrize("task_type", sorted(LOWEST_PRIORITY_TYPES))
def test_old_background_types_get_the_lowest_priority(task_type: str) -> None:
    assert background_priority(task_type) == PRIORITY_LOWEST


@pytest.mark.unit
@pytest.mark.parametrize("task_type", ["earnings_preview", "hypothesis_generation", "setup_card_draft"])
def test_other_background_types_keep_priority_three(task_type: str) -> None:
    assert background_priority(task_type) == PRIORITY_BACKGROUND


@pytest.mark.unit
def test_enqueue_keeps_priority_four_and_clamps_above_it() -> None:
    q = tq.LLMTaskQueue(engine=MagicMock())
    q.enqueue("deep_forensic", "p", priority=PRIORITY_LOWEST)
    q.enqueue("deep_forensic", "p", priority=9)
    q.enqueue("user_chat", "p", priority=0)
    assert sorted(t.priority for t in q._queue) == [1, PRIORITY_LOWEST, PRIORITY_LOWEST]


@pytest.mark.unit
def test_refill_puts_old_types_behind_and_later_work_jumps_them(monkeypatch: pytest.MonkeyPatch) -> None:
    q = tq.LLMTaskQueue(engine=MagicMock())
    monkeypatch.setattr(
        tq,
        "_generate_background_tasks",
        lambda engine, queue: [
            ("deep_forensic", "a", {}),
            ("sp500_deep_profile", "b", {}),
            ("offshore_tier2", "c", {}),
            ("earnings_preview", "d", {}),
        ],
    )
    q._maybe_refill_background()

    # A setup task arriving after the refill still runs before the old types.
    q.enqueue("setup_card_draft", "e", priority=PRIORITY_BACKGROUND)

    order = [heapq.heappop(q._queue).task_type for _ in range(len(q._queue))]
    assert order[:2] == ["earnings_preview", "setup_card_draft"]
    assert set(order[2:]) == {"deep_forensic", "sp500_deep_profile", "offshore_tier2"}


@pytest.mark.unit
def test_status_counts_priority_four() -> None:
    q = tq.LLMTaskQueue(engine=MagicMock())
    q.enqueue("deep_forensic", "p", priority=PRIORITY_LOWEST)
    by_priority = q.get_status()["queue_by_priority"]
    assert by_priority == {1: 0, 2: 0, 3: 0, 4: 1}


@pytest.mark.unit
def test_batch_cut_keeps_priority_three_work(monkeypatch: pytest.MonkeyPatch) -> None:
    q = tq.LLMTaskQueue(engine=MagicMock())
    monkeypatch.setattr(tq, "_BACKGROUND_BATCH_SIZE", 3)
    monkeypatch.setattr(
        tq,
        "_generate_background_tasks",
        lambda engine, queue: [
            ("deep_forensic", "a", {}),
            ("sp500_deep_profile", "b", {}),
            ("earnings_preview", "c", {}),
            ("sector_rotation", "d", {}),
        ],
    )
    q._maybe_refill_background()
    assert sorted(t.task_type for t in q._queue) == ["deep_forensic", "earnings_preview", "sector_rotation"]


@pytest.mark.unit
def test_refill_with_lowest_queued_adds_only_higher_work(monkeypatch: pytest.MonkeyPatch) -> None:
    q = tq.LLMTaskQueue(engine=MagicMock())
    q.enqueue("deep_forensic", "old", priority=PRIORITY_LOWEST)
    monkeypatch.setattr(
        tq,
        "_generate_background_tasks",
        lambda engine, queue: [("deep_forensic", "dup", {}), ("earnings_preview", "e", {})],
    )
    q._maybe_refill_background()
    assert sorted((t.task_type, t.prompt) for t in q._queue) == [
        ("deep_forensic", "old"), ("earnings_preview", "e"),
    ]


@pytest.mark.unit
def test_run_loop_refills_when_only_lowest_work_waits(monkeypatch: pytest.MonkeyPatch) -> None:
    q = tq.LLMTaskQueue(engine=MagicMock())
    q.enqueue("deep_forensic", "old", priority=PRIORITY_LOWEST)
    refills: list[float | None] = []

    def fake_refill(cooldown: float | None = None) -> None:
        refills.append(cooldown)
        q._stop.set()

    monkeypatch.setattr(q, "_maybe_refill_background", fake_refill)
    monkeypatch.setattr(q, "process_next", lambda: None)
    q.run_forever()
    assert refills == [tq._LOWEST_DRAIN_REFILL_COOLDOWN]


@pytest.mark.unit
def test_lowest_priority_reason_work_uses_the_background_spread(monkeypatch: pytest.MonkeyPatch) -> None:
    q = tq.LLMTaskQueue(engine=MagicMock())
    sentinel = object()
    monkeypatch.setattr(q, "_next_background_client", lambda: sentinel)
    monkeypatch.setitem(tq.TASK_TYPE_TIERS, "deep_forensic", "reason")
    assert q._get_client("deep_forensic", PRIORITY_LOWEST) is sentinel


@pytest.mark.unit
def test_lowest_work_still_runs_when_filler_batches_drain_slowly(monkeypatch: pytest.MonkeyPatch) -> None:
    """Every refill brings priority-3 filler and each batch takes longer than
    the refill cooldown to drain: priority 4 must still get a turn each cycle."""
    q = tq.LLMTaskQueue(engine=MagicMock())
    clock = {"t": 1_000.0}
    monkeypatch.setattr(tq.time, "monotonic", lambda: clock["t"])
    monkeypatch.setattr(q, "_get_client", lambda task_type, priority: None)
    monkeypatch.setattr(q, "_record_done", lambda task: None)
    monkeypatch.setattr(
        tq,
        "_generate_background_tasks",
        lambda engine, queue: [
            ("deep_forensic", "old", {}),
            ("earnings_preview", "a", {}),
            ("sector_rotation", "b", {}),
            ("strategy151_signal", "c", {}),
        ],
    )
    ran: list[int] = []
    original = q.process_next

    def timed_process_next():
        task = original()
        if task is not None:
            ran.append(task.priority)
            clock["t"] += 40.0  # three filler tasks take 120 s > the 60 s cooldown
        if len(ran) >= 40:
            q._stop.set()
        return task

    monkeypatch.setattr(q, "process_next", timed_process_next)
    q.run_forever()
    lowest = ran.count(PRIORITY_LOWEST)
    assert lowest >= 5
    assert ran.count(PRIORITY_BACKGROUND) > lowest  # filler still goes first
