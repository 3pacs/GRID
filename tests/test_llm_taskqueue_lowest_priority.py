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
