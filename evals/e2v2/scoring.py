"""E2 v2 cost-model dispatch: the bp classes go to the frozen e2-v1 scorer, the options class to ``options``.

v2 changes no v1 arithmetic. ``net_return`` and ``cost_per_side_bps`` call
``evals.e2.scoring`` unchanged; they only refuse the options class, which has
no bp cost and no return (its result is cash per share, see ``options.py``).
"""

from __future__ import annotations

import json
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from evals.e2 import scoring as _v1
from evals.e2v2 import options

PACKAGE = Path(__file__).resolve().parent


def load_json(name: str) -> dict:
    return json.loads((PACKAGE / name).read_text(encoding="utf-8"))


def load_cost_model() -> dict:
    return load_json("cost_model.json")


def is_option_class(instrument_class: str, cost_model: Mapping[str, Any]) -> bool:
    spec = (cost_model.get("classes") or {}).get(instrument_class)
    return isinstance(spec, Mapping) and spec.get("kind") == options.KIND


def _refuse_option(instrument_class: str, cost_model: Mapping[str, Any]) -> None:
    if is_option_class(instrument_class, cost_model):
        raise TypeError(f"{instrument_class} is a cash-per-share options class: it has no bp cost and no return; "
                        "price it with evals.e2v2.options")


def cost_per_side_bps(instrument_class: str, cost_model: Mapping[str, Any]) -> float | None:
    _refuse_option(instrument_class, cost_model)
    return _v1.cost_per_side_bps(instrument_class, cost_model)


def net_return(side: int, entry: float, exit_: float, instrument_class: str,
               cost_model: Mapping[str, Any]) -> float | None:
    _refuse_option(instrument_class, cost_model)
    return _v1.net_return(side, entry, exit_, instrument_class, cost_model)
