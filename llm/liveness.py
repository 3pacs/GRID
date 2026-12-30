"""Does a local LLM server really answer, and what did we last see?

llama-server's ``/health`` keeps saying "ok" after its GPU has locked up: on
2026-12-29 gridz4's card hung (Xid 119, then "GPU Reset Required"), ``/health``
still answered 200 in 4 ms, and no request for an answer ever came back. Two
users need the truth:

* ``llamacpp.client`` asks before it trusts an endpoint again after a hung call.
* ``GET /api/v1/system/health`` shows what the background monitor in this module
  last saw. The request itself never contacts a model.
"""

from __future__ import annotations

import os
import threading
import time
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from typing import Any

import requests
from loguru import logger as log

ANSWERING = "answering"
BUSY = "busy"
NOT_ANSWERING = "not_answering"
UNSURE = "unsure"
DISABLED = "disabled"

# The server's main loop answers /slots, so a locked GPU leaves it unanswered.
_SLOTS_TIMEOUT_S = 5.0
# One token on a free slot takes well under a second.
_ANSWER_TIMEOUT_S = 10.0

# Router provider name -> settings prefix, for the llama-server nodes.
_LLAMA_PROVIDERS = {
    "llamacpp": "LLAMACPP",
    "llamacpp_quick": "LLAMACPP_QUICK",
    "llamacpp_z4": "LLAMACPP_Z4",
    "llamacpp_oracle": "LLAMACPP_ORACLE",
    "llamacpp_x99": "LLAMACPP_X99",
    "llamacpp_threadripper": "LLAMACPP_THREADRIPPER",
}


def check_llama_server(
    base_url: str,
    model: str,
    *,
    connect_timeout: float = 2.0,
    make_timeout: Callable[[float, float], Any] | None = None,
) -> str:
    """Return ``answering``, ``busy`` or ``unsure``; raise if it gives no answer.

    ``/slots`` comes first. No reply means the main loop is stuck. If every slot
    is generating, the server is alive and one more request would only queue.
    With a free slot it has to write one token.

    ``unsure``: the server hides ``/slots`` (llama-server without ``--slots``
    answers 501), so a busy server and a stuck one look alike. No request is
    sent then: it would queue behind real work, and giving up on it leaves a
    "cancel task" line, which the GPU watch on the host counts as a stall.

    Args:
        base_url: Server root, without a trailing slash.
        model: Model alias to ask for.
        connect_timeout: TCP connect timeout in seconds.
        make_timeout: ``(connect, read) -> requests timeout``; lets a caller keep
            the check inside its own deadline.

    Raises:
        requests.RequestException: The server did not reply in time.
        ValueError: It replied, but not with an answer.
    """
    timeout = make_timeout or (lambda connect, read: (connect, read))
    slots_resp = requests.get(f"{base_url}/slots", timeout=timeout(connect_timeout, _SLOTS_TIMEOUT_S))
    if slots_resp.status_code in (401, 403, 404, 501):
        return UNSURE
    if slots_resp.status_code != 200:
        raise ValueError(f"/slots: HTTP {slots_resp.status_code}")
    slots = slots_resp.json()
    if isinstance(slots, list) and slots and all(
        isinstance(slot, dict) and slot.get("is_processing") is True for slot in slots
    ):
        return BUSY

    resp = requests.post(
        f"{base_url}/v1/chat/completions",
        json={
            "model": model,
            "messages": [{"role": "user", "content": "Say ok."}],
            "max_tokens": 1,
            "temperature": 0,
            "stream": False,
            "chat_template_kwargs": {"enable_thinking": False},
        },
        timeout=timeout(connect_timeout, _ANSWER_TIMEOUT_S),
    )
    if resp.status_code != 200:
        raise ValueError(f"HTTP {resp.status_code}")
    body = resp.json()
    if not (isinstance(body, dict) and body.get("choices")):
        raise ValueError("reply without choices")
    return ANSWERING


# ---------------------------------------------------------------------------
# Background monitor (grid-api)
# ---------------------------------------------------------------------------
_snapshot: dict[str, Any] | None = None
_monitor: threading.Thread | None = None
_monitor_lock = threading.Lock()


def _node_state(settings: Any, provider: str) -> str:
    """State of one provider's server; failures of any kind are ``not_answering``."""
    prefix = _LLAMA_PROVIDERS[provider]
    base_url = (getattr(settings, f"{prefix}_BASE_URL", "") or "").strip().rstrip("/")
    if not getattr(settings, f"{prefix}_ENABLED", False) or not base_url:
        return DISABLED
    try:
        from llm.router import _connect_timeout

        return check_llama_server(
            base_url,
            getattr(settings, f"{prefix}_CHAT_MODEL", ""),
            connect_timeout=_connect_timeout(settings, f"{prefix}_CONNECT_TIMEOUT_SECONDS"),
        )
    except Exception as exc:
        log.debug("LLM liveness: {p} gave no answer: {e}", p=provider, e=str(exc))
        return NOT_ANSWERING


def check_nodes(settings: Any) -> dict[str, Any]:
    """Check every enabled llama-server once and store the result for health."""
    global _snapshot
    from llm.router import _gemma_or_default

    with ThreadPoolExecutor(max_workers=len(_LLAMA_PROVIDERS)) as pool:
        states = dict(zip(
            _LLAMA_PROVIDERS, pool.map(lambda p: _node_state(settings, p), _LLAMA_PROVIDERS), strict=True,
        ))
    nodes = {name: state for name, state in states.items() if state != DISABLED}
    before = (_snapshot or {}).get("nodes", {})
    for name, state in nodes.items():
        if state == NOT_ANSWERING and before.get(name) != NOT_ANSWERING:
            log.warning("LLM node {p} does not answer", p=name)
        elif state != NOT_ANSWERING and before.get(name) == NOT_ANSWERING:
            log.info("LLM node {p} answers again", p=name)
    _snapshot = {
        "provider": _gemma_or_default(settings, "LLM_LOCAL_PROVIDER", "LLM_QUICK_PROVIDER", "llamacpp"),
        "nodes": nodes,
        "checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "monotonic": time.monotonic(),
        "max_age_s": 3 * _interval_s(settings),
    }
    return _snapshot


def health_state() -> dict[str, object]:
    """What the monitor last saw, for the health endpoint. Opens no connection.

    ``state`` describes the configured LOCAL primary: ``available``,
    ``unavailable``, ``not_checked`` (no check finished yet) or ``unknown`` (the
    last check is too old or was ``unsure``, or the primary is not a llama-server).
    """
    snapshot = _snapshot
    if snapshot is None:
        return {"state": "not_checked", "provider": None, "scope": "configured_local_primary",
                "source": "liveness_monitor", "fresh": False, "checked_at": None, "nodes": {}}
    fresh = time.monotonic() - snapshot["monotonic"] <= snapshot["max_age_s"]
    provider, nodes = snapshot["provider"], snapshot["nodes"]
    if not fresh or provider not in _LLAMA_PROVIDERS or nodes.get(provider) == UNSURE:
        state = "unknown"
    else:
        state = "available" if nodes.get(provider) in (ANSWERING, BUSY) else "unavailable"
    return {"state": state, "provider": provider, "scope": "configured_local_primary",
            "source": "liveness_monitor", "fresh": fresh, "checked_at": snapshot["checked_at"],
            "nodes": dict(nodes)}


def _interval_s(settings: Any) -> float:
    try:
        return float(getattr(settings, "LLM_LIVENESS_INTERVAL_SECONDS", 300.0))
    except (TypeError, ValueError):
        return 300.0


def _monitor_loop(settings: Any, interval_s: float) -> None:
    while True:
        try:
            check_nodes(settings)
        except Exception as exc:
            log.warning("LLM liveness check failed: {e}", e=str(exc))
        time.sleep(interval_s)


def start_monitor() -> bool:
    """Start the monitor once per process. Off under tests and at interval 0."""
    global _monitor
    from config import settings

    interval_s = _interval_s(settings)
    if not interval_s > 0 or os.environ.get("TESTING", "").lower() == "true":
        return False
    with _monitor_lock:
        if _monitor is not None and _monitor.is_alive():
            return False
        _monitor = threading.Thread(
            target=_monitor_loop, args=(settings, max(interval_s, 30.0)), name="llm-liveness", daemon=True,
        )
        _monitor.start()
    return True
