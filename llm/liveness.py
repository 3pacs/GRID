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

import math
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


def same_gpu_urls(settings: Any, base_url: str) -> set[str]:
    """Other base_urls that reach the same GPU (``LLAMACPP_SAME_GPU_URLS``)."""
    for group in str(getattr(settings, "LLAMACPP_SAME_GPU_URLS", "") or "").split(";"):
        urls = {url.strip().rstrip("/") for url in group.split(",") if url.strip()}
        if base_url in urls:
            return urls - {base_url}
    return set()


def _slots_state(resp: requests.Response) -> str | None:
    """``busy``, None when a slot is free, ``unsure`` when the reply doesn't say."""
    if resp.status_code in (401, 403, 404, 501):
        return UNSURE
    if resp.status_code != 200:
        raise ValueError(f"/slots: HTTP {resp.status_code}")
    try:
        slots = resp.json()
        processing = [slot["is_processing"] for slot in slots]
    except (ValueError, TypeError, KeyError):
        return UNSURE
    if not processing or any(type(value) is not bool for value in processing):
        return UNSURE
    return BUSY if all(processing) else None


def _wrote_a_token(body: Any) -> bool:
    """True if a chat reply holds text or counts at least one written token."""
    try:
        message = body["choices"][0]["message"]
        if any(isinstance(text, str) and text
               for text in (message.get("content"), message.get("reasoning_content"))):
            return True
        written = body["usage"]["completion_tokens"]
        return type(written) is int and written >= 1
    except (AttributeError, IndexError, KeyError, TypeError):
        return False


def check_llama_server(
    base_url: str,
    model: str,
    *,
    connect_timeout: float = 2.0,
    make_timeout: Callable[[float, float], Any] | None = None,
    prove_if_unsure_s: float | None = None,
) -> str:
    """Return ``answering``, ``busy`` or ``unsure``; raise if it gives no answer.

    ``/slots`` comes first. No reply means the main loop is stuck. If every slot
    is generating, the server is alive and one more request would only queue.
    With a free slot it has to write one token.

    ``unsure``: ``/slots`` doesn't tell (llama-server without ``--slots`` answers
    501), so a busy server and a stuck one look alike. No request is sent then:
    it would queue behind real work, and giving up on it leaves a "cancel task"
    line, which the GPU watch on the host counts as a stall.

    Args:
        base_url: Server root, without a trailing slash.
        model: Model alias to ask for.
        connect_timeout: TCP connect timeout in seconds.
        make_timeout: ``(connect, read) -> requests timeout``; lets a caller keep
            the check inside its own deadline.
        prove_if_unsure_s: Ask for the token after all when ``unsure``, and wait
            this long. For a caller that needs proof.

    Raises:
        requests.RequestException: The server did not reply in time.
        ValueError: It replied, but not with an answer.
    """
    timeout = make_timeout or (lambda connect, read: (connect, read))
    state = _slots_state(
        requests.get(f"{base_url}/slots", timeout=timeout(connect_timeout, _SLOTS_TIMEOUT_S))
    )
    if state == BUSY or (state == UNSURE and prove_if_unsure_s is None):
        return state

    wait_s = _ANSWER_TIMEOUT_S if state is None else prove_if_unsure_s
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
        timeout=timeout(connect_timeout, wait_s),
    )
    if resp.status_code != 200:
        raise ValueError(f"HTTP {resp.status_code}")
    if not _wrote_a_token(resp.json()):
        raise ValueError("reply without a token")
    return ANSWERING


# ---------------------------------------------------------------------------
# Background monitor (grid-api)
# ---------------------------------------------------------------------------
_snapshot: dict[str, Any] | None = None
_monitor: threading.Thread | None = None
_monitor_stop = threading.Event()
_monitor_lock = threading.Lock()


def _check_gpu(settings: Any, group: list[tuple[str, str]]) -> dict[str, str]:
    """Check the addresses of one GPU one after another, each address once."""
    from llm.router import _connect_timeout

    by_url: dict[str, str] = {}
    states = {}
    for provider, base_url in group:
        if base_url not in by_url:
            prefix = _LLAMA_PROVIDERS[provider]
            try:
                by_url[base_url] = check_llama_server(
                    base_url,
                    getattr(settings, f"{prefix}_CHAT_MODEL", ""),
                    connect_timeout=_connect_timeout(settings, f"{prefix}_CONNECT_TIMEOUT_SECONDS"),
                )
            except Exception as exc:
                log.debug("LLM liveness: {p} gave no answer: {e}", p=provider, e=str(exc))
                by_url[base_url] = NOT_ANSWERING
        states[provider] = by_url[base_url]
    return states


def check_nodes(settings: Any) -> dict[str, Any]:
    """Check every enabled llama-server once and store the result for health.

    Different GPUs are checked side by side, addresses of one GPU in turn.
    """
    global _snapshot
    from llm.router import _gemma_or_default

    groups: dict[frozenset[str], list[tuple[str, str]]] = {}
    for provider, prefix in _LLAMA_PROVIDERS.items():
        base_url = (getattr(settings, f"{prefix}_BASE_URL", "") or "").strip().rstrip("/")
        if getattr(settings, f"{prefix}_ENABLED", False) and base_url:
            gpu = frozenset({base_url} | same_gpu_urls(settings, base_url))
            groups.setdefault(gpu, []).append((provider, base_url))
    before = _snapshot or {"silent": set(), "suspect_gpus": set()}
    # A GPU that gave no answer stays suspect, and a node that gave none stays
    # silent, until it writes a token; "busy" or "unsure" proves nothing then.
    silent, suspect_gpus = set(before["silent"]), set(before["suspect_gpus"])
    nodes: dict[str, str] = {}
    suspects: list[str] = []
    with ThreadPoolExecutor(max_workers=len(_LLAMA_PROVIDERS)) as pool:
        for gpu, states in zip(
            groups, pool.map(lambda group: _check_gpu(settings, group), groups.values()), strict=True,
        ):
            nodes.update(states)
            if ANSWERING in states.values():
                suspect_gpus.discard(gpu)
            elif NOT_ANSWERING in states.values():
                suspect_gpus.add(gpu)
            if gpu in suspect_gpus:
                suspects.extend(states)
    for name, state in nodes.items():
        if state == NOT_ANSWERING and name not in silent:
            silent.add(name)
            log.warning("LLM node {p} does not answer", p=name)
        elif state == ANSWERING and name in silent:
            silent.discard(name)
            log.info("LLM node {p} answers again", p=name)
    _snapshot = {
        "provider": _gemma_or_default(settings, "LLM_LOCAL_PROVIDER", "LLM_QUICK_PROVIDER", "llamacpp"),
        "nodes": nodes,
        "suspects": sorted(suspects),
        "silent": silent,
        "suspect_gpus": suspect_gpus,
        "checked_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "monotonic": time.monotonic(),
        "max_age_s": 3 * _interval_s(settings),
    }
    return _snapshot


def health_state() -> dict[str, object]:
    """What the monitor last saw, for the health endpoint. Opens no connection.

    ``state`` describes the configured LOCAL primary: ``available``,
    ``unavailable``, ``not_checked`` (no check finished yet) or ``unknown`` (the
    last check is too old or was ``unsure``, the primary is busy but has not
    answered since it hung, or it is not a llama-server).
    """
    snapshot = _snapshot
    if snapshot is None:
        return {"state": "not_checked", "provider": None, "scope": "configured_local_primary",
                "source": "liveness_monitor", "fresh": False, "checked_at": None, "nodes": {}, "suspects": []}
    fresh = time.monotonic() - snapshot["monotonic"] <= snapshot["max_age_s"]
    provider, nodes = snapshot["provider"], snapshot["nodes"]
    seen = nodes.get(provider)
    if (not fresh or provider not in _LLAMA_PROVIDERS or seen == UNSURE
            or (seen == BUSY and provider in snapshot["suspects"])):
        state = "unknown"
    else:
        state = "available" if seen in (ANSWERING, BUSY) else "unavailable"
    return {"state": state, "provider": provider, "scope": "configured_local_primary",
            "source": "liveness_monitor", "fresh": fresh, "checked_at": snapshot["checked_at"],
            "nodes": dict(nodes), "suspects": list(snapshot["suspects"])}


def _interval_s(settings: Any) -> float:
    """Seconds between checks: 0 (off) or 30 to 3600; anything unusable means 300."""
    try:
        value = float(getattr(settings, "LLM_LIVENESS_INTERVAL_SECONDS", 300.0))
    except (TypeError, ValueError):
        return 300.0
    if not math.isfinite(value):
        return 300.0
    return min(max(value, 30.0), 3600.0) if value > 0 else 0.0


def _monitor_loop(settings: Any, interval_s: float, stop: threading.Event) -> None:
    while not stop.is_set():
        try:
            check_nodes(settings)
        except Exception as exc:
            log.warning("LLM liveness check failed: {e}", e=str(exc))
        stop.wait(interval_s)


def start_monitor() -> bool:
    """Start the monitor once per process. Off under tests and at interval 0."""
    global _monitor, _monitor_stop
    from config import settings

    interval_s = _interval_s(settings)
    if not interval_s or os.environ.get("TESTING", "").lower() == "true":
        return False
    with _monitor_lock:
        if _monitor is not None and _monitor.is_alive() and not _monitor_stop.is_set():
            return False
        _monitor_stop = threading.Event()
        _monitor = threading.Thread(
            target=_monitor_loop, args=(settings, interval_s, _monitor_stop), name="llm-liveness", daemon=True,
        )
        _monitor.start()
    return True


def stop_monitor() -> None:
    """End the monitor after the check it is in, if any (grid-api shutdown)."""
    _monitor_stop.set()
