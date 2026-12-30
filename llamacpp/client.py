"""
GRID llama.cpp server client.

Talks directly to llama-server's OpenAI-compatible API at localhost:8080.
Drop-in replacement for the Ollama client — same public interface
(chat, generate, embed, health_check) so all existing reasoner and
briefing code works unchanged.

No Ollama wrapper overhead. Direct llama.cpp on bare metal.
"""

from __future__ import annotations

import json
import threading
import time
import weakref
from typing import Any

import requests
from loguru import logger as log
from requests.exceptions import ConnectionError as RequestConnectionError
from requests.exceptions import Timeout as RequestTimeout
from urllib3.exceptions import ReadTimeoutError
from urllib3.util import Timeout

from knowledge.loader import inject_knowledge, load_all_knowledge_docs, load_knowledge_doc
from llm.liveness import BUSY, check_llama_server, same_gpu_urls

# Module-level cached singleton
_client_instance: LlamaCppClient | None = None
_ENDPOINT_BACKOFF_UNTIL: dict[str, float] = {}
_ENDPOINT_BACKOFF_SECONDS = 300.0

# base_url -> (seconds callers waited without an answer since the last one,
# monotonic time counted up to). See _note_budget_timeout.
_UNANSWERED_WAIT: dict[str, tuple[float, float]] = {}
_UNANSWERED_LOCK = threading.Lock()

# base_urls that hung on a real request. /health answers from a separate thread
# and stays 200 while the GPU is locked up (gridz4, 2026-12-29), so these must
# show that they can still answer before they are trusted again.
_SUSPECT_ENDPOINTS: set[str] = set()
# A suspect that is busy is left alone this long, then checked again.
_BUSY_SUSPECT_BACKOFF_SECONDS = 60.0
# How long a suspect that hides its slots gets for one token, behind real work.
_PROOF_TIMEOUT_SECONDS = 60.0
# Live clients, so a hang seen on one route also reaches cached clients of the
# other routes to the same GPU.
_CLIENTS: weakref.WeakSet[LlamaCppClient] = weakref.WeakSet()
_CLIENTS_LOCK = threading.Lock()

# Failed /health probes are cached per base_url for this long, so a dead
# endpoint (e.g. a retired host still named in .env) is not re-probed — and
# re-warned — by every client construction. The router builds a fresh client
# each time its primary provider is unavailable, which on grid-hermes logged
# "llama.cpp server not available at http://100.126.129.45:8080" 76x/day.
_PROBE_FAILURE_TTL_SECONDS = 600.0
_PROBE_FAILED_UNTIL: dict[str, float] = {}
# base_urls whose unavailability was already warned in this process; cleared
# when the endpoint answers again, so a later outage warns once more.
_UNAVAILABLE_WARNED: set[str] = set()
# base_url -> per-slot context size reported by the server's /props.
_CTX_SIZE_BY_URL: dict[str, int] = {}
_DEFAULT_CTX_SIZE = 4096

# Prompt-budget fitting. Indented JSON (Hermes status reports) measured
# 2.37 chars/token on the grid-svr Qwen3.8 tokenizer (/tokenize probe,
# 2026-11-04), so the old chars//3 estimate under-counted and 9.2-9.9k-token
# prompts were sent to an 8192-token slot, failing with HTTP 400
# exceed_context_size_error after waiting 60-150s for the slot.
_PESSIMISTIC_CHARS_PER_TOKEN = 2.0
_FALLBACK_CHARS_PER_TOKEN = 2.3
_PER_MESSAGE_TEMPLATE_TOKENS = 8
_CONTEXT_SAFETY_TOKENS = 64
_TRUNCATION_MARKER = "\n[... {n} characters truncated to fit the model context ...]\n"


class _BudgetSpent(Exception):
    """The caller's time ran out before the next request could be sent."""


def _http_timeout(connect: float, read: float, deadline: float | None) -> tuple[float, float] | Timeout:
    """``requests`` timeout for one call, or _BudgetSpent once ``deadline`` has passed.

    With a deadline, connecting and then waiting for the answer end by it
    together. It limits silence, not a transfer that keeps trickling in;
    llama-server sends a non-streamed answer in one piece.
    """
    if deadline is None:
        return (connect, read)
    left = deadline - time.monotonic()
    if left <= 0:
        raise _BudgetSpent("the caller's time budget is spent")
    return Timeout(total=left, connect=min(connect, left), read=min(read, left))


def _post_json(
    url: str, payload: dict[str, Any], connect: float, read: float, deadline: float | None,
) -> requests.Response:
    """POST ``payload`` as JSON within ``deadline`` (see _http_timeout)."""
    if deadline is None:
        return requests.post(url, json=payload, timeout=(connect, read))
    # Encode first: requests does it after the timeout is worked out, so a
    # long prompt's encoding would come on top of the budget.
    body = json.dumps(payload, allow_nan=False).encode()
    return requests.post(
        url, data=body, headers={"Content-Type": "application/json"},
        timeout=_http_timeout(connect, read, deadline),
    )


def _timed_out(exc: Exception) -> bool:
    """True for a timeout, also one that requests reports as a ConnectionError."""
    # requests reports a timeout while reading the body as a ConnectionError.
    return isinstance(exc, RequestTimeout) or (
        isinstance(exc, RequestConnectionError)
        and bool(exc.args) and isinstance(exc.args[0], ReadTimeoutError)
    )


def _same_gpu_urls(base_url: str) -> set[str]:
    """Other base_urls that reach the same GPU, or none if config can't be read."""
    try:
        from config import settings
    except Exception:
        return set()
    return same_gpu_urls(settings, base_url)


def _budget_ended_it(exc: Exception, deadline: float | None) -> bool:
    """True when the caller's budget, not the endpoint, is why a call failed."""
    if isinstance(exc, _BudgetSpent):
        return True
    # A socket may report its timeout a moment early.
    return _timed_out(exc) and deadline is not None and time.monotonic() >= deadline - 0.05


def _ctx_size_from_props(props: Any) -> int | None:
    """Per-slot n_ctx from a llama-server /props payload, or None."""
    if not isinstance(props, dict):
        return None
    candidates = []
    dgs = props.get("default_generation_settings")
    if isinstance(dgs, dict):
        candidates.append(dgs.get("n_ctx"))
        params = dgs.get("params")
        if isinstance(params, dict):
            candidates.append(params.get("n_ctx"))
    candidates.append(props.get("n_ctx"))
    for value in candidates:
        if isinstance(value, int) and not isinstance(value, bool) and value > 0:
            return value
    return None


class LlamaCppClient:
    """Client for the llama-server OpenAI-compatible API.

    Wraps chat completions, embeddings, model listing, and health
    monitoring.  Every public method catches exceptions and returns
    a safe default so GRID never crashes due to the LLM being offline.

    Attributes:
        base_url: Base URL of llama-server (e.g. http://localhost:8080).
        model: Model alias reported by llama-server.
        embed_model: Embedding model alias (same server, or separate).
        timeout: HTTP read timeout in seconds.
        connect_timeout: TCP connect timeout in seconds for every call, so a
            black-holed host fails fast instead of holding the caller for the
            full read timeout (llm/router.py passes LLM_CONNECT_TIMEOUT_SECONDS).
        is_available: Whether the server responded at init.
    """

    def __init__(
        self,
        base_url: str = "http://localhost:8080",
        model: str = "hermes",
        embed_model: str = "hermes",
        timeout: int = 120,
        default_num_predict: int = 2000,
        min_num_predict: int = 0,
        reasoning_headroom: int = 4096,
        connect_timeout: float = 2.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.embed_model = embed_model
        self.timeout = timeout
        self.connect_timeout = connect_timeout
        self.default_num_predict = default_num_predict
        self.min_num_predict = min_num_predict
        # llama-server's --reasoning-budget lets reasoning models burn this
        # many tokens *thinking* before they emit any final content. The
        # OpenAI `max_tokens` field caps reasoning + content combined, so a
        # caller asking for max_tokens=2000 against a model with a 4096
        # reasoning budget gets 2000 tokens of reasoning and zero content.
        # We add this headroom on top of the caller's requested content
        # length so the answer always has room. Keep this >= the server's
        # --reasoning-budget flag in /etc/default/z4-llama.
        self.reasoning_headroom = reasoning_headroom
        self.is_available: bool = False
        self.last_finish_reason: str | None = None
        self._ctx_size: int = _CTX_SIZE_BY_URL.get(self.base_url.rstrip("/"), _DEFAULT_CTX_SIZE)
        self._knowledge_cache: dict[str, str] = {}
        # Keyed by base_url alone (not base_url|model): several router
        # provider names (llamacpp, llamacpp_oracle, ...) can point at the
        # same physical shim/host under different configured model strings.
        # Keying by model let one provider's chat failure back off only
        # itself while a same-host sibling kept probing the still-broken
        # endpoint fresh on every request (2026-09-11 stepdad.finance
        # composer fail-fast investigation).
        self._backoff_key = self.base_url
        with _CLIENTS_LOCK:
            _CLIENTS.add(self)

        backoff_until = _ENDPOINT_BACKOFF_UNTIL.get(self._backoff_key)
        if backoff_until and time.time() < backoff_until:
            log.debug(
                "llama.cpp endpoint in chat-failure backoff — {url}",
                url=self.base_url,
            )
            return
        if backoff_until:
            _ENDPOINT_BACKOFF_UNTIL.pop(self._backoff_key, None)

        probe_failed_until = _PROBE_FAILED_UNTIL.get(self._backoff_key)
        if probe_failed_until and time.time() < probe_failed_until:
            # A probe of this endpoint failed moments ago; do not spend
            # another round-trip (and another warning) finding that out.
            log.debug("llama.cpp endpoint recently unreachable — {url}", url=self.base_url)
            return

        self._probe_health(timeout=5)
        if self.is_available:
            log.info("llama.cpp server connected — {url}", url=self.base_url)

    def _probe_health(self, timeout: float, deadline: float | None = None) -> bool:
        """Probe /health; cache failures; fetch n_ctx on success.

        A probe cut short by the caller's ``deadline`` says nothing about the
        endpoint: it returns False, caches nothing, and the next call probes again.

        Unavailability is warned once per endpoint per outage (later probes
        that still fail log at debug); the first success after an outage
        logs the recovery at info.
        """
        try:
            resp = requests.get(
                f"{self.base_url}/health",
                timeout=_http_timeout(self.connect_timeout, timeout, deadline),
            )
            self.is_available = resp.status_code == 200
        except Exception as exc:
            self.is_available = False
            if _budget_ended_it(exc, deadline):
                return False

        if not self.is_available:
            _PROBE_FAILED_UNTIL[self._backoff_key] = time.time() + _PROBE_FAILURE_TTL_SECONDS
            if self._backoff_key not in _UNAVAILABLE_WARNED:
                _UNAVAILABLE_WARNED.add(self._backoff_key)
                log.warning(
                    "llama.cpp server not available at {url} — GRID will operate "
                    "without it (re-probed at most every {t:.0f}s; further misses at debug)",
                    url=self.base_url, t=_PROBE_FAILURE_TTL_SECONDS,
                )
            else:
                log.debug("llama.cpp server still unavailable at {url}", url=self.base_url)
            return False

        _PROBE_FAILED_UNTIL.pop(self._backoff_key, None)
        if self._backoff_key in _SUSPECT_ENDPOINTS and not self._answers_again(deadline):
            self.is_available = False
            return False
        if self._backoff_key in _UNAVAILABLE_WARNED:
            _UNAVAILABLE_WARNED.discard(self._backoff_key)
            log.info("llama.cpp server reachable again — {url}", url=self.base_url)
        self._refresh_ctx_size(deadline)
        if deadline is not None and time.monotonic() >= deadline:
            # /props may have been skipped. Marked available now, the client
            # would keep the default context size for good.
            self.is_available = False
        return self.is_available

    def _answers_again(self, deadline: float | None) -> bool:
        """Make an endpoint that hung prove it can answer (seconds, not a full timeout).

        Only a written token clears it. Still hung: back off again. Busy: a short
        backoff, so callers use another node meanwhile. Cut short by the caller's
        ``deadline``: it stays suspect and the next call checks again.
        """
        try:
            state = check_llama_server(
                self.base_url, self.model, connect_timeout=self.connect_timeout,
                make_timeout=lambda connect, read: _http_timeout(connect, read, deadline),
                prove_if_unsure_s=_PROOF_TIMEOUT_SECONDS,
            )
        except Exception as exc:
            if not _budget_ended_it(exc, deadline):
                _ENDPOINT_BACKOFF_UNTIL[self._backoff_key] = time.time() + _ENDPOINT_BACKOFF_SECONDS
                log.debug(
                    "llama.cpp endpoint passes /health but still gives no answer — {url}: {e}",
                    url=self.base_url, e=str(exc)[:200],
                )
            return False
        if state == BUSY:
            _ENDPOINT_BACKOFF_UNTIL[self._backoff_key] = time.time() + _BUSY_SUSPECT_BACKOFF_SECONDS
            return False
        _SUSPECT_ENDPOINTS.discard(self._backoff_key)
        log.info("llama.cpp endpoint answers again — {url}", url=self.base_url)
        return True

    def _refresh_ctx_size(self, deadline: float | None = None) -> None:
        """Read the per-slot context size from /props (not hardcoded)."""
        try:
            props = requests.get(
                f"{self.base_url}/props", timeout=_http_timeout(5, 5, deadline)
            ).json()
        except Exception:
            log.debug("Failed to fetch llama.cpp ctx_size, using default", exc_info=True)
            return
        n_ctx = _ctx_size_from_props(props)
        if n_ctx is None:
            return
        if _CTX_SIZE_BY_URL.get(self._backoff_key) != n_ctx:
            log.info("llama.cpp ctx_size={c} — {url}", c=n_ctx, url=self.base_url)
        _CTX_SIZE_BY_URL[self._backoff_key] = n_ctx
        self._ctx_size = n_ctx

    # ------------------------------------------------------------------
    # Knowledge loading (delegates to knowledge.loader)
    # ------------------------------------------------------------------
    def load_knowledge(self, doc_name: str) -> str | None:
        """Load a knowledge .md file.

        Parameters:
            doc_name: Filename (with or without .md extension).

        Returns:
            str: Document contents, or None if not found.
        """
        return load_knowledge_doc(self._knowledge_cache, doc_name)

    def load_all_knowledge(self) -> str:
        """Load and concatenate all knowledge .md files.

        Returns:
            str: Combined knowledge context.
        """
        return load_all_knowledge_docs(self._knowledge_cache)

    # ------------------------------------------------------------------
    # Chat completion (OpenAI-compatible)
    # ------------------------------------------------------------------
    def chat(
        self,
        messages: list[dict[str, str]],
        model: str | None = None,
        temperature: float = 0.3,
        num_predict: int | None = None,
        system_knowledge: list[str] | None = None,
        extra_metadata: dict | None = None,
        enable_thinking: bool | None = None,
        timeout_s: float | None = None,
    ) -> str | None:
        """Send a chat completion request to llama-server.

        Parameters:
            messages: List of message dicts with ``role`` and ``content`` keys.
            model: Model override (defaults to self.model).
            temperature: Sampling temperature.
            num_predict: Maximum tokens to generate.
            system_knowledge: List of knowledge doc names to inject into
                the system prompt as context.
            extra_metadata: Optional dict of A/B-test or call-site tags
                forwarded to the feedback-loop logger (Langfuse).
            enable_thinking: ``False`` asks a reasoning model's chat template
                to skip the thinking phase (llama-server
                ``chat_template_kwargs: {"enable_thinking": false}``,
                verified against the grid-svr Qwen3.8-27B oracle server on
                2026-11-04: finish=stop, no reasoning_content) and drops the
                reasoning headroom from max_tokens. Use it for structured
                answers. ``None`` keeps the server's default behaviour.
            timeout_s: The caller's remaining budget for the whole call:
                health check, context size, token counts and the answer. No
                request starts after it, and one under way is dropped when it
                runs out (which also stops the server generating).

        Prompts are fitted to the server's per-slot context (n_ctx from
        /props): an over-long prompt is counted with /tokenize and its
        longest message is truncated in the middle, so the request leaves
        room for an answer instead of failing with HTTP 400
        exceed_context_size_error. A 400 of that type is retried once,
        fitted to the n_ctx/n_prompt_tokens the server reported.

        Returns:
            str: The assistant's response text, or None if unavailable.
        """
        started = time.monotonic()
        deadline = None if timeout_s is None else started + timeout_s
        self.last_finish_reason = None
        if not self.is_available:
            # Honor an active chat-failure backoff window before spending a
            # network round-trip on a health re-check — the whole point of
            # _mark_chat_failure is that we already know this endpoint is bad.
            backoff_until = _ENDPOINT_BACKOFF_UNTIL.get(self._backoff_key)
            if backoff_until and time.time() < backoff_until:
                return None
            probe_failed_until = _PROBE_FAILED_UNTIL.get(self._backoff_key)
            if probe_failed_until and time.time() < probe_failed_until:
                return None
            # Retry health check — server may have started after us
            if not self._probe_health(timeout=3, deadline=deadline):
                return None

        # Inject knowledge into system message if requested
        messages = inject_knowledge(messages, system_knowledge, self._knowledge_cache)

        requested_num_predict = (
            self.default_num_predict
            if num_predict is None
            else max(num_predict, self.min_num_predict)
        )
        # Budget reasoning tokens on top of the requested content length —
        # otherwise a reasoning model spends the whole max_tokens thinking
        # and returns empty content (finish_reason=length, content="").
        # With thinking disabled there is no reasoning phase to budget for.
        gen_budget = requested_num_predict + (
            0 if enable_thinking is False else self.reasoning_headroom
        )

        payload: dict[str, Any] = {
            "model": model or self.model,
            "messages": messages,
            "max_tokens": gen_budget,
            "temperature": temperature,
            "stream": False,
        }
        if enable_thinking is not None:
            payload["chat_template_kwargs"] = {"enable_thinking": bool(enable_thinking)}

        start = time.monotonic()
        try:
            resp = None
            retry_prompt_tokens: int | None = None
            for attempt in range(2):
                fitted, prompt_tokens = self._fit_messages_to_context(
                    payload["messages"] if attempt else messages, requested_num_predict,
                    known_prompt_tokens=None if attempt == 0 else retry_prompt_tokens,
                    deadline=deadline,
                )
                payload["messages"] = fitted
                payload["max_tokens"] = self._clamp_generation(gen_budget, prompt_tokens)

                resp = _post_json(
                    f"{self.base_url}/v1/chat/completions", payload,
                    self.connect_timeout, self.timeout, deadline,
                )
                with _UNANSWERED_LOCK:
                    # Keep the time: a call still waiting must not count from
                    # before this answer when it is cut off later.
                    _UNANSWERED_WAIT[self._backoff_key] = (0.0, time.monotonic())
                if attempt == 0 and resp.status_code == 400:
                    retry_prompt_tokens = self._note_context_overflow(resp)
                    if retry_prompt_tokens is not None:
                        continue
                break
            latency_ms = (time.monotonic() - start) * 1000
            messages = payload["messages"]

            if resp.status_code >= 400:
                error_body = ""
                try:
                    error_body = resp.text[:500]
                except Exception:
                    log.debug("Failed to read llama.cpp error response body", exc_info=True)
                log.warning(
                    "llama.cpp chat {status} ({l:.0f}ms): {body}",
                    status=resp.status_code, l=latency_ms, body=error_body,
                )
                if resp.status_code >= 500:
                    self._mark_chat_failure(f"HTTP {resp.status_code}")
                return None

            data = resp.json()
            choice = data["choices"][0]
            raw_finish = choice.get("finish_reason")
            self.last_finish_reason = (
                raw_finish.strip()
                if isinstance(raw_finish, str) and raw_finish.strip()
                else None
            )
            message = choice["message"]
            content = message.get("content") or ""
            reasoning_content = message.get("reasoning_content") or ""
            if not content and reasoning_content:
                log.warning(
                    "llama.cpp chat returned reasoning without final content; "
                    "finish={finish}, max_tokens={max_tokens}, reasoning_chars={chars}",
                    finish=choice.get("finish_reason"),
                    max_tokens=payload["max_tokens"],
                    chars=len(reasoning_content),
                )
                return None
            # Strip stray <think>...</think> blocks (--reasoning-format=none mode):
            # some models embed reasoning inline even when we asked for separation.
            if "<think>" in content and "</think>" in content:
                import re as _re_strip
                content = _re_strip.sub(
                    r"<think>.*?</think>\s*", "", content, flags=_re_strip.DOTALL
                ).strip()
                if not content:
                    return None
            model_used = data.get("model", model or self.model)
            tokens = data.get("usage", {})
            log.debug(
                "llama.cpp chat — model={m}, latency={l:.0f}ms, prompt_tok={p}, gen_tok={g}",
                m=model_used,
                l=latency_ms,
                p=tokens.get("prompt_tokens", "?"),
                g=tokens.get("completion_tokens", "?"),
            )

            # Log to feedback loop for self-learning / Langfuse observability.
            # The call-site decides the tier (LOCAL/REASON/ORACLE), so we tag
            # tier="unknown" here and let metadata carry any A/B-test labels.
            try:
                from llm.feedback_loop import log_llm_call
                sys_msg = next((m["content"] for m in messages if m["role"] == "system"), "")
                usr_msg = next((m["content"] for m in messages if m["role"] == "user"), "")
                log_llm_call(
                    module="llamacpp",
                    tier="unknown",
                    system_prompt=sys_msg,
                    user_prompt=usr_msg[:2000],
                    output=content[:2000],
                    context_tokens=tokens.get("prompt_tokens", 0) or 0,
                    output_tokens=tokens.get("completion_tokens", 0) or 0,
                    latency_ms=int(latency_ms),
                    model=model_used,
                    provider="llamacpp",
                    metadata=dict(extra_metadata) if extra_metadata else None,
                )
            except Exception:
                pass  # never let logging break inference

            return content

        except Exception as exc:
            latency_ms = (time.monotonic() - start) * 1000
            log.warning(
                "llama.cpp chat failed ({l:.0f}ms): {err}",
                l=latency_ms,
                err=str(exc),
            )
            if _budget_ended_it(exc, deadline):
                self._note_budget_timeout(started)
            else:
                self._mark_chat_failure(str(exc), hung=_timed_out(exc))
            return None

    # ------------------------------------------------------------------
    # Prompt-budget fitting
    # ------------------------------------------------------------------
    def _count_prompt_tokens(
        self, messages: list[dict[str, str]], deadline: float | None = None,
    ) -> int | None:
        """Exact-ish prompt size via llama-server /tokenize, or None.

        /tokenize is served outside the generation slots, so it answers
        immediately even while the single REASON slot is busy (measured
        10ms on grid-svr 2026-11-04). Adds a small per-message allowance for
        the chat template's role markers.
        """
        text = "\n".join(str(m.get("content") or "") for m in messages)
        try:
            resp = _post_json(f"{self.base_url}/tokenize", {"content": text}, 5, 5, deadline)
            if resp.status_code != 200:
                return None
            tokens = resp.json().get("tokens")
        except Exception:
            log.debug("llama.cpp /tokenize failed", exc_info=True)
            return None
        if not isinstance(tokens, list):
            return None
        return len(tokens) + _PER_MESSAGE_TEMPLATE_TOKENS * len(messages)

    def _fit_messages_to_context(
        self,
        messages: list[dict[str, str]],
        requested_num_predict: int,
        known_prompt_tokens: int | None = None,
        deadline: float | None = None,
    ) -> tuple[list[dict[str, str]], int]:
        """Return (messages that fit n_ctx with answer room, prompt tokens).

        The answer keeps at least min(requested_num_predict, n_ctx // 4)
        tokens (never fewer than 256). Short prompts are not tokenized at
        all: a pessimistic 2 chars/token bound proves they fit. Once
        ``deadline`` has passed, sizes are estimated instead of counted.
        """
        n_ctx = int(getattr(self, "_ctx_size", None) or _DEFAULT_CTX_SIZE)
        answer_room = max(256, min(int(requested_num_predict), n_ctx // 4))
        limit = max(256, n_ctx - answer_room - _CONTEXT_SAFETY_TOKENS)

        def _chars(msgs: list[dict[str, str]]) -> int:
            return sum(len(str(m.get("content") or "")) for m in msgs)

        total_chars = _chars(messages)
        if known_prompt_tokens is None:
            pessimistic = int(total_chars / _PESSIMISTIC_CHARS_PER_TOKEN) + (
                _PER_MESSAGE_TEMPLATE_TOKENS * len(messages)
            )
            if pessimistic <= limit:
                return messages, int(total_chars / _FALLBACK_CHARS_PER_TOKEN)
            tokens = self._count_prompt_tokens(messages, deadline)
            if tokens is None:
                tokens = int(total_chars / _FALLBACK_CHARS_PER_TOKEN) + (
                    _PER_MESSAGE_TEMPLATE_TOKENS * len(messages)
                )
        else:
            tokens = known_prompt_tokens
        if tokens <= limit:
            return messages, tokens

        original_tokens = tokens
        fitted = [dict(m) for m in messages]
        for _ in range(4):
            if tokens <= limit:
                break
            chars_per_token = max(0.5, _chars(fitted) / max(tokens, 1))
            idx = max(range(len(fitted)), key=lambda i: len(str(fitted[i].get("content") or "")))
            content = str(fitted[idx].get("content") or "")
            if len(content) <= 256:
                break
            # Keep what fits, less a 5% margin on the kept part (a margin on
            # the cut would over-truncate when most of the message goes).
            keep = int((len(content) - (tokens - limit) * chars_per_token) * 0.95) - 64
            keep = max(128, min(keep, len(content) - 1))
            head = int(keep * 0.75)
            tail = keep - head
            fitted[idx]["content"] = (
                content[:head]
                + _TRUNCATION_MARKER.format(n=len(content) - keep)
                + (content[-tail:] if tail > 0 else "")
            )
            counted = self._count_prompt_tokens(fitted, deadline)
            tokens = counted if counted is not None else int(
                _chars(fitted) / chars_per_token
            ) + _PER_MESSAGE_TEMPLATE_TOKENS * len(fitted)
        log.info(
            "llama.cpp prompt truncated {a} -> {b} tokens to fit n_ctx={n} "
            "(answer room {r}) — {url}",
            a=original_tokens, b=tokens, n=n_ctx, r=answer_room, url=self.base_url,
        )
        return fitted, tokens

    def _clamp_generation(self, gen_budget: int, prompt_tokens: int) -> int:
        """max_tokens that keeps prompt + generation inside n_ctx."""
        max_ctx = int(getattr(self, "_ctx_size", None) or _DEFAULT_CTX_SIZE)
        available_for_gen = max(256, max_ctx - prompt_tokens - _CONTEXT_SAFETY_TOKENS)
        if gen_budget > available_for_gen:
            log.debug(
                "Clamping max_tokens {orig} → {clamped} (prompt={p} tok)",
                orig=gen_budget, clamped=available_for_gen, p=prompt_tokens,
            )
            return available_for_gen
        return gen_budget

    def _note_context_overflow(self, resp: Any) -> int | None:
        """On a 400 exceed_context_size_error, learn n_ctx; return prompt size.

        Returns the server-reported n_prompt_tokens when the error is a
        context overflow (so the caller can refit and retry once), else None.
        """
        try:
            body = resp.json()
        except Exception:
            return None
        error = body.get("error") if isinstance(body, dict) else None
        if not isinstance(error, dict) or error.get("type") != "exceed_context_size_error":
            return None
        n_ctx = error.get("n_ctx")
        if isinstance(n_ctx, int) and n_ctx > 0:
            self._ctx_size = n_ctx
            _CTX_SIZE_BY_URL[self._backoff_key] = n_ctx
        n_prompt = error.get("n_prompt_tokens")
        if not isinstance(n_prompt, int) or n_prompt <= 0:
            return None
        log.info(
            "llama.cpp context overflow ({p} prompt tokens > n_ctx {n}) — refitting once",
            p=n_prompt, n=self._ctx_size,
        )
        return n_prompt

    def _note_budget_timeout(self, waiting_since: float) -> None:
        """Record a call cut off by its caller's budget, not by our timeout.

        One short wait does not show that the endpoint is broken: backing off
        on it would let an 18 s caller switch the model off for a 90 s caller.
        So the waits add up until any answer clears them (overlapping calls
        count once), and the endpoint backs off when they reach the client's
        own timeout, the same evidence one uncut call would have needed.
        """
        now = time.monotonic()
        with _UNANSWERED_LOCK:
            waited, counted_to = _UNANSWERED_WAIT.get(self._backoff_key, (0.0, waiting_since))
            waited += max(0.0, now - max(waiting_since, counted_to))
            hung = waited >= self.timeout
            _UNANSWERED_WAIT[self._backoff_key] = (0.0 if hung else waited, now)
        if hung:
            self._mark_chat_failure(f"no answer in {waited:.0f}s of budgeted waits", hung=True)

    def _mark_chat_failure(self, reason: str, hung: bool = False) -> None:
        """Back off endpoints that pass /health but fail real chat calls.

        After a hang the endpoint must also show that it answers before it is
        used again. So must the other routes to the same GPU; they get no
        backoff, because the route itself may be what failed.
        """
        self.is_available = False
        if hung:
            siblings = _same_gpu_urls(self._backoff_key)
            _SUSPECT_ENDPOINTS.update({self._backoff_key}, siblings)
            with _CLIENTS_LOCK:
                for client in list(_CLIENTS):
                    if client._backoff_key == self._backoff_key or client._backoff_key in siblings:
                        client.is_available = False
        _ENDPOINT_BACKOFF_UNTIL[self._backoff_key] = time.time() + _ENDPOINT_BACKOFF_SECONDS
        log.warning(
            "llama.cpp endpoint disabled for {s:.0f}s after chat failure — {url}: {reason}",
            s=_ENDPOINT_BACKOFF_SECONDS,
            url=self.base_url,
            reason=reason[:200],
        )

    # ------------------------------------------------------------------
    # Generate (single-turn — mapped to chat with one message)
    # ------------------------------------------------------------------
    def generate(
        self,
        prompt: str,
        model: str | None = None,
        system: str | None = None,
        temperature: float = 0.3,
        num_predict: int | None = None,
        extra_metadata: dict | None = None,
        enable_thinking: bool | None = None,
    ) -> str | None:
        """Single-turn generation via chat endpoint.

        Parameters:
            prompt: The user prompt.
            model: Model override.
            system: System prompt.
            temperature: Sampling temperature.
            num_predict: Max tokens.
            extra_metadata: Optional A/B-test / call-site tags forwarded
                to the feedback-loop logger via ``chat()``.

        Returns:
            str: Generated text, or None if unavailable.
        """
        messages: list[dict[str, str]] = []
        if system:
            messages.append({"role": "system", "content": system})
        messages.append({"role": "user", "content": prompt})

        return self.chat(
            messages,
            model=model,
            temperature=temperature,
            num_predict=num_predict,
            extra_metadata=extra_metadata,
            enable_thinking=enable_thinking,
        )

    # ------------------------------------------------------------------
    # Embeddings
    # ------------------------------------------------------------------
    def embed(
        self,
        texts: list[str],
        model: str | None = None,
    ) -> list[list[float]] | None:
        """Generate embeddings for a list of texts.

        Uses llama-server's /v1/embeddings endpoint. Requires
        the server to be started with an embedding-capable model
        or a separate embedding server.

        Parameters:
            texts: Strings to embed.
            model: Embedding model override.

        Returns:
            list[list[float]]: One embedding vector per input, or None.
        """
        if not self.is_available:
            return None

        payload: dict[str, Any] = {
            "model": model or self.embed_model,
            "input": texts,
        }

        try:
            resp = requests.post(
                f"{self.base_url}/v1/embeddings",
                json=payload,
                timeout=(self.connect_timeout, self.timeout),
            )
            resp.raise_for_status()
            data = resp.json()

            embeddings = [item["embedding"] for item in data["data"]]
            log.debug(
                "llama.cpp embed — {n} texts, dim={d}",
                n=len(texts),
                d=len(embeddings[0]) if embeddings else 0,
            )
            return embeddings

        except Exception as exc:
            log.warning("llama.cpp embed failed: {err}", err=str(exc))
            return None

    # ------------------------------------------------------------------
    # Model management
    # ------------------------------------------------------------------
    def list_models(self) -> list[dict[str, Any]]:
        """List models loaded by the server.

        Returns:
            list[dict]: Model metadata dicts, or empty list.
        """
        try:
            resp = requests.get(f"{self.base_url}/v1/models", timeout=5)
            resp.raise_for_status()
            return resp.json().get("data", [])
        except Exception as exc:
            log.debug("Could not list llama.cpp models: {err}", err=str(exc))
            return []

    def get_model_names(self) -> list[str]:
        """Return just the model name strings.

        Returns:
            list[str]: Model IDs loaded by the server.
        """
        return [m.get("id", "") for m in self.list_models()]

    def pull_model(self, model_name: str) -> bool:
        """No-op — llama-server loads models at startup.

        Use scripts/start_llamacpp.sh --model /path/to/model.gguf
        to change the model.

        Returns:
            bool: Always False (not supported).
        """
        log.warning(
            "pull_model not supported for llama.cpp — "
            "restart the server with the desired model"
        )
        return False

    # ------------------------------------------------------------------
    # Health check
    # ------------------------------------------------------------------
    def health_check(self) -> dict[str, Any]:
        """Return a structured health-check result.

        llama-server exposes /health which returns JSON with:
        - status: "ok" | "loading model" | "error"
        - slots_idle / slots_processing (if --metrics enabled)

        Returns:
            dict: Keys ``available``, ``latency_ms``, ``models``, ``endpoint``,
                  ``slots_idle``, ``slots_processing``.
        """
        result: dict[str, Any] = {
            "available": False,
            "latency_ms": None,
            "models": [],
            "endpoint": self.base_url,
            "slots_idle": None,
            "slots_processing": None,
        }

        start = time.monotonic()
        try:
            resp = requests.get(f"{self.base_url}/health", timeout=5)
            latency = (time.monotonic() - start) * 1000
            if resp.status_code == 200:
                data = resp.json() if resp.headers.get("content-type", "").startswith("application/json") else {}
                result["available"] = data.get("status", "ok") == "ok"
                result["latency_ms"] = round(latency, 1)
                result["slots_idle"] = data.get("slots_idle")
                result["slots_processing"] = data.get("slots_processing")
                result["models"] = self.get_model_names()
        except Exception:
            log.debug("llama.cpp health check failed — server may be offline", exc_info=True)

        if self._backoff_key in _SUSPECT_ENDPOINTS:
            # /health says nothing about an endpoint that hung; chat() checks it.
            result["available"] = False
        self.is_available = result["available"]
        return result

    # ------------------------------------------------------------------
    # Server metrics (llama-server specific)
    # ------------------------------------------------------------------
    def get_metrics(self) -> dict[str, Any] | None:
        """Fetch Prometheus-style metrics from llama-server.

        Only available if server was started with --metrics flag.

        Returns:
            dict: Parsed metrics, or None if unavailable.
        """
        try:
            resp = requests.get(f"{self.base_url}/metrics", timeout=5)
            if resp.status_code != 200:
                return None

            # Parse Prometheus text format into a simple dict
            metrics: dict[str, Any] = {}
            for line in resp.text.strip().split("\n"):
                if line.startswith("#"):
                    continue
                parts = line.split(" ", 1)
                if len(parts) == 2:
                    try:
                        metrics[parts[0]] = float(parts[1])
                    except ValueError:
                        metrics[parts[0]] = parts[1]

            return metrics

        except Exception:
            return None


# ---------------------------------------------------------------------------
# Module-level singleton
# ---------------------------------------------------------------------------

def get_client() -> LlamaCppClient:
    """Return a cached LlamaCppClient singleton.

    Returns:
        LlamaCppClient: Shared client instance.
    """
    global _client_instance
    if _client_instance is None:
        from config import settings

        _client_instance = LlamaCppClient(
            base_url=settings.LLAMACPP_BASE_URL,
            model=settings.LLAMACPP_CHAT_MODEL,
            embed_model=settings.LLAMACPP_EMBED_MODEL,
            timeout=settings.LLAMACPP_TIMEOUT_SECONDS,
        )
    return _client_instance


if __name__ == "__main__":
    client = get_client()
    hc = client.health_check()
    print(f"Available: {hc['available']}")
    print(f"Latency:   {hc['latency_ms']}ms")
    print(f"Models:    {hc['models']}")
    print(f"Endpoint:  {hc['endpoint']}")
    print(f"Slots:     idle={hc['slots_idle']}, processing={hc['slots_processing']}")

    metrics = client.get_metrics()
    if metrics:
        print(f"Metrics:   {len(metrics)} entries")
