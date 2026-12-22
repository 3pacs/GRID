"""Signed requests for the compute coordinator (``scripts/compute_coordinator.py``, :8100).

Design and rollout: ``docs/security/compute-coordinator-auth.md``.

Every caller holds a key: an id and a secret, from its environment through
``config.py`` (``COMPUTE_COORDINATOR_KEY_ID`` / ``COMPUTE_COORDINATOR_SECRET``).
It signs each request with HMAC-SHA256 over the method, the exact path and
query it sends, a timestamp, a one-time nonce, its key id and the SHA-256 of
the body. The secret never crosses the wire, and a signature covers the body,
so a captured header cannot be put on a different result.

The coordinator holds a keyring file (``COMPUTE_COORDINATOR_KEYRING``). Each
key has roles (reader, worker, producer, operator) that decide which endpoints
it may call, and a worker key names the hostnames it may register and act as.
A key may list two secrets at once, so a secret can be rotated without
stopping the workers that use it.

``COMPUTE_COORDINATOR_AUTH_MODE`` decides what the coordinator does with the
verdict: ``off`` (default, no checks: today's behaviour), ``report`` (check
and log, refuse nothing) or ``enforce`` (refuse). This module only decides;
``scripts/compute_coordinator.py`` applies the mode.
"""

from __future__ import annotations

import fnmatch
import hashlib
import hmac
import ipaddress
import json
import os
import re
import secrets
import threading
import time
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

SCHEME = "GRID-COORD-HMAC-V1"

HEADER_KEY_ID = "X-Grid-Key-Id"
HEADER_TIMESTAMP = "X-Grid-Timestamp"
HEADER_NONCE = "X-Grid-Nonce"
HEADER_SIGNATURE = "X-Grid-Signature"

MODE_OFF = "off"
MODE_REPORT = "report"
MODE_ENFORCE = "enforce"
MODES = (MODE_OFF, MODE_REPORT, MODE_ENFORCE)

#: Shortest secret the keyring accepts (``secrets.token_hex(32)`` gives 64).
MIN_SECRET_CHARS = 32
DEFAULT_MAX_SKEW_SECONDS = 60
#: Loopback plus Tailscale's IPv4 (CGNAT) and IPv6 ranges.
DEFAULT_ALLOWED_NETWORKS = "127.0.0.0/8,::1/128,100.64.0.0/10,fd7a:115c:a1e0::/48"
#: Bound on remembered nonces. Only verified requests add one, so only key
#: holders can fill it; when full, new requests are refused (fail closed).
MAX_NONCES = 200_000

ROLE_READER = "reader"
ROLE_WORKER = "worker"
ROLE_PRODUCER = "producer"
ROLE_OPERATOR = "operator"
ROLES = frozenset({ROLE_READER, ROLE_WORKER, ROLE_PRODUCER, ROLE_OPERATOR})

Route = tuple[str, str]  # (METHOD, FastAPI path template)

PUBLIC_ROUTES: frozenset[Route] = frozenset({("GET", "/health")})

READ_ROUTES: frozenset[Route] = frozenset({
    ("GET", "/workers"),
    ("GET", "/jobs"),
    ("GET", "/jobs/{job_id}"),
    ("GET", "/stats"),
    ("GET", "/stats/queue"),
    ("GET", "/metadata/compute-inputs"),
    ("GET", "/auth/report"),
})

REGISTER_ROUTE: Route = ("POST", "/workers/register")
HEARTBEAT_ROUTE: Route = ("POST", "/workers/{worker_id}/heartbeat")
CLAIM_ROUTE: Route = ("POST", "/jobs/claim")
START_ROUTE: Route = ("POST", "/jobs/{job_id}/start")
COMPLETE_ROUTE: Route = ("POST", "/jobs/{job_id}/complete")

#: Routes that act as one worker: the caller must own that worker's hostname.
WORKER_BOUND_ROUTES: frozenset[Route] = frozenset({
    REGISTER_ROUTE, HEARTBEAT_ROUTE, CLAIM_ROUTE, START_ROUTE, COMPLETE_ROUTE,
})

ROLE_ROUTES: Mapping[str, frozenset[Route]] = {
    ROLE_READER: READ_ROUTES,
    ROLE_WORKER: READ_ROUTES | WORKER_BOUND_ROUTES,
    ROLE_PRODUCER: READ_ROUTES | {("POST", "/jobs"), ("POST", "/jobs/dry-run")},
    ROLE_OPERATOR: READ_ROUTES | {
        ("POST", "/jobs/{job_id}/cancel"),
        ("POST", "/jobs/{job_id}/validate"),
        ("POST", "/jobs/{job_id}/assimilate"),
    },
}

_KEY_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_NONCE_RE = re.compile(r"^[0-9a-f]{16,64}$")
_TIMESTAMP_RE = re.compile(r"^[0-9]{1,12}$")
_SIGNATURE_RE = re.compile(r"^[0-9a-f]{64}$")


# ── Signing (both sides) ──────────────────────────────────────


def canonical_request(
    method: str, target: str, timestamp: str, nonce: str, key_id: str, body: bytes,
) -> bytes:
    """The bytes a signature covers.

    ``target`` is the path and query exactly as sent (``/jobs/claim?worker_id=3``),
    not a re-encoded form, so client and server never disagree on encoding.
    """
    body_hash = hashlib.sha256(body or b"").hexdigest()
    return "\n".join(
        (SCHEME, method.upper(), target, timestamp, nonce, key_id, body_hash)
    ).encode("utf-8")


def sign(secret: str, canonical: bytes) -> str:
    return hmac.new(secret.encode("utf-8"), canonical, hashlib.sha256).hexdigest()


class RequestSigner:
    """Signs coordinator requests; pass as ``auth=`` to ``requests`` calls.

    ``requests`` calls any callable ``auth`` with the prepared request, so this
    needs no ``requests`` import (the coordinator imports this module too).
    """

    def __init__(self, key_id: str, secret: str, clock: Callable[[], float] = time.time) -> None:
        if not _KEY_ID_RE.match(key_id or ""):
            raise ValueError("coordinator key id must be 1-64 of A-Z a-z 0-9 . _ -")
        if len(secret or "") < MIN_SECRET_CHARS:
            raise ValueError(f"coordinator secret must be at least {MIN_SECRET_CHARS} characters")
        self.key_id = key_id
        self._secret = secret
        self._clock = clock

    def __repr__(self) -> str:  # never show the secret
        return f"RequestSigner(key_id={self.key_id!r})"

    def headers(self, method: str, target: str, body: bytes) -> dict[str, str]:
        timestamp = str(int(self._clock()))
        nonce = secrets.token_hex(16)
        canonical = canonical_request(method, target, timestamp, nonce, self.key_id, body)
        return {
            HEADER_KEY_ID: self.key_id,
            HEADER_TIMESTAMP: timestamp,
            HEADER_NONCE: nonce,
            HEADER_SIGNATURE: sign(self._secret, canonical),
        }

    def __call__(self, prepared: Any) -> Any:
        body = prepared.body
        if body is None:
            body = b""
        elif isinstance(body, str):
            body = body.encode("utf-8")
        elif not isinstance(body, (bytes, bytearray)):
            raise TypeError("coordinator requests must have a bytes body to be signed")
        prepared.headers.update(self.headers(prepared.method, prepared.path_url, bytes(body)))
        return prepared


def _setting(name: str) -> str:
    """Environment first, then ``config.settings`` (which also reads ``.env``).

    ``config`` is optional: an operator desktop running ``edge_ui.py`` may not
    have the server's settings, and a missing key must not break the import.
    """
    value = os.environ.get(name)
    if value:
        return value.strip()
    try:
        from config import settings
    except Exception:
        return ""
    return str(getattr(settings, name, "") or "").strip()


def client_auth(key_id: str | None = None, secret: str | None = None) -> RequestSigner | None:
    """This process's signer, or ``None`` when no key is configured.

    ``None`` sends requests unsigned, exactly as before; a coordinator in
    ``off`` or ``report`` mode still accepts them.
    """
    key_id = _setting("COMPUTE_COORDINATOR_KEY_ID") if key_id is None else key_id
    secret = _setting("COMPUTE_COORDINATOR_SECRET") if secret is None else secret
    if not key_id and not secret:
        return None
    return RequestSigner(key_id, secret)


def request_kwargs() -> dict[str, Any]:
    """``{"auth": signer}`` for ``requests`` calls to the coordinator, or ``{}``.

    Callers build this once at start, so a half-configured key (an id without
    a secret, a short secret) stops the process at once with a clear error
    instead of failing every request later.
    """
    signer = client_auth()
    return {"auth": signer} if signer is not None else {}


# ── Keyring (coordinator side) ────────────────────────────────


class KeyringError(ValueError):
    """The keyring file is missing or malformed."""


@dataclass(frozen=True)
class Principal:
    key_id: str
    roles: frozenset[str]
    hosts: tuple[str, ...] = ()
    secrets: tuple[str, ...] = field(default=(), repr=False)

    def may_call(self, route: Route) -> bool:
        return any(route in ROLE_ROUTES[role] for role in self.roles)

    def owns_host(self, hostname: Any) -> bool:
        if not isinstance(hostname, str) or not hostname:
            return False
        return any(fnmatch.fnmatchcase(hostname, pattern) for pattern in self.hosts)


def parse_keyring(data: Any) -> dict[str, Principal]:
    """Validate a keyring document: ``{"keys": [{key_id, roles, hosts?, secrets}]}``."""
    if not isinstance(data, dict) or not isinstance(data.get("keys"), list):
        raise KeyringError("keyring must be an object with a 'keys' list")
    principals: dict[str, Principal] = {}
    for index, entry in enumerate(data["keys"]):
        where = f"keys[{index}]"
        if not isinstance(entry, dict):
            raise KeyringError(f"{where} must be an object")
        key_id = entry.get("key_id")
        if not isinstance(key_id, str) or not _KEY_ID_RE.match(key_id):
            raise KeyringError(f"{where}.key_id must be 1-64 of A-Z a-z 0-9 . _ -")
        if key_id in principals:
            raise KeyringError(f"{where}.key_id {key_id!r} is listed twice")
        roles = entry.get("roles")
        if not isinstance(roles, list) or not roles or not set(roles) <= ROLES:
            raise KeyringError(f"{where}.roles must be a non-empty subset of {sorted(ROLES)}")
        hosts = entry.get("hosts", [])
        if not isinstance(hosts, list) or not all(isinstance(h, str) and h for h in hosts):
            raise KeyringError(f"{where}.hosts must be a list of hostname patterns")
        if ROLE_WORKER in roles and not hosts:
            raise KeyringError(f"{where} has the worker role but no hosts")
        key_secrets = entry.get("secrets")
        if (
            not isinstance(key_secrets, list)
            or not 1 <= len(key_secrets) <= 2
            or not all(isinstance(s, str) and len(s) >= MIN_SECRET_CHARS for s in key_secrets)
        ):
            raise KeyringError(
                f"{where}.secrets must hold one or two secrets of at least "
                f"{MIN_SECRET_CHARS} characters"
            )
        principals[key_id] = Principal(
            key_id=key_id,
            roles=frozenset(roles),
            hosts=tuple(hosts),
            secrets=tuple(key_secrets),
        )
    return principals


class KeyringFile:
    """Loads the keyring and reloads it when the file changes (no restart to rotate).

    A bad edit keeps nothing: the error is returned and every signed request
    is refused until the file is fixed (fail closed in ``enforce``).
    """

    def __init__(self, path: str | os.PathLike[str]) -> None:
        self.path = Path(path)
        self._lock = threading.Lock()
        self._stamp: tuple[int, int, int] | None = None
        self._principals: dict[str, Principal] | None = None
        self._error: str | None = None

    def load(self) -> tuple[dict[str, Principal] | None, str | None]:
        try:
            stat = self.path.stat()
        except OSError as exc:
            return None, f"keyring unreadable: {type(exc).__name__}"
        stamp = (stat.st_mtime_ns, stat.st_size, stat.st_ino)
        with self._lock:
            if stamp != self._stamp:
                try:
                    data = json.loads(self.path.read_text(encoding="utf-8"))
                    self._principals, self._error = parse_keyring(data), None
                except (OSError, ValueError) as exc:
                    # KeyringError and JSONDecodeError are both ValueErrors. The
                    # message names the field, never a secret value.
                    self._principals = None
                    self._error = f"keyring invalid: {exc}" if isinstance(exc, KeyringError) \
                        else f"keyring invalid: {type(exc).__name__}"
                self._stamp = stamp
            return self._principals, self._error


class NonceCache:
    """Remembers (key id, nonce) pairs until they could no longer verify."""

    def __init__(self, max_entries: int = MAX_NONCES) -> None:
        self.max_entries = max_entries
        self._seen: dict[tuple[str, str], float] = {}
        self._lock = threading.Lock()

    def add(self, key_id: str, nonce: str, now: float, ttl: float) -> str | None:
        """``None`` when the pair is new (and now remembered), else why it is refused."""
        with self._lock:
            key = (key_id, nonce)
            expires = self._seen.get(key)
            if expires is not None and expires > now:
                return "replayed nonce"
            if len(self._seen) >= self.max_entries:
                self._seen = {k: exp for k, exp in self._seen.items() if exp > now}
                if len(self._seen) >= self.max_entries:
                    return "nonce cache full"
            self._seen[key] = now + ttl
            return None


def parse_networks(spec: str) -> tuple[ipaddress.IPv4Network | ipaddress.IPv6Network, ...]:
    networks = []
    for part in (spec or "").split(","):
        part = part.strip()
        if part:
            networks.append(ipaddress.ip_network(part, strict=False))
    return tuple(networks)


def address_allowed(host: Any, networks: Iterable[ipaddress.IPv4Network | ipaddress.IPv6Network]) -> bool:
    try:
        address = ipaddress.ip_address(str(host))
    except ValueError:
        return False
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
        address = address.ipv4_mapped
    return any(address in network for network in networks)


@dataclass(frozen=True)
class Decision:
    ok: bool
    status: int = 200
    reason: str = "ok"
    principal: Principal | None = None


def _header(headers: Mapping[str, str], name: str) -> str:
    getter = getattr(headers, "get", None)
    value = getter(name) if getter else None
    if value is None:
        lowered = name.lower()
        for key, candidate in headers.items():
            if key.lower() == lowered:
                value = candidate
                break
    return (value or "").strip()


class Verifier:
    """Checks one request: network, signature, freshness, replay and role."""

    def __init__(
        self,
        keyring: Callable[[], tuple[dict[str, Principal] | None, str | None]],
        *,
        allowed_networks: Iterable[ipaddress.IPv4Network | ipaddress.IPv6Network],
        max_skew_seconds: int = DEFAULT_MAX_SKEW_SECONDS,
        nonces: NonceCache | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._keyring = keyring
        self.allowed_networks = tuple(allowed_networks)
        self.max_skew_seconds = max(int(max_skew_seconds), 1)
        self.nonces = nonces or NonceCache()
        self._clock = clock

    def verify(
        self,
        method: str,
        route: Route,
        target: str,
        body: bytes,
        headers: Mapping[str, str],
        client_host: Any,
    ) -> Decision:
        if route in PUBLIC_ROUTES:
            return Decision(True, reason="public route")
        if not address_allowed(client_host, self.allowed_networks):
            return Decision(False, 403, "source address not allowed")

        key_id = _header(headers, HEADER_KEY_ID)
        timestamp = _header(headers, HEADER_TIMESTAMP)
        nonce = _header(headers, HEADER_NONCE)
        signature = _header(headers, HEADER_SIGNATURE).lower()
        if not (key_id or timestamp or nonce or signature):
            return Decision(False, 401, "unsigned request")
        if not (
            _KEY_ID_RE.match(key_id)
            and _TIMESTAMP_RE.match(timestamp)
            and _NONCE_RE.match(nonce)
            and _SIGNATURE_RE.match(signature)
        ):
            return Decision(False, 401, "malformed signature headers")

        principals, error = self._keyring()
        if principals is None:
            return Decision(False, 503, error or "keyring unavailable")
        principal = principals.get(key_id)
        if principal is None:
            return Decision(False, 401, "unknown key")

        now = self._clock()
        if abs(now - int(timestamp)) > self.max_skew_seconds:
            return Decision(False, 401, "timestamp outside the allowed window", principal)

        canonical = canonical_request(method, target, timestamp, nonce, key_id, body)
        if not any(hmac.compare_digest(sign(s, canonical), signature) for s in principal.secrets):
            return Decision(False, 401, "bad signature", principal)

        # Only after the signature verifies, so strangers cannot fill the cache.
        refused = self.nonces.add(key_id, nonce, now, ttl=2 * self.max_skew_seconds + 1)
        if refused == "nonce cache full":
            return Decision(False, 503, refused, principal)
        if refused:
            return Decision(False, 401, refused, principal)

        if not principal.may_call(route):
            return Decision(False, 403, "key's roles do not allow this endpoint", principal)
        return Decision(True, reason="signed", principal=principal)


# ── Worker binding ────────────────────────────────────────────


def _as_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().lstrip("-").isdigit():
        return int(value.strip())
    return None


def worker_binding_error(
    principal: Principal,
    route: Route,
    *,
    path_params: Mapping[str, Any],
    query: Mapping[str, Any],
    body: Any,
    worker_hostname: Callable[[int], str | None],
    job_worker: Callable[[int], tuple[bool, int | None]],
) -> str | None:
    """Why ``principal`` may not act as the worker this request names, or ``None``.

    ``worker_hostname(id)`` returns that worker's hostname (``None`` if no such
    worker). ``job_worker(id)`` returns ``(exists, assigned_worker)``.

    A worker key may only register its own hostnames, heartbeat/claim as its
    own worker rows, and start or complete jobs assigned to that worker. The
    last check is what stops one worker (or a stolen key for one host) from
    writing results for jobs it never claimed.
    """
    if route not in WORKER_BOUND_ROUTES:
        return None
    body = body if isinstance(body, dict) else {}

    if route == REGISTER_ROUTE:
        if not principal.owns_host(body.get("hostname")):
            return "key may not register this hostname"
        return None

    if route == HEARTBEAT_ROUTE:
        worker_id = _as_int(path_params.get("worker_id"))
    elif route == COMPLETE_ROUTE:
        worker_id = _as_int(body.get("worker_id"))
    else:  # claim, start
        worker_id = _as_int(query.get("worker_id"))
    if worker_id is None:
        return "request names no worker"
    if not principal.owns_host(worker_hostname(worker_id)):
        return "key does not own this worker"

    if route in (START_ROUTE, COMPLETE_ROUTE):
        job_id = _as_int(path_params.get("job_id"))
        if job_id is None:
            return "request names no job"
        if route == COMPLETE_ROUTE and _as_int(body.get("job_id")) != job_id:
            return "result's job_id does not match the path"
        exists, assigned = job_worker(job_id)
        if exists and assigned != worker_id:
            return "job is not assigned to this worker"
    return None
