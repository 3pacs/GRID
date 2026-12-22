"""Signing, keyring and worker binding for the compute coordinator's sign-in.

Unit tests for ``utils/coordinator_auth.py``; the coordinator's use of it is in
``tests/test_compute_coordinator_auth.py``. Design:
``docs/security/compute-coordinator-auth.md``. Secrets are generated per test,
never written as literals.
"""

from __future__ import annotations

import json
import os
import secrets

import pytest
import requests

from utils import coordinator_auth as ca

NOW = 1_800_000_000.0


def new_secret() -> str:
    return secrets.token_hex(32)


def keyring_doc(**secrets_by_key: list[str]) -> dict:
    roles = {
        "x99-hex": (["worker"], ["x99-hex", "x99-hex-w*"]),
        "producer": (["producer"], []),
        "operator": (["operator"], []),
        "audit": (["reader"], []),
    }
    keys = []
    for key_id, key_secrets in secrets_by_key.items():
        key_roles, hosts = roles[key_id]
        keys.append({"key_id": key_id, "roles": key_roles, "hosts": hosts, "secrets": key_secrets})
    return {"keys": keys}


def verifier(doc: dict, *, clock=lambda: NOW, **kwargs) -> ca.Verifier:
    principals = ca.parse_keyring(doc)
    return ca.Verifier(
        lambda: (principals, None),
        allowed_networks=ca.parse_networks(ca.DEFAULT_ALLOWED_NETWORKS),
        clock=clock,
        **kwargs,
    )


def signed(key_id: str, secret: str, method: str, target: str, body: bytes = b"", at: float = NOW) -> dict:
    return ca.RequestSigner(key_id, secret, clock=lambda: at).headers(method, target, body)


COMPLETE = ("POST", "/jobs/{job_id}/complete")
READ = ("GET", "/jobs")


# ── Signing ───────────────────────────────────────────────────


def test_signed_request_verifies() -> None:
    secret = new_secret()
    v = verifier(keyring_doc(**{"x99-hex": [secret]}))
    body = b'{"job_id": 7, "worker_id": 3, "output": {}}'
    headers = signed("x99-hex", secret, "POST", "/jobs/7/complete", body)

    decision = v.verify("POST", COMPLETE, "/jobs/7/complete", body, headers, "100.70.1.2")

    assert decision.ok and decision.principal.key_id == "x99-hex"


@pytest.mark.parametrize("change", ["body", "target", "method", "key"])
def test_signature_covers_body_target_method_and_key(change: str) -> None:
    worker_secret, producer_secret = new_secret(), new_secret()
    v = verifier(keyring_doc(**{"x99-hex": [worker_secret], "producer": [producer_secret]}))
    body = b'{"job_id": 7, "worker_id": 3, "output": {"score": 0.1}}'
    headers = signed("x99-hex", worker_secret, "POST", "/jobs/7/complete", body)
    method, target = "POST", "/jobs/7/complete"
    if change == "body":
        body = body.replace(b"0.1", b"0.9")  # a forged result under a captured header
    elif change == "target":
        target = "/jobs/8/complete"
    elif change == "method":
        method = "PUT"
    else:
        headers = {**headers, ca.HEADER_KEY_ID: "producer"}

    decision = v.verify(method, COMPLETE, target, body, headers, "100.70.1.2")

    assert not decision.ok and decision.status == 401 and decision.reason == "bad signature"


def test_unsigned_request_is_refused_with_401() -> None:
    v = verifier(keyring_doc(**{"audit": [new_secret()]}))
    decision = v.verify("GET", READ, "/jobs", b"", {}, "127.0.0.1")
    assert (decision.ok, decision.status, decision.reason) == (False, 401, "unsigned request")


def test_unknown_key_and_malformed_headers_are_refused() -> None:
    secret = new_secret()
    v = verifier(keyring_doc(**{"audit": [secret]}))
    unknown = signed("nobody", secret, "GET", "/jobs")
    assert v.verify("GET", READ, "/jobs", b"", unknown, "127.0.0.1").reason == "unknown key"
    malformed = {**signed("audit", secret, "GET", "/jobs"), ca.HEADER_SIGNATURE: "zz"}
    assert v.verify("GET", READ, "/jobs", b"", malformed, "127.0.0.1").reason == "malformed signature headers"


@pytest.mark.parametrize("skew", [-61, 61])
def test_stale_or_future_timestamp_is_refused(skew: int) -> None:
    secret = new_secret()
    v = verifier(keyring_doc(**{"audit": [secret]}))
    headers = signed("audit", secret, "GET", "/jobs", at=NOW + skew)
    assert v.verify("GET", READ, "/jobs", b"", headers, "127.0.0.1").reason == "timestamp outside the allowed window"


def test_replayed_request_is_refused() -> None:
    secret = new_secret()
    v = verifier(keyring_doc(**{"producer": [secret]}))
    body = b'{"job_type": "BACKTEST", "name": "x"}'
    headers = signed("producer", secret, "POST", "/jobs", body)
    route = ("POST", "/jobs")
    assert v.verify("POST", route, "/jobs", body, headers, "127.0.0.1").ok
    replay = v.verify("POST", route, "/jobs", body, headers, "127.0.0.1")
    assert (replay.ok, replay.status, replay.reason) == (False, 401, "replayed nonce")


def test_bad_signatures_do_not_fill_the_nonce_cache() -> None:
    v = verifier(keyring_doc(**{"audit": [new_secret()]}))
    forged = signed("audit", new_secret(), "GET", "/jobs")
    assert v.verify("GET", READ, "/jobs", b"", forged, "127.0.0.1").reason == "bad signature"
    assert v.nonces._seen == {}


def test_full_nonce_cache_fails_closed() -> None:
    secret = new_secret()
    v = verifier(keyring_doc(**{"audit": [secret]}), nonces=ca.NonceCache(max_entries=1))
    assert v.verify("GET", READ, "/jobs", b"", signed("audit", secret, "GET", "/jobs"), "127.0.0.1").ok
    second = v.verify("GET", READ, "/jobs", b"", signed("audit", secret, "GET", "/jobs"), "127.0.0.1")
    assert (second.ok, second.status, second.reason) == (False, 503, "nonce cache full")


@pytest.mark.parametrize("host,allowed", [
    ("127.0.0.1", True),
    ("::1", True),
    ("100.75.185.36", True),
    ("fd7a:115c:a1e0::1", True),
    ("::ffff:127.0.0.1", True),
    ("192.168.1.50", False),
    ("10.0.0.5", False),
    ("203.0.113.9", False),
    ("testclient", False),
    (None, False),
])
def test_source_address_must_be_loopback_or_tailnet(host, allowed: bool) -> None:
    secret = new_secret()
    v = verifier(keyring_doc(**{"audit": [secret]}))
    decision = v.verify("GET", READ, "/jobs", b"", signed("audit", secret, "GET", "/jobs"), host)
    assert decision.ok is allowed
    if not allowed:
        assert (decision.status, decision.reason) == (403, "source address not allowed")


def test_health_is_public_from_anywhere() -> None:
    v = verifier(keyring_doc(**{"audit": [new_secret()]}))
    assert v.verify("GET", ("GET", "/health"), "/health", b"", {}, "203.0.113.9").ok


def test_missing_keyring_fails_closed_with_503() -> None:
    v = ca.Verifier(lambda: (None, "keyring unreadable: FileNotFoundError"),
                    allowed_networks=ca.parse_networks("127.0.0.0/8"), clock=lambda: NOW)
    headers = signed("audit", new_secret(), "GET", "/jobs")
    decision = v.verify("GET", READ, "/jobs", b"", headers, "127.0.0.1")
    assert (decision.ok, decision.status) == (False, 503)


# ── Roles ─────────────────────────────────────────────────────


@pytest.mark.parametrize("key_id,route,allowed", [
    ("audit", ("GET", "/jobs"), True),
    ("audit", ("POST", "/jobs"), False),
    ("audit", COMPLETE, False),
    ("producer", ("POST", "/jobs"), True),
    ("producer", COMPLETE, False),
    ("producer", ("POST", "/jobs/{job_id}/validate"), False),
    ("x99-hex", COMPLETE, True),
    ("x99-hex", ("POST", "/jobs"), False),
    ("x99-hex", ("POST", "/jobs/{job_id}/assimilate"), False),
    ("operator", ("POST", "/jobs/{job_id}/assimilate"), True),
    ("operator", ("POST", "/jobs/{job_id}/cancel"), True),
    ("operator", COMPLETE, False),
])
def test_roles_limit_endpoints(key_id: str, route, allowed: bool) -> None:
    secret = new_secret()
    v = verifier(keyring_doc(**{key_id: [secret]}))
    target = route[1].replace("{job_id}", "7")
    decision = v.verify(route[0], route, target, b"", signed(key_id, secret, route[0], target), "127.0.0.1")
    assert decision.ok is allowed
    if not allowed:
        assert decision.status == 403


def test_every_coordinator_route_is_classified() -> None:
    """A new endpoint must be given a role (or made public) before it ships."""
    from scripts import compute_coordinator as coordinator

    known = set(ca.PUBLIC_ROUTES).union(*ca.ROLE_ROUTES.values())
    unclassified = set()
    for route in coordinator.app.routes:
        methods = getattr(route, "methods", None) or set()
        if getattr(route, "include_in_schema", False) is False:
            continue  # FastAPI's own /docs and /openapi.json
        for method in methods - {"HEAD", "OPTIONS"}:
            if (method, route.path) not in known:
                unclassified.add((method, route.path))
    assert unclassified == set()


# ── Rotation and the keyring file ─────────────────────────────


def test_either_of_two_secrets_verifies_during_rotation() -> None:
    old, new = new_secret(), new_secret()
    v = verifier(keyring_doc(**{"x99-hex": [old, new]}))
    for secret in (old, new):
        headers = signed("x99-hex", secret, "GET", "/jobs")
        assert v.verify("GET", READ, "/jobs", b"", headers, "100.70.1.2").ok


def test_keyring_file_reloads_on_change_and_fails_closed_on_a_bad_edit(tmp_path) -> None:
    path = tmp_path / "keyring.json"
    old, new = new_secret(), new_secret()
    path.write_text(json.dumps(keyring_doc(**{"audit": [old]})))
    keyring = ca.KeyringFile(path)
    principals, error = keyring.load()
    assert error is None and principals["audit"].secrets == (old,)

    path.write_text(json.dumps(keyring_doc(**{"audit": [new]})))
    os.utime(path, ns=(1, 1))  # force a different mtime on fast filesystems
    principals, error = keyring.load()
    assert error is None and principals["audit"].secrets == (new,)

    path.write_text("{not json")
    os.utime(path, ns=(2, 2))
    principals, error = keyring.load()
    assert principals is None and error == "keyring invalid: JSONDecodeError"


@pytest.mark.parametrize("entry,message", [
    ({"key_id": "a b", "roles": ["reader"], "secrets": ["s" * 40]}, "key_id"),
    ({"key_id": "a", "roles": ["root"], "secrets": ["s" * 40]}, "roles"),
    ({"key_id": "a", "roles": ["worker"], "secrets": ["s" * 40]}, "no hosts"),
    ({"key_id": "a", "roles": ["reader"], "secrets": ["short"]}, "secrets"),
    ({"key_id": "a", "roles": ["reader"], "secrets": ["s" * 40] * 3}, "secrets"),
])
def test_keyring_rejects_bad_entries_without_echoing_secrets(entry: dict, message: str) -> None:
    with pytest.raises(ca.KeyringError) as info:
        ca.parse_keyring({"keys": [entry]})
    assert message in str(info.value)
    assert "s" * 40 not in str(info.value)


def test_principal_repr_hides_secrets() -> None:
    secret = new_secret()
    principal = ca.parse_keyring(keyring_doc(**{"audit": [secret]}))["audit"]
    assert secret not in repr(principal)
    assert secret not in repr(ca.RequestSigner("audit", secret))


# ── Client ────────────────────────────────────────────────────


def test_requests_hook_signs_exactly_what_is_sent() -> None:
    secret = new_secret()
    v = verifier(keyring_doc(**{"x99-hex": [secret]}), clock=lambda: __import__("time").time())
    prepared = requests.Request(
        "POST", "http://100.75.185.36:8100/jobs/claim",
        params={"worker_id": 3, "exclude_types": "HUMAN_LLM_QUERY,DATA_PULL"},
    ).prepare()
    ca.RequestSigner("x99-hex", secret)(prepared)

    # What the coordinator sees as raw_path + query_string is prepared.path_url.
    decision = v.verify("POST", ("POST", "/jobs/claim"), prepared.path_url, b"", prepared.headers, "100.70.1.2")
    assert decision.ok, decision.reason


def test_client_auth_is_none_without_a_key_and_loud_when_half_set(monkeypatch) -> None:
    monkeypatch.delenv("COMPUTE_COORDINATOR_KEY_ID", raising=False)
    monkeypatch.delenv("COMPUTE_COORDINATOR_SECRET", raising=False)
    from config import settings

    monkeypatch.setattr(settings, "COMPUTE_COORDINATOR_KEY_ID", "", raising=False)
    monkeypatch.setattr(settings, "COMPUTE_COORDINATOR_SECRET", "", raising=False)
    assert ca.client_auth() is None
    assert ca.request_kwargs() == {}

    monkeypatch.setenv("COMPUTE_COORDINATOR_KEY_ID", "x99-hex")
    with pytest.raises(ValueError, match="secret"):
        ca.request_kwargs()

    monkeypatch.setenv("COMPUTE_COORDINATOR_SECRET", new_secret())
    assert isinstance(ca.request_kwargs()["auth"], ca.RequestSigner)


# ── Worker binding ────────────────────────────────────────────

WORKERS = {3: "x99-hex-w1", 4: "i7gen10-w1"}
JOBS = {7: 3, 8: 4, 9: None}


def binding(route, *, path=None, query=None, body=None, key_id="x99-hex"):
    principal = ca.parse_keyring(keyring_doc(**{key_id: [new_secret()]}))[key_id]
    return ca.worker_binding_error(
        principal, route,
        path_params=path or {}, query=query or {}, body=body or {},
        worker_hostname=WORKERS.get,
        job_worker=lambda job_id: (job_id in JOBS, JOBS.get(job_id)),
    )


def test_worker_registers_only_its_own_hostnames() -> None:
    assert binding(ca.REGISTER_ROUTE, body={"hostname": "x99-hex-w2"}) is None
    assert binding(ca.REGISTER_ROUTE, body={"hostname": "x99-hex"}) is None
    assert binding(ca.REGISTER_ROUTE, body={"hostname": "gridz4"}) == "key may not register this hostname"


def test_worker_acts_only_as_its_own_worker_rows() -> None:
    assert binding(ca.HEARTBEAT_ROUTE, path={"worker_id": "3"}) is None
    assert binding(ca.HEARTBEAT_ROUTE, path={"worker_id": "4"}) == "key does not own this worker"
    assert binding(ca.CLAIM_ROUTE, query={"worker_id": "4"}) == "key does not own this worker"
    assert binding(ca.CLAIM_ROUTE, query={"worker_id": "999"}) == "key does not own this worker"
    assert binding(ca.CLAIM_ROUTE, query={}) == "request names no worker"


def test_worker_completes_only_jobs_assigned_to_it() -> None:
    ok = {"job_id": 7, "worker_id": 3}
    assert binding(ca.COMPLETE_ROUTE, path={"job_id": "7"}, body=ok) is None
    # Someone else's job, claimed by worker 4.
    assert binding(ca.COMPLETE_ROUTE, path={"job_id": "8"}, body={"job_id": 8, "worker_id": 3}) \
        == "job is not assigned to this worker"
    # A job nobody claimed yet.
    assert binding(ca.COMPLETE_ROUTE, path={"job_id": "9"}, body={"job_id": 9, "worker_id": 3}) \
        == "job is not assigned to this worker"
    # Body and path disagree.
    assert binding(ca.COMPLETE_ROUTE, path={"job_id": "8"}, body=ok) == "result's job_id does not match the path"
    # Claiming to be another host's worker.
    assert binding(ca.COMPLETE_ROUTE, path={"job_id": "8"}, body={"job_id": 8, "worker_id": 4}) \
        == "key does not own this worker"
    assert binding(ca.START_ROUTE, path={"job_id": "8"}, query={"worker_id": "3"}) \
        == "job is not assigned to this worker"


def test_unknown_job_is_left_to_the_endpoint() -> None:
    assert binding(ca.COMPLETE_ROUTE, path={"job_id": "404"}, body={"job_id": 404, "worker_id": 3}) is None


def test_replay_late_in_the_window_is_refused() -> None:
    secret = new_secret()
    now = [NOW]
    v = verifier(keyring_doc(**{"producer": [secret]}), clock=lambda: now[0])
    body = b'{"job_type": "BACKTEST", "name": "x"}'
    headers = signed("producer", secret, "POST", "/jobs", body)
    route = ("POST", "/jobs")
    assert v.verify("POST", route, "/jobs", body, headers, "127.0.0.1").ok
    now[0] = NOW + 59  # still inside the 60 s window, so the nonce must still be remembered
    replay = v.verify("POST", route, "/jobs", body, headers, "127.0.0.1")
    assert (replay.ok, replay.reason) == (False, "replayed nonce")
    now[0] = NOW + 61  # past the window: refused for its timestamp, whatever the nonce store says
    assert v.verify("POST", route, "/jobs", body, headers, "127.0.0.1").reason \
        == "timestamp outside the allowed window"


def test_key_id_is_part_of_the_signed_string() -> None:
    """Two keys sharing one secret: a signature made as one does not verify as the other."""
    shared = new_secret()
    doc = {"keys": [
        {"key_id": "audit", "roles": ["reader"], "secrets": [shared]},
        {"key_id": "operator", "roles": ["operator"], "secrets": [shared]},
    ]}
    v = verifier(doc)
    target = "/jobs/7/cancel"
    headers = {**signed("audit", shared, "POST", target), ca.HEADER_KEY_ID: "operator"}
    decision = v.verify("POST", ("POST", "/jobs/{job_id}/cancel"), target, b"", headers, "127.0.0.1")
    assert (decision.ok, decision.reason) == (False, "bad signature")
    canonical = ca.canonical_request("POST", target, "1", "a" * 32, "audit", b"")
    assert b"\naudit\n" in canonical
