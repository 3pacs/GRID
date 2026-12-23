"""Pin who can admit a D0 hypothesis: the two keys in ``allowed_signers``, by fingerprint.

``parse_signers`` (tests in ``test_d0_admission.py``) checks the file's *form*: one line
per principal, the exact option string, a plain key type, no key under two principals.
It does not check *which* keys are listed, so a well-formed PR that swaps a key would pass
every other test. This file pins the fingerprints of the two keys that were added in
reviewed PRs:

- ``reviewer``: GRID #1823 (merged 2026-12-22), created by an independent Claude reviewer
  session on the operator's one-time approval (contract revision 8, section 10.7).
- ``operator``: GRID #1867 (merged 2026-12-22), committed by the operator himself. It is
  the key that signed contract revisions 9 and 10 (``docs/research/d0-contract-operator.pub``).

Changing either key means changing this file in the same reviewed PR, which makes the
change visible to the reviewer. Removing a key makes every signature it made fail
verification (``docs/research/d0-admission/README.md``).
"""

from __future__ import annotations

import base64
import hashlib
import struct
from pathlib import Path

import pytest

from analysis.d0_admission import REQUIRED_PRINCIPALS, parse_signers

ROOT = Path(__file__).resolve().parents[1]
SIGNERS = ROOT / "docs" / "research" / "d0-admission" / "allowed_signers"
CONTRACT_OPERATOR_PUB = ROOT / "docs" / "research" / "d0-contract-operator.pub"

PINNED = {
    "reviewer": "SHA256:JoCLAU+Sd4rrOF6R5JifW4nvqwNYsefg478k9y/RIHI",
    "operator": "SHA256:gUGusnnPzn6LtE4pbvbVJSiDKRQt+6sCJU736QvxHYc",
}


def fingerprint(key_b64: str) -> str:
    """OpenSSH's SHA256 fingerprint (what ``ssh-keygen -lf`` prints) of a base64 key blob."""
    digest = hashlib.sha256(base64.b64decode(key_b64, validate=True)).digest()
    return "SHA256:" + base64.b64encode(digest).decode("ascii").rstrip("=")


def blob_type(key_b64: str) -> str:
    """The key type written inside the blob itself (its first length-prefixed string)."""
    blob = base64.b64decode(key_b64, validate=True)
    (n,) = struct.unpack(">I", blob[:4])
    return blob[4:4 + n].decode("ascii")


def _signer_keys() -> dict[str, tuple[str, str]]:
    lines, errs = parse_signers(SIGNERS)
    assert errs == []
    return {p: (line.split()[2], line.split()[3]) for p, line in lines.items()}


@pytest.mark.unit
def test_fingerprint_matches_ssh_keygen_format():
    # The all-zero 32-byte ed25519 blob, a fixed vector computed independently of this module.
    blob = struct.pack(">I", 11) + b"ssh-ed25519" + struct.pack(">I", 32) + bytes(32)
    key = base64.b64encode(blob).decode("ascii")
    expected = "SHA256:" + base64.b64encode(hashlib.sha256(blob).digest()).decode("ascii").rstrip("=")
    assert fingerprint(key) == expected
    assert not fingerprint(key).endswith("=")
    assert blob_type(key) == "ssh-ed25519"


@pytest.mark.unit
def test_exactly_the_two_required_principals_are_listed():
    assert set(_signer_keys()) == set(REQUIRED_PRINCIPALS) == set(PINNED)


@pytest.mark.unit
@pytest.mark.parametrize("principal", sorted(PINNED))
def test_each_principal_has_its_pinned_key(principal):
    ktype, key = _signer_keys()[principal]
    assert fingerprint(key) == PINNED[principal]
    assert blob_type(key) == ktype == "ssh-ed25519"


@pytest.mark.unit
def test_the_operator_key_is_the_contract_signing_key():
    ktype, key = CONTRACT_OPERATOR_PUB.read_text(encoding="utf-8").split()[:2]
    assert ktype == "ssh-ed25519"
    assert fingerprint(key) == PINNED["operator"]
    assert _signer_keys()["operator"][1] == key


@pytest.mark.unit
def test_the_two_keys_differ():
    assert PINNED["reviewer"] != PINNED["operator"]
    keys = _signer_keys()
    assert keys["reviewer"][1] != keys["operator"][1]


@pytest.mark.unit
def test_a_swapped_key_would_fail_the_pin(tmp_path):
    """A well-formed file with a different operator key passes ``parse_signers`` but not the pin."""
    other = base64.b64encode(
        struct.pack(">I", 11) + b"ssh-ed25519" + struct.pack(">I", 32) + bytes(range(32))
    ).decode("ascii")
    text = SIGNERS.read_text(encoding="utf-8")
    swapped = text.replace(_signer_keys()["operator"][1], other)
    f = tmp_path / "allowed_signers"
    f.write_text(swapped, encoding="utf-8")
    lines, errs = parse_signers(f)
    assert errs == []
    assert fingerprint(lines["operator"].split()[3]) != PINNED["operator"]
