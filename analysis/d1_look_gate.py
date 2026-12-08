"""Admission-before-read gate for a D-track look (contract §8, gap G14; research only).

A look reads a holdout. The contract admits a hypothesis only after an authenticated admission
(``analysis.d0_admission``), so nothing may touch a holdout before that check has passed. This
module is the one door: ``run_look`` verifies the admission first and only then calls the reader
it was given. The reader is injected, so the gate holds no data access of its own and tests can
prove, with a recording reader, that a denied look makes **zero** reads.

The door is bound to committed state (G14 activation review on #1129, blocker B1). ``run_look``
takes only the hypothesis id and the reader. It reads the manifest from
``docs/research/d0-coverage-manifest-v0.json`` under :data:`COMMITTED_ROOT`, the checkout this
module was loaded from. It verifies the admission against that same root, so the contract,
``allowed_signers``, the signatures and every receipt come from the committed tree. It uses the
real UTC date. The request it hands the reader carries the digest of the manifest it verified.
A caller cannot supply a root, a manifest or a clock.

Fail-closed rules, each pinned by a test:

* No override. ``run_look`` has no ``accepted`` argument; whether the verifier is accepted is the
  committed ``VERIFIER_ACCEPTED`` flag and nothing else.
* No caller-supplied root, manifest or date. A committed manifest that cannot be read or parsed
  denies the look.
* The named hypothesis must itself be an ``ADMITTED`` row. ``admission_errors`` returns nothing
  for a manifest with no admitted rows, so an empty result alone is not permission.
* Any error from the verifier, for any ADMITTED row in the manifest, denies the look.
* A verifier that raises denies the look. A reader that is not callable denies it. A reader that
  raises is reported as ``READ_FAILED`` and is not retried.
* One call makes at most one read.

``_run_look`` is the private seam behind the door. It takes a manifest, root and date so that the
synthetic tests can exercise the admitted path with throwaway keys in a temporary tree. No module
outside ``tests/`` may call it; a test scans the repository for that.

This gate does not make a look, score anything or know any real holdout. It does not remember
earlier looks yet: one-look / spent-window accounting (contract §4, §7.2–7.3) is a
first-admission requirement and is not built here.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
import json
from pathlib import Path
from typing import Any, Callable, Mapping

from analysis import d0_admission as A
from analysis import d0_manifest as M

GATE_VERSION = "d1-look-gate-v2"
DENIED = "DENIED"
READ = "READ"
READ_FAILED = "READ_FAILED"

#: The committed repository the door binds to: the checkout holding this module, never a caller's.
COMMITTED_ROOT = Path(__file__).resolve().parents[1]


@dataclass(frozen=True)
class LookResult:
    """What one call did. ``events`` is the ordered log; a denied look has no ``read_started``."""

    status: str
    hypothesis: Any
    errors: tuple[str, ...]
    events: tuple[tuple[str, str], ...]
    data: Any = None


def _committed_manifest(root: Path) -> tuple[Any, str | None]:
    """The manifest as committed under ``root``, read once; ``(None, reason)`` if unreadable."""
    path = Path(root) / M.MANIFEST_PATH
    try:
        return json.loads(path.read_text(encoding="utf-8")), None
    except (OSError, UnicodeDecodeError, ValueError) as exc:
        return None, f"committed manifest unreadable ({type(exc).__name__}): {path}"


def _denials(manifest: Any, hypothesis: Any, reader: Any, repo_root: Path, today: date | None) -> list[str]:
    if not isinstance(hypothesis, str) or not hypothesis:
        return [f"hypothesis id must be a non-empty string, not {type(hypothesis).__name__}"]
    if A.frozen_hypothesis(hypothesis) is None:
        return [f"{hypothesis}: not a supported hypothesis (no frozen admission spec)"]
    if not callable(reader):
        return ["reader is not callable"]
    try:
        errs = A.admission_errors(manifest, repo_root=repo_root, today=today)
    except Exception as exc:  # noqa: BLE001 - a verifier that cannot answer has not admitted anything
        return [f"the admission verifier raised {type(exc).__name__}: {exc}"]
    if errs:
        return list(errs)
    rows = [h for h in manifest.get("hypotheses") or [] if isinstance(h, dict) and h.get("id") == hypothesis]
    if len(rows) != 1 or rows[0].get("status") != "ADMITTED":
        return [f"{hypothesis}: not an ADMITTED row in the manifest (nothing admitted is not permission to read)"]
    return []


def _run_look(manifest: Mapping[str, Any], hypothesis: str, reader: Callable[[dict[str, Any]], Any],
              *, repo_root: Path, today: date | None) -> LookResult:
    """The seam behind the door: verify ``hypothesis`` in ``manifest``; only then call ``reader`` once."""
    errs = _denials(manifest, hypothesis, reader, repo_root, today)
    if errs:
        return LookResult(DENIED, hypothesis, tuple(errs), (("denied", errs[0]),))
    spec = A.frozen_hypothesis(hypothesis)
    request = {"hypothesis": hypothesis, "window": spec["window"], "manifest_sha256": A.manifest_digest(manifest),
               "gate": GATE_VERSION}
    events = [("admission_verified", hypothesis), ("read_started", hypothesis)]
    try:
        data = reader(request)
    except Exception as exc:  # noqa: BLE001 - reported, never retried
        return LookResult(READ_FAILED, hypothesis, (f"reader raised {type(exc).__name__}: {exc}",), tuple(events))
    return LookResult(READ, hypothesis, (), tuple(events), data)


def run_look(hypothesis: str, reader: Callable[[dict[str, Any]], Any]) -> LookResult:
    """The door. Verify ``hypothesis`` against the committed manifest, root and today's UTC date;
    only then call ``reader`` once with the frozen request."""
    manifest, err = _committed_manifest(COMMITTED_ROOT)
    if err is not None:
        return LookResult(DENIED, hypothesis, (err,), (("denied", err),))
    return _run_look(manifest, hypothesis, reader, repo_root=COMMITTED_ROOT, today=None)
