"""Hash-pinning of every E2 v4 file: e2-v1's manifest logic, parameterised on this package.

Same format as ``evals/e2/MANIFEST.sha256``, so the registry guard (``evals/released.py``) reads them the same way.
"""

from __future__ import annotations

from pathlib import Path

from evals.e2 import manifest as _v1
from evals.e2v3 import manifest as _v3

PACKAGE = Path(__file__).resolve().parent
MANIFEST = PACKAGE / "MANIFEST.sha256"
ManifestError = _v1.ManifestError


def verify(root: Path = PACKAGE, manifest: Path | None = None) -> dict:
    return _v1.verify(root, manifest)


def verify_builds_on() -> dict:
    """The frozen packages v4 imports must be exactly the released e2-v1 and e2-v3."""
    from evals.e2v4 import BUILDS_ON

    got = {info["version"]: info["manifest_sha256"] for info in (_v1.verify(), _v3.verify())}
    if got != BUILDS_ON:
        raise ManifestError(f"the packages e2-v4 builds on are not the released ones: {got}")
    return got


def write(version: str, root: Path = PACKAGE) -> str:
    return _v1.write(version, root)
