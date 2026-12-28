"""Hash-pinning of every E2 v3 file: e2-v1's manifest logic, parameterised on this package.

Same format as ``evals/e2/MANIFEST.sha256`` (``# version:`` header, text files
hashed CRLF->LF), so the registry guard (``evals/released.py``) reads both the
same way.
"""

from __future__ import annotations

from pathlib import Path

from evals.e2 import manifest as _v1

PACKAGE = Path(__file__).resolve().parent
MANIFEST = PACKAGE / "MANIFEST.sha256"
ManifestError = _v1.ManifestError
file_sha256 = _v1.file_sha256
parse = _v1.parse


def pinned_files(root: Path = PACKAGE) -> list[str]:
    return _v1.pinned_files(root)


def render(version: str, root: Path = PACKAGE) -> str:
    return _v1.render(version, root)


def manifest_sha256(path: Path = MANIFEST) -> str:
    return _v1.manifest_sha256(path)


def verify(root: Path = PACKAGE, manifest: Path | None = None) -> dict:
    return _v1.verify(root, manifest)


def verify_builds_on() -> dict:
    """The frozen e2-v1 package v3 imports (its splitmix64 stream) must be exactly the released e2-v1."""
    from evals.e2v3 import BUILDS_ON_MANIFEST_SHA256, BUILDS_ON_VERSION

    verified = _v1.verify()
    if verified["version"] != BUILDS_ON_VERSION or verified["manifest_sha256"] != BUILDS_ON_MANIFEST_SHA256:
        raise ManifestError(f"evals/e2 is not the e2-v1 that e2-v3 builds on: {verified}")
    return verified


def write(version: str, root: Path = PACKAGE) -> str:
    return _v1.write(version, root)
