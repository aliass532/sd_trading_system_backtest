"""SG-03 new-chain driver: orchestration and references only.

The core repo owns every meaning.  This driver passes files by name and
pinned hash and lands bytes unchanged; it has no API through which a
caller can inject a bare number, a metric, free text or a statistic
into an artifact, and it computes no strategy, accounting or
statistical value.  A number that is not already inside a core-validated,
hash-pinned artifact cannot get in here.
"""
from __future__ import annotations

import hashlib
import json
import re
from pathlib import Path


class DriverError(ValueError):
    pass


def _pinned(path, expected_sha256):
    if not isinstance(expected_sha256, str) \
            or not re.fullmatch(r"[0-9a-f]{64}", expected_sha256):
        raise DriverError("a full sha256 pin is required; an unpinned "
                          "file is not a reference")
    path = Path(path)
    if not path.is_file():
        raise DriverError(f"file missing: {path.name}")
    raw = path.read_bytes()
    if hashlib.sha256(raw).hexdigest() != expected_sha256:
        raise DriverError(f"{path.name} does not match its pin")
    return path, raw


def artifact_ref(path, expected_sha256: str) -> dict:
    """Name + pin of a core artifact; contents are not interpreted."""
    path, raw = _pinned(path, expected_sha256)
    try:
        value = json.loads(raw)
    except ValueError as exc:
        raise DriverError(f"{path.name} is not JSON: {exc}") from exc
    if not isinstance(value, dict):
        raise DriverError("artifact must be a JSON object from the core")
    return {"artifact_file": path.name, "artifact_sha256": expected_sha256}


def land_artifact(path, out_dir, expected_sha256: str) -> dict:
    """Land pinned bytes unchanged.  No field is added, removed or
    recomputed on the way through."""
    path, raw = _pinned(path, expected_sha256)
    artifact_ref(path, expected_sha256)
    out_dir = Path(out_dir)
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / path.name).write_bytes(raw)
    return {"artifact_file": path.name, "artifact_sha256": expected_sha256}
