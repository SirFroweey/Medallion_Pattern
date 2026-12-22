"""Reads file versions and changed paths from git."""

import subprocess

from tools.quality_gate import config
from tools.quality_gate.constants import BINARY_SNIFF_BYTES, ENCODING


def _run(*args: str) -> bytes | None:
    result = subprocess.run(["git", *args], cwd=config.ROOT, capture_output=True, check=False)
    return result.stdout if result.returncode == 0 else None


def _text(raw: bytes | None) -> str | None:
    if raw is None or b"\0" in raw[:BINARY_SNIFF_BYTES]:
        return None
    try:
        return raw.decode(ENCODING)
    except UnicodeDecodeError:
        return None


def show(revision: str, path: str) -> str | None:
    """Text of `path` at `revision` (`HEAD`, or empty for the index); None if absent or binary."""
    return _text(_run("show", f"{revision}:{path}"))


def _paths(*args: str) -> list[str]:
    raw = _run(*args, "-z")
    return [p for p in raw.decode(ENCODING).split("\0") if p] if raw else []


def staged_paths() -> list[str]:
    return _paths("diff", "--cached", "--name-only", "--diff-filter=ACMR")


def changed_paths() -> list[str]:
    """Tracked files changed since HEAD plus untracked files that are not ignored."""
    return sorted(
        set(_paths("diff", "--name-only", "--diff-filter=ACMR", "HEAD"))
        | set(_paths("ls-files", "--others", "--exclude-standard"))
    )
