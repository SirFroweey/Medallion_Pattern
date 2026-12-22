"""Loads quality-gate.json into validated settings and answers path questions about it."""

from fnmatch import fnmatch
from functools import cache
from pathlib import Path

from tools.quality_gate import messages
from tools.quality_gate.constants import ENCODING
from tools.quality_gate.settings import Settings

ROOT = Path(__file__).resolve().parents[2]


@cache
def load(root: Path = ROOT) -> Settings:
    return Settings.model_validate_json((root / messages.CONFIG_FILE).read_text(encoding=ENCODING))


def relative(path: str | Path, root: Path = ROOT) -> str:
    """Repo-relative POSIX path, or the absolute POSIX path for files outside the repo."""
    candidate = Path(path)
    if not candidate.is_absolute():
        candidate = root / candidate
    resolved = candidate.resolve()
    try:
        return resolved.relative_to(root.resolve()).as_posix()
    except ValueError:
        return resolved.as_posix()


def matches(path: str, patterns: list[str]) -> bool:
    """Glob match where `*` crosses folders and a leading `**/` also matches at the top level."""
    path = path.lower()
    for pattern in (p.lower() for p in patterns):
        if fnmatch(path, pattern) or (pattern.startswith("**/") and fnmatch(path, pattern[3:])):
            return True
    return False


def is_checked_python(path: str, settings: Settings) -> bool:
    return matches(path.rsplit("/", 1)[-1], settings.paths.python) and not matches(path, settings.paths.exclude)
