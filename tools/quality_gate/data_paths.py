"""Which files and commands could put stored customer data or secrets in front of the model."""

import re
from glob import iglob
from itertools import islice

from tools.quality_gate import config
from tools.quality_gate.constants import GLOB_CHARACTERS, MAX_GLOB_MATCHES
from tools.quality_gate.settings import Pii

TOKEN_SEPARATORS = re.compile(r"[\s'\"=<>|;&()`,]+")


def is_blocked(path: str, rules: Pii) -> bool:
    relative = config.relative(path)
    return config.matches(relative, rules.blocked_paths) and not config.matches(relative, rules.allowed_paths)


def _names_protected(token: str, rules: Pii) -> bool:
    """A plain path is checked as written. A glob only counts if it expands to a protected file that exists,
    so a glob over the data folder is blocked but writing the text `*.parquet` into a config file is not."""
    if not any(c in token for c in GLOB_CHARACTERS):
        return is_blocked(token, rules)
    # Shell semantics: `*` skips dotfiles as it does in bash, so an SQL `SELECT *` never expands to secrets files.
    expanded = islice(iglob(token, root_dir=config.ROOT, recursive=True), MAX_GLOB_MATCHES)  # noqa: PTH207
    return any(is_blocked(path, rules) for path in expanded)


def is_scan_exempt(path: str, rules: Pii) -> bool:
    """Machine-generated files (lockfiles) are full of hashes that look like card numbers."""
    return config.matches(config.relative(path), rules.scan_exempt)


def blocked_path_in_command(command: str, rules: Pii) -> str | None:
    """First token of a shell command that names a protected path."""
    for token in TOKEN_SEPARATORS.split(command):
        if token and not token.startswith("-") and _names_protected(token.rstrip("/"), rules):
            return token
    return None


def data_query_in_command(command: str, rules: Pii) -> str | None:
    """The data-store client a shell command runs, if any."""
    lowered = f" {command.lower()} "
    return next(
        (c for c in rules.data_query_commands if re.search(rf"(?<![\w-]){re.escape(c)}(?![\w-])", lowered)), None
    )
