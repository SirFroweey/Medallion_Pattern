"""Pre-commit adapter: rates staged Python changes and blocks staged PII. Returns a process exit code."""

import difflib
import os
import sys

from tools.quality_gate import config, constants, data_paths, findings, gate, git, messages, pii
from tools.quality_gate.findings import Finding
from tools.quality_gate.settings import Settings


def _added_lines(old: str | None, new: str) -> set[int]:
    matcher = difflib.SequenceMatcher(None, (old or "").splitlines(), new.splitlines(), autojunk=False)
    return {
        line + 1
        for tag, _, _, start, end in matcher.get_opcodes()
        if tag in ("replace", "insert")
        for line in range(start, end)
    }


def _pii_problems(path: str, old: str | None, new: str | None, settings: Settings) -> list[str]:
    if data_paths.is_blocked(path, settings.pii):
        return [messages.PII_COMMIT_PATH.format(path=path)]
    if new is None or data_paths.is_scan_exempt(path, settings.pii):
        return []
    return _pii_in_added_lines(path, old, new, settings)


def _pii_in_added_lines(path: str, old: str | None, new: str, settings: Settings) -> list[str]:
    """Only lines this commit adds: existing content was already reviewed when it was committed."""
    added = _added_lines(old, new)
    hits = [hit for hit in pii.scan(new, settings.pii, honor_marker=True) if hit.line in added]
    return [
        messages.PII_COMMIT_LINE.format(path=path, line=line, kinds=pii.kinds([h for h in hits if h.line == line]))
        for line in sorted({h.line for h in hits})
    ]


def run(settings: Settings) -> int:
    problems: list[str] = []
    found: list[Finding] = []
    for path in git.staged_paths():
        old, new = git.show("HEAD", path), git.show("", path)
        problems += _pii_problems(path, old, new, settings)
        if new is not None:
            found += gate.review(path, old, new, settings)
    if problems:
        print(
            "\n".join(
                [
                    messages.PII_COMMIT_BLOCKED,
                    *problems,
                    messages.PII_COMMIT_HINT.format(marker=settings.pii.file_suppress_marker),
                ]
            ),
            file=sys.stderr,
        )
        return constants.COMMIT_BLOCKED_EXIT
    return _rate(found, settings)


def _rate(found: list[Finding], settings: Settings) -> int:
    severity = findings.overall(found)
    if found:
        print(findings.render(found, settings.report.max_findings), file=sys.stderr)
    hook = settings.git_hook
    if severity >= hook.block_at and not os.environ.get(hook.override_env):
        print(messages.COMMIT_BLOCKED.format(severity=severity.name, env=hook.override_env), file=sys.stderr)
        return constants.COMMIT_BLOCKED_EXIT
    print(messages.COMMIT_PASSED.format(severity=severity.name), file=sys.stderr)
    return constants.HOOK_OK_EXIT


def main() -> int:
    return run(config.load())
