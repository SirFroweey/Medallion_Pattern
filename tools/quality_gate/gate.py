"""Runs every design rule on a change and rates it. Adapters (Claude hooks, pre-commit) call only this."""

from collections.abc import Callable

from tools.quality_gate import config, messages
from tools.quality_gate.analysis import Module
from tools.quality_gate.change import Change
from tools.quality_gate.findings import Finding, Severity
from tools.quality_gate.rules import complexity, coupling, dry, literals, models, srp
from tools.quality_gate.settings import Settings

Rule = Callable[[Change, Settings], list[Finding]]
RULES: list[Rule] = [complexity.check, srp.check, dry.check, literals.check, models.check, coupling.check]


def review(path: str, old_source: str | None, new_source: str, settings: Settings) -> list[Finding]:
    """Findings for one Python file going from `old_source` (None if new) to `new_source`."""
    if not config.is_checked_python(path, settings):
        return []
    try:
        new = Module.parse(new_source)
    except SyntaxError as error:
        return [
            Finding(
                rule="parse",
                severity=Severity.LOW,
                path=path,
                line=error.lineno,
                message=messages.PARSE_SKIPPED.format(path=path, error=error.msg),
                hint="",
            )
        ]
    try:
        old = Module.parse_optional(old_source)
    except SyntaxError:
        old = None
    change = Change(path=path, old=old, new=new)
    return [finding for rule in RULES for finding in rule(change, settings)]
