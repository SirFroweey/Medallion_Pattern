"""Shared rule shape: a per-scope metric checked against low/medium/high bands, flagged only when it got worse."""

from typing import Any

from pydantic import BaseModel, ConfigDict

from tools.quality_gate.change import Change
from tools.quality_gate.findings import Finding, band


class MetricRule(BaseModel):
    model_config = ConfigDict(frozen=True)

    rule: str
    attr: str
    bands_field: str
    message: str
    hint: str


def scoped(
    change: Change, new: dict[str, Any], old: dict[str, Any], rules: list[MetricRule], bands: BaseModel
) -> list[Finding]:
    """Checks each named scope (function or class) in `new` against its counterpart in `old`."""
    findings = []
    for name, metrics in new.items():
        before = old.get(name)
        for rule in rules:
            value, previous = getattr(metrics, rule.attr), getattr(before, rule.attr, None)
            severity = band(value, previous, getattr(bands, rule.bands_field))
            if severity:
                text = rule.message.format(name=name, value=value, old=previous if previous is not None else "new")
                findings.append(change.finding(rule.rule, severity, metrics.line, text, rule.hint))
    return findings


def whole(change: Change, rule: MetricRule, value: int, previous: int | None, bands: BaseModel) -> list[Finding]:
    """Checks one file-level value."""
    severity = band(value, previous, getattr(bands, rule.bands_field))
    if not severity:
        return []
    text = rule.message.format(value=value, old=previous if previous is not None else "new")
    return [change.finding(rule.rule, severity, None, text, rule.hint)]
