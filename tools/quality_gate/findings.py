"""Severity levels, findings and the report built from them."""

from enum import IntEnum
from typing import Protocol

from pydantic import BaseModel, ConfigDict

from tools.quality_gate import messages


class Severity(IntEnum):
    LOW = 1
    MEDIUM = 2
    HIGH = 3

    @classmethod
    def parse(cls, name: str) -> "Severity":
        return cls[name.upper()]


class Finding(BaseModel):
    model_config = ConfigDict(frozen=True)

    rule: str
    severity: Severity
    path: str
    line: int | None
    message: str
    hint: str

    def render(self) -> str:
        location = f"{self.path}:{self.line} " if self.line else f"{self.path} "
        return messages.FINDING_LINE.format(
            severity=self.severity.name, location=location, message=self.message, hint=self.hint
        )


class Thresholds(Protocol):
    """Medium and high cut-offs of one metric (settings.Bands)."""

    @property
    def medium(self) -> int: ...

    @property
    def high(self) -> int: ...


def band(value: int | None, old: int | None, bands: Thresholds) -> Severity | None:
    """Severity for a metric that crossed a band and got worse than before; None if it did not."""
    if value is None or (old is not None and value <= old):
        return None
    if value >= bands.high:
        return Severity.HIGH
    if value >= bands.medium:
        return Severity.MEDIUM
    return None


def overall(findings: list[Finding]) -> Severity:
    return max((f.severity for f in findings), default=Severity.LOW)


def render(findings: list[Finding], limit: int) -> str:
    ordered = sorted(findings, key=lambda f: (-f.severity, f.path, f.line or 0))
    lines = [f.render() for f in ordered[:limit]]
    if len(ordered) > limit:
        lines.append(messages.MORE_FINDINGS.format(count=len(ordered) - limit))
    return "\n".join(lines)
