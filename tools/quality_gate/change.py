"""A proposed change to one Python file: the version before and the version after."""

from collections.abc import Callable

from pydantic import BaseModel, ConfigDict

from tools.quality_gate.analysis import Module
from tools.quality_gate.findings import Finding, Severity


class Change(BaseModel):
    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)

    path: str
    old: Module | None
    new: Module

    def before[T](self, measure: Callable[[Module], T], default: T) -> T:
        """`measure` applied to the old version, or `default` for a new file."""
        return measure(self.old) if self.old is not None else default

    def finding(self, rule: str, severity: Severity, line: int | None, message: str, hint: str) -> Finding:
        return Finding(rule=rule, severity=severity, path=self.path, line=line, message=message, hint=hint)
