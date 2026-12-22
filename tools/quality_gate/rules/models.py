"""Data models are Pydantic models: new dataclasses get a nudge toward BaseModel."""

import ast

from tools.quality_gate import messages
from tools.quality_gate.analysis import Module
from tools.quality_gate.change import Change
from tools.quality_gate.constants import DATACLASS_DECORATOR
from tools.quality_gate.findings import Finding
from tools.quality_gate.settings import Settings


def _decorator_name(node: ast.expr) -> str:
    target = node.func if isinstance(node, ast.Call) else node
    if isinstance(target, ast.Attribute):
        return target.attr
    return target.id if isinstance(target, ast.Name) else ""


def _dataclasses(module: Module) -> dict[str, int]:
    return {
        name: metrics.line
        for name, metrics in module.classes.items()
        if any(_decorator_name(d) == DATACLASS_DECORATOR for d in metrics.decorators)
    }


def check(change: Change, settings: Settings) -> list[Finding]:
    old: dict[str, int] = change.before(_dataclasses, {})
    return [
        change.finding(
            "models.dataclass",
            settings.models.dataclass_severity,
            line,
            messages.DATACLASS.format(name=name),
            messages.DATACLASS_HINT,
        )
        for name, line in _dataclasses(change.new).items()
        if name not in old
    ]
