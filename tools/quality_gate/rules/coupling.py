"""Loose coupling: import fan-out, wildcard imports, import cycles, module globals and layer boundaries."""

import ast
import sys
from collections.abc import Iterator
from functools import cache
from pathlib import Path

from tools.quality_gate import config, messages
from tools.quality_gate.analysis import Module
from tools.quality_gate.change import Change
from tools.quality_gate.constants import ENCODING
from tools.quality_gate.findings import Finding, band
from tools.quality_gate.settings import Coupling, Layer, Settings


def module_name(path: str) -> str:
    """Dotted import name of a repo file. Folders that are not identifiers (api-gateway) sit on sys.path."""
    parts = Path(path).with_suffix("").parts
    if parts[-1] == "__init__":
        parts = parts[:-1]
    while parts and not parts[0].isidentifier():
        parts = parts[1:]
    return ".".join(parts)


def _resolve(node: ast.ImportFrom, this_module: str) -> str:
    """Absolute module name of a `from` import, relative dots resolved against this module's package."""
    if not node.level:
        return node.module or ""
    package = this_module.split(".")[:-1]
    anchor = package[: max(len(package) - node.level + 1, 0)]
    return ".".join([*anchor, node.module] if node.module else anchor)


def _imports(module: Module, this_module: str) -> Iterator[tuple[str, list[str], int]]:
    """(module, imported names, line) per import; `import a` imports nothing by name."""
    for node in ast.walk(module.tree):
        if isinstance(node, ast.Import):
            yield from ((alias.name, [], node.lineno) for alias in node.names)
        elif isinstance(node, ast.ImportFrom):
            yield _resolve(node, this_module), [a.name for a in node.names if a.name != "*"], node.lineno


def imported_names(module: Module, this_module: str) -> dict[str, int]:
    """Every name an import makes available, absolute: `from a import b` yields `a` and `a.b`."""
    names: dict[str, int] = {}
    for base, members, line in _imports(module, this_module):
        names.setdefault(base, line)
        names.update({f"{base}.{member}": line for member in members})
    return names


def dependencies(module: Module, this_module: str) -> set[str]:
    """Distinct project and third-party modules depended on (the standard library is not coupling).
    `from pkg import sub` counts `pkg.sub` when that is a repo module."""
    found = set()
    for base, members, _ in _imports(module, this_module):
        if base.split(".")[0] in sys.stdlib_module_names:
            continue
        submodules = {f"{base}.{m}" for m in members if _repo_file(f"{base}.{m}")}
        found |= submodules or {base}
    return found


def _wildcards(module: Module) -> dict[str, int]:
    return {
        node.module or ".": node.lineno
        for node in ast.walk(module.tree)
        if isinstance(node, ast.ImportFrom) and any(alias.name == "*" for alias in node.names)
    }


def _globals(module: Module) -> dict[tuple[str, str], int]:
    return {
        (name, ", ".join(node.names)): node.lineno
        for name, metrics in module.functions.items()
        for node in ast.walk(metrics.node)
        if isinstance(node, ast.Global)
    }


@cache
def _repo_file(name: str) -> Path | None:
    for root in (config.ROOT, *[p for p in config.ROOT.iterdir() if p.is_dir() and not p.name.isidentifier()]):
        for candidate in (
            root / Path(*name.split(".")).with_suffix(".py"),
            root / Path(*name.split(".")) / "__init__.py",
        ):
            if candidate.is_file():
                return candidate
    return None


def _imports_back(target: Path, this_module: str) -> bool:
    try:
        other = Module.parse(target.read_text(encoding=ENCODING))
    except (SyntaxError, UnicodeDecodeError, OSError):
        return False
    return this_module in imported_names(other, module_name(config.relative(target)))


def _layers_for(path: str, layers: list[Layer]) -> list[Layer]:
    return [
        layer
        for layer in layers
        if config.matches(path, layer.modules) and not config.matches(path, layer.excluded_modules)
    ]


def _is_forbidden(name: str, forbidden: list[str]) -> str | None:
    return next((f for f in forbidden if name == f or name.startswith(f + ".")), None)


def _fan_out(change: Change, rules: Coupling, this_module: str) -> list[Finding]:
    """Composition roots wire the application together, so many imports are their job."""
    if config.matches(change.path, rules.composition_roots):
        return []
    value = len(dependencies(change.new, this_module))
    old: int | None = change.before(lambda m: len(dependencies(m, this_module)), None)
    severity = band(value, old, rules.fan_out)
    if not severity:
        return []
    text = messages.FAN_OUT.format(value=value, old=old if old is not None else "new")
    return [change.finding("coupling.fan-out", severity, None, text, messages.FAN_OUT_HINT)]


def _new_wildcards(change: Change, rules: Coupling) -> list[Finding]:
    old: dict[str, int] = change.before(_wildcards, {})
    return [
        change.finding(
            "coupling.wildcard",
            rules.wildcard_import_severity,
            line,
            messages.WILDCARD_IMPORT.format(module=name),
            messages.WILDCARD_IMPORT_HINT,
        )
        for name, line in _wildcards(change.new).items()
        if name not in old
    ]


def _new_globals(change: Change, rules: Coupling) -> list[Finding]:
    old: dict[tuple[str, str], int] = change.before(_globals, {})
    return [
        change.finding(
            "coupling.global",
            rules.global_statement_severity,
            line,
            messages.GLOBAL_STATEMENT.format(name=function, names=names),
            messages.GLOBAL_STATEMENT_HINT,
        )
        for (function, names), line in _globals(change.new).items()
        if (function, names) not in old
    ]


def _layer_violations(change: Change, rules: Coupling, added: dict[str, int]) -> list[Finding]:
    return [
        change.finding(
            "coupling.layer",
            rules.layer_violation_severity,
            line,
            messages.LAYER_VIOLATION.format(module=name, layer=layer.name),
            messages.LAYER_VIOLATION_HINT,
        )
        for layer in _layers_for(change.path, rules.layers)
        for name, line in added.items()
        if _is_forbidden(name, layer.forbidden_imports)
    ]


def _cycles(change: Change, rules: Coupling, added: dict[str, int], this_module: str) -> list[Finding]:
    findings = []
    for name, line in added.items():
        target = _repo_file(name)
        if target and config.relative(target) != change.path and _imports_back(target, this_module):
            findings.append(
                change.finding(
                    "coupling.cycle",
                    rules.circular_import_severity,
                    line,
                    messages.CIRCULAR_IMPORT.format(module=name),
                    messages.CIRCULAR_IMPORT_HINT,
                )
            )
    return findings


def check(change: Change, settings: Settings) -> list[Finding]:
    rules = settings.coupling
    this_module = module_name(change.path)
    old: dict[str, int] = change.before(lambda m: imported_names(m, this_module), {})
    added = {name: line for name, line in imported_names(change.new, this_module).items() if name not in old}
    return (
        _fan_out(change, rules, this_module)
        + _new_wildcards(change, rules)
        + _new_globals(change, rules)
        + _layer_violations(change, rules, added)
        + _cycles(change, rules, added, this_module)
    )
