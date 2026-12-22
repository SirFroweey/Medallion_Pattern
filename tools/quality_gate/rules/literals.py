"""Constants and strings belong in one place: the configured constants and messages modules."""

import ast
from collections import Counter

from tools.quality_gate import config, messages
from tools.quality_gate.analysis import Module
from tools.quality_gate.change import Change
from tools.quality_gate.findings import Finding
from tools.quality_gate.settings import Settings


def check(change: Change, settings: Settings) -> list[Finding]:
    rules = settings.constants
    paths = settings.paths
    if config.matches(change.path, rules.exclude) or config.matches(change.path, paths.constants_modules):
        return []
    old_constants: dict[str, int] = change.before(_literal_constants, {})
    hint = messages.MODULE_CONSTANT_HINT.format(modules=", ".join(paths.constants_modules))
    findings = [
        change.finding(
            "constants.module-constant", rules.severity, line, messages.MODULE_CONSTANT.format(name=name), hint
        )
        for name, line in _literal_constants(change.new).items()
        if name not in old_constants
    ]
    return findings + _repeated_strings(change, settings) + _magic_numbers(change, settings)


def _literal_constants(module: Module) -> dict[str, int]:
    """Module-level UPPER_CASE names bound to a plain literal (string, number or a collection of them)."""
    return {
        target.id: node.lineno
        for node in module.tree.body
        if isinstance(node, (ast.Assign, ast.AnnAssign)) and node.value is not None and _is_literal(node.value)
        for target in (node.targets if isinstance(node, ast.Assign) else [node.target])
        if isinstance(target, ast.Name) and target.id.isupper()
    }


def _is_literal(node: ast.AST) -> bool:
    try:
        ast.literal_eval(node)
    except (ValueError, TypeError, SyntaxError, MemoryError, RecursionError):
        return False
    return True


def _excluded_strings(tree: ast.AST) -> set[int]:
    """Docstrings and f-string fragments, which are not reusable literals."""
    skipped = set()
    for node in ast.walk(tree):
        body = getattr(node, "body", None)
        if (
            isinstance(body, list)
            and body
            and isinstance(body[0], ast.Expr)
            and isinstance(body[0].value, ast.Constant)
        ):
            skipped.add(id(body[0].value))
        if isinstance(node, ast.JoinedStr):
            skipped.update(id(part) for part in node.values)
    return skipped


def _strings(module: Module, min_length: int) -> tuple[Counter[str], dict[str, int]]:
    skipped = _excluded_strings(module.tree)
    counts: Counter[str] = Counter()
    first_line: dict[str, int] = {}
    for node in ast.walk(module.tree):
        if not (isinstance(node, ast.Constant) and isinstance(node.value, str)):
            continue
        if id(node) not in skipped and len(node.value) >= min_length:
            counts[node.value] += 1
            first_line.setdefault(node.value, node.lineno)
    return counts, first_line


def _repeated_strings(change: Change, settings: Settings) -> list[Finding]:
    rules = settings.constants
    counts, lines = _strings(change.new, rules.min_literal_length)
    old_counts: Counter[str] = change.before(lambda m: _strings(m, rules.min_literal_length)[0], Counter())
    return [
        change.finding(
            "constants.repeated-string",
            rules.severity,
            lines[value],
            messages.REPEATED_LITERAL.format(value=repr(value), count=count),
            messages.REPEATED_LITERAL_HINT,
        )
        for value, count in counts.items()
        if count >= rules.min_literal_repeats and count > old_counts[value]
    ]


def _numbers(module: Module, allowed: set[float]) -> dict[str, Counter[float]]:
    """Numeric literals per function, booleans and allowed values left out."""
    found: dict[str, Counter[float]] = {}
    for name, metrics in module.functions.items():
        found[name] = Counter(
            float(node.value)
            for node in ast.walk(metrics.node)
            if isinstance(node, ast.Constant)
            and isinstance(node.value, int | float)
            and not isinstance(node.value, bool)
            and node.value not in allowed
        )
    return found


def _magic_numbers(change: Change, settings: Settings) -> list[Finding]:
    rules = settings.constants
    allowed = set(rules.allowed_numbers)
    old: dict[str, Counter[float]] = change.before(lambda m: _numbers(m, allowed), {})
    findings = []
    for name, counts in _numbers(change.new, allowed).items():
        previous = old.get(name, Counter())
        for value in sorted(v for v in counts if counts[v] > previous[v]):
            findings.append(
                change.finding(
                    "constants.magic-number",
                    rules.severity,
                    change.new.functions[name].line,
                    messages.MAGIC_NUMBER.format(value=value, name=name),
                    messages.MAGIC_NUMBER_HINT,
                )
            )
    return findings
