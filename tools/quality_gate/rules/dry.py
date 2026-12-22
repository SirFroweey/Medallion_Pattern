"""Don't repeat yourself: new code that duplicates a function body or a block of statements elsewhere."""

import ast
import re
from collections.abc import Iterator, Sequence
from functools import cache

from tools.quality_gate import config, messages
from tools.quality_gate.analysis import Module
from tools.quality_gate.change import Change
from tools.quality_gate.constants import ENCODING
from tools.quality_gate.findings import Finding, Severity
from tools.quality_gate.settings import Dry, Settings

IDENTIFIER = re.compile(r"\b(id|arg)='[^']*'")
TRIVIAL = (ast.Import, ast.ImportFrom, ast.Pass, ast.AnnAssign)


def _is_declaration(statement: ast.stmt) -> bool:
    """Imports, field declarations, docstrings and `name = literal`: shape without logic."""
    if isinstance(statement, TRIVIAL):
        return True
    value = getattr(statement, "value", None)
    return isinstance(statement, (ast.Expr, ast.Assign)) and isinstance(value, (ast.Constant, ast.Name, ast.Attribute))


def _fingerprint(nodes: Sequence[ast.AST]) -> str:
    """Shape of the code with identifiers erased, so renamed copies still match."""
    return IDENTIFIER.sub(r"\1='_'", "|".join(ast.dump(n) for n in nodes))


def _is_trivial(statements: list[ast.stmt]) -> bool:
    return all(_is_declaration(s) for s in statements)


def _statement_lists(tree: ast.AST) -> Iterator[list[ast.stmt]]:
    for node in ast.walk(tree):
        for attr in ("body", "orelse", "finalbody"):
            statements = getattr(node, attr, None)
            if isinstance(statements, list) and statements and isinstance(statements[0], ast.stmt):
                yield statements


def _windows(module: Module, size: int) -> Iterator[tuple[str, int, int, int]]:
    """(fingerprint, line, list id, index) for every run of `size` consecutive statements."""
    for statements in _statement_lists(module.tree):
        for start in range(len(statements) - size + 1):
            window = statements[start : start + size]
            if not _is_trivial(window):
                yield _fingerprint(window), window[0].lineno, id(statements), start


def _function_bodies(module: Module, min_lines: int) -> Iterator[tuple[str, int, str]]:
    for name, metrics in module.functions.items():
        if metrics.length >= min_lines:
            yield name, metrics.line, _fingerprint(metrics.node.body)


@cache
def _repo_index(settings_json: str) -> tuple[dict, dict]:
    """Fingerprint -> [(path, location)] for every checked file under the scan roots. Built once per process."""
    settings = Settings.model_validate_json(settings_json)
    rules = settings.dry
    blocks: dict[str, list] = {}
    bodies: dict[str, list] = {}
    for root in rules.scan_roots:
        for file in sorted((config.ROOT / root).rglob("*.py")):
            path = config.relative(file)
            if not config.is_checked_python(path, settings):
                continue
            try:
                module = Module.parse(file.read_text(encoding=ENCODING))
            except (SyntaxError, UnicodeDecodeError):
                continue
            for fingerprint, line, *_ in _windows(module, rules.min_statements):
                blocks.setdefault(fingerprint, []).append((path, f"{path}:{line}"))
            for name, line, fingerprint in _function_bodies(module, rules.min_function_lines):
                bodies.setdefault(fingerprint, []).append((path, (name, f"{path}:{line}")))
    return blocks, bodies


def _elsewhere(index: dict, path: str) -> dict:
    """The index without the file under review, keeping each fingerprint's first other location."""
    return {
        fp: next(where for p, where in places if p != path)
        for fp, places in index.items()
        if any(p != path for p, _ in places)
    }


def check(change: Change, settings: Settings) -> list[Finding]:
    rules = settings.dry
    if config.matches(change.path, rules.exclude):
        return []
    blocks, bodies = (_elsewhere(index, change.path) for index in _repo_index(settings.model_dump_json(by_alias=True)))
    return _duplicate_blocks(change, rules, rules.severity, blocks) + _duplicate_functions(
        change, rules, rules.severity, bodies
    )


def _duplicate_blocks(change: Change, rules: Dry, severity: Severity, index: dict) -> list[Finding]:
    size = rules.min_statements
    existing: set[str] = change.before(lambda m: {fp for fp, *_ in _windows(m, size)}, set())
    seen, findings, reported = dict(index), [], set()
    for fingerprint, line, list_id, start in _windows(change.new, size):
        where = seen.setdefault(fingerprint, f"{change.path}:{line}")
        is_copy = where != f"{change.path}:{line}"
        if is_copy and fingerprint not in existing and (list_id, start - 1) not in reported:
            findings.append(
                change.finding(
                    "dry.block",
                    severity,
                    line,
                    messages.DUPLICATE_BLOCK.format(count=size, where=where),
                    messages.DUPLICATE_HINT,
                )
            )
        if is_copy:
            reported.add((list_id, start))
    return findings


def _duplicate_functions(change: Change, rules: Dry, severity: Severity, index: dict) -> list[Finding]:
    min_lines = rules.min_function_lines
    existing: set[str] = change.before(lambda m: {fp for *_, fp in _function_bodies(m, min_lines)}, set())
    seen, findings = dict(index), []
    for name, line, fingerprint in _function_bodies(change.new, min_lines):
        other, where = seen.setdefault(fingerprint, (name, f"{change.path}:{line}"))
        if other != name and fingerprint not in existing:
            findings.append(
                change.finding(
                    "dry.function",
                    severity,
                    line,
                    messages.DUPLICATE_FUNCTION.format(name=name, other=other, where=where),
                    messages.DUPLICATE_HINT,
                )
            )
    return findings
