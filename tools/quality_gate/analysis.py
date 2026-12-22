"""Measures Python source with the standard-library AST: per-function and per-module metrics."""

import ast
import difflib
from collections.abc import Iterator
from functools import cached_property

from pydantic import BaseModel, ConfigDict, Field

from tools.quality_gate.constants import DIFF_HEADER_WIDTH, IMPLICIT_PARAMETERS

BRANCHES = (ast.If, ast.For, ast.AsyncFor, ast.While, ast.IfExp, ast.ExceptHandler, ast.match_case)
BLOCKS = (ast.If, ast.For, ast.AsyncFor, ast.While, ast.With, ast.AsyncWith, ast.Try, ast.Match)
SCOPES = (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)
FUNCTIONS = (ast.FunctionDef, ast.AsyncFunctionDef)


class Metrics(BaseModel):
    model_config = ConfigDict(frozen=True, arbitrary_types_allowed=True)


class FunctionMetrics(Metrics):
    name: str
    line: int
    complexity: int
    nesting: int
    length: int
    parameters: int
    node: ast.FunctionDef | ast.AsyncFunctionDef = Field(exclude=True, repr=False)


class ClassMetrics(Metrics):
    name: str
    line: int
    methods: int
    decorators: list[ast.expr] = Field(default_factory=list, exclude=True, repr=False)


def _own_nodes(scope: ast.AST) -> Iterator[ast.AST]:
    """Nodes inside a scope, not descending into nested functions or classes."""
    stack = list(ast.iter_child_nodes(scope))
    while stack:
        node = stack.pop()
        yield node
        if not isinstance(node, SCOPES):
            stack.extend(ast.iter_child_nodes(node))


def cyclomatic_complexity(function: ast.AST) -> int:
    score = 1
    for node in _own_nodes(function):
        if isinstance(node, BRANCHES):
            score += 1
        elif isinstance(node, ast.BoolOp):
            score += len(node.values) - 1
        elif isinstance(node, ast.comprehension):
            score += 1 + len(node.ifs)
    return score


def _is_elif(node: ast.AST, parent: ast.AST) -> bool:
    return isinstance(node, ast.If) and isinstance(parent, ast.If) and parent.orelse == [node]


def nesting_depth(node: ast.AST, depth: int = 0) -> int:
    deepest = depth
    for child in ast.iter_child_nodes(node):
        if isinstance(child, SCOPES):
            continue
        child_depth = depth + (isinstance(child, BLOCKS) and not _is_elif(child, node))
        deepest = max(deepest, nesting_depth(child, child_depth))
    return deepest


def parameter_count(function: ast.FunctionDef | ast.AsyncFunctionDef) -> int:
    args = function.args
    named = [a.arg for a in (*args.posonlyargs, *args.args, *args.kwonlyargs)]
    starred = [a for a in (args.vararg, args.kwarg) if a]
    return len([n for n in named if n not in IMPLICIT_PARAMETERS]) + len(starred)


def _walk_scopes(body: list[ast.stmt], prefix: str = "") -> Iterator[tuple[str, ast.AST]]:
    """Yields (qualified name, node) for every function and class, nested ones included."""
    for node in body:
        if isinstance(node, SCOPES):
            name = f"{prefix}{node.name}"
            yield name, node
            yield from _walk_scopes(node.body, f"{name}.")
            continue
        blocks = (getattr(node, attr, None) for attr in ("body", "orelse", "finalbody"))
        for child_body in (b for b in blocks if isinstance(b, list)):
            yield from _walk_scopes(child_body, prefix)


class Module(BaseModel):
    """A parsed Python source and its metrics."""

    model_config = ConfigDict(arbitrary_types_allowed=True)

    source: str
    tree: ast.Module

    @classmethod
    def parse(cls, source: str) -> "Module":
        return cls(source=source, tree=ast.parse(source))

    @classmethod
    def parse_optional(cls, source: str | None) -> "Module | None":
        """The module, or None for a file that does not exist yet."""
        return None if source is None else cls.parse(source)

    @cached_property
    def functions(self) -> dict[str, FunctionMetrics]:
        return {
            name: FunctionMetrics(
                name=name,
                line=node.lineno,
                complexity=cyclomatic_complexity(node),
                nesting=nesting_depth(node),
                length=(node.end_lineno or node.lineno) - node.lineno + 1,
                parameters=parameter_count(node),
                node=node,
            )
            for name, node in _walk_scopes(self.tree.body)
            if isinstance(node, FUNCTIONS)
        }

    @cached_property
    def classes(self) -> dict[str, ClassMetrics]:
        return {
            name: ClassMetrics(
                name=name,
                line=node.lineno,
                methods=sum(isinstance(n, FUNCTIONS) for n in node.body),
                decorators=node.decorator_list,
            )
            for name, node in _walk_scopes(self.tree.body)
            if isinstance(node, ast.ClassDef)
        }

    @cached_property
    def decision_points(self) -> int:
        """Branches across the module. Each function's complexity counts 1 for merely existing, so this leaves
        that out: extracting a helper keeps the number the same instead of looking like added logic."""
        return sum(f.complexity - 1 for f in self.functions.values())

    @cached_property
    def line_count(self) -> int:
        return len(self.source.splitlines())

    @cached_property
    def imports(self) -> list[tuple[str, ast.AST]]:
        """(module name, node) for every import; relative imports keep their leading dots."""
        found: list[tuple[str, ast.AST]] = []
        for node in ast.walk(self.tree):
            if isinstance(node, ast.Import):
                found.extend((alias.name, node) for alias in node.names)
            elif isinstance(node, ast.ImportFrom):
                found.append(("." * node.level + (node.module or ""), node))
        return found


def changed_line_count(old: str | None, new: str) -> int:
    diff = difflib.unified_diff((old or "").splitlines(), new.splitlines(), lineterm="", n=0)
    return sum(1 for line in diff if line[:1] in "+-" and line[:DIFF_HEADER_WIDTH] not in ("+++", "---"))
