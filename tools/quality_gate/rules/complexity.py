"""Rates how much a change adds to the code's complexity."""

from tools.quality_gate import messages
from tools.quality_gate.analysis import changed_line_count
from tools.quality_gate.change import Change
from tools.quality_gate.findings import Finding
from tools.quality_gate.rules.metric import MetricRule, scoped, whole
from tools.quality_gate.settings import Settings

FUNCTION_RULES = [
    MetricRule(
        rule="complexity.function",
        attr="complexity",
        bands_field="function_complexity",
        message=messages.FUNCTION_COMPLEXITY,
        hint=messages.FUNCTION_COMPLEXITY_HINT,
    ),
    MetricRule(
        rule="complexity.nesting",
        attr="nesting",
        bands_field="nesting_depth",
        message=messages.NESTING_DEPTH,
        hint=messages.NESTING_DEPTH_HINT,
    ),
]
DELTA_RULE = MetricRule(
    rule="complexity.delta",
    attr="",
    bands_field="complexity_delta",
    message=messages.COMPLEXITY_DELTA,
    hint=messages.COMPLEXITY_DELTA_HINT,
)
SIZE_RULE = MetricRule(
    rule="complexity.size",
    attr="",
    bands_field="changed_lines",
    message=messages.CHANGED_LINES,
    hint=messages.CHANGED_LINES_HINT,
)


def check(change: Change, settings: Settings) -> list[Finding]:
    bands = settings.complexity
    old = change.old
    findings = scoped(change, change.new.functions, change.before(lambda m: m.functions, {}), FUNCTION_RULES, bands)
    if old:  # A new file is judged by its functions and its length, not as one big change.
        findings += whole(change, DELTA_RULE, change.new.decision_points - old.decision_points, None, bands)
        findings += whole(change, SIZE_RULE, changed_line_count(old.source, change.new.source), None, bands)
    return findings
