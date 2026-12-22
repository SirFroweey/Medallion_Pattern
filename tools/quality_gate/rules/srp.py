"""Single responsibility: functions, classes and modules that grow past one job."""

import re

from tools.quality_gate import messages
from tools.quality_gate.change import Change
from tools.quality_gate.findings import Finding, Severity
from tools.quality_gate.rules.metric import MetricRule, scoped, whole
from tools.quality_gate.settings import Settings

CONJUNCTION = re.compile(r"(^|_)and(_|$)")
FUNCTION_RULES = [
    MetricRule(
        rule="srp.function-length",
        attr="length",
        bands_field="function_lines",
        message=messages.FUNCTION_LINES,
        hint=messages.FUNCTION_LINES_HINT,
    ),
    MetricRule(
        rule="srp.parameters",
        attr="parameters",
        bands_field="parameters",
        message=messages.PARAMETERS,
        hint=messages.PARAMETERS_HINT,
    ),
]
CLASS_RULES = [
    MetricRule(
        rule="srp.class-methods",
        attr="methods",
        bands_field="class_methods",
        message=messages.CLASS_METHODS,
        hint=messages.CLASS_METHODS_HINT,
    ),
]
MODULE_RULE = MetricRule(
    rule="srp.module-length",
    attr="",
    bands_field="module_lines",
    message=messages.MODULE_LINES,
    hint=messages.MODULE_LINES_HINT,
)


def check(change: Change, settings: Settings) -> list[Finding]:
    bands = settings.srp
    findings = scoped(change, change.new.functions, change.before(lambda m: m.functions, {}), FUNCTION_RULES, bands)
    findings += scoped(change, change.new.classes, change.before(lambda m: m.classes, {}), CLASS_RULES, bands)
    findings += whole(change, MODULE_RULE, change.new.line_count, change.before(lambda m: m.line_count, None), bands)
    findings += _conjunction_names(change, bands.conjunction_name_severity)
    return findings


def _conjunction_names(change: Change, severity: Severity) -> list[Finding]:
    old_names = set(change.old.functions) if change.old else set()
    return [
        change.finding(
            "srp.conjunction-name",
            severity,
            metrics.line,
            messages.CONJUNCTION_NAME.format(name=name),
            messages.CONJUNCTION_NAME_HINT,
        )
        for name, metrics in change.new.functions.items()
        if name not in old_names and CONJUNCTION.search(name.rsplit(".", 1)[-1])
    ]
