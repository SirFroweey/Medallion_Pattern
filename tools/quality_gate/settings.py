"""Typed, validated schema of quality-gate.json. A typo or a wrong type in the file fails loudly here."""

from typing import Annotated, Literal

from pydantic import BaseModel, BeforeValidator, ConfigDict, Field, model_validator
from pydantic.alias_generators import to_camel

from tools.quality_gate.findings import Severity

SeverityName = Annotated[Severity, BeforeValidator(lambda v: Severity.parse(v) if isinstance(v, str) else v)]
Action = Literal["allow", "warn", "ask", "deny"]
Detector = Literal["email", "phone", "ssn", "creditCard", "iban"]


class Schema(BaseModel):
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True, extra="forbid", frozen=True)


class Bands(Schema):
    medium: int
    high: int

    @model_validator(mode="after")
    def _ordered(self) -> "Bands":
        if self.high < self.medium:
            raise ValueError("high must be at least medium")
        return self


class SeverityActions(Schema):
    low: Action
    medium: Action
    high: Action

    def for_severity(self, severity: Severity) -> Action:
        return getattr(self, severity.name.lower())


class Report(Schema):
    max_findings: int = Field(gt=0)


class GitHook(Schema):
    block_at: SeverityName
    override_env: str


class Paths(Schema):
    python: list[str]
    exclude: list[str]
    constants_modules: list[str]


class Complexity(Schema):
    function_complexity: Bands
    nesting_depth: Bands
    complexity_delta: Bands
    changed_lines: Bands


class Srp(Schema):
    function_lines: Bands
    parameters: Bands
    class_methods: Bands
    module_lines: Bands
    conjunction_name_severity: SeverityName


class Dry(Schema):
    severity: SeverityName
    min_statements: int = Field(ge=2)
    min_function_lines: int = Field(ge=1)
    scan_roots: list[str]
    exclude: list[str]


class Constants(Schema):
    severity: SeverityName
    min_literal_length: int = Field(ge=1)
    min_literal_repeats: int = Field(ge=2)
    allowed_numbers: list[float]
    exclude: list[str]


class Layer(Schema):
    name: str
    modules: list[str]
    excluded_modules: list[str] = Field(default_factory=list, alias="except")
    forbidden_imports: list[str]


class Models(Schema):
    dataclass_severity: SeverityName


class Coupling(Schema):
    fan_out: Bands
    composition_roots: list[str]
    wildcard_import_severity: SeverityName
    circular_import_severity: SeverityName
    global_statement_severity: SeverityName
    layer_violation_severity: SeverityName
    layers: list[Layer]


class Pii(Schema):
    blocked_paths: list[str]
    allowed_paths: list[str]
    scan_exempt: list[str]
    data_query_commands: list[str]
    allow_emails: list[str]
    allow_email_domains: list[str]
    detectors: list[Detector]
    max_scan_bytes: int = Field(gt=0)
    file_suppress_marker: str


class Settings(Schema):
    severity_actions: SeverityActions
    report: Report
    git_hook: GitHook
    paths: Paths
    complexity: Complexity
    srp: Srp
    dry: Dry
    constants: Constants
    models: Models
    coupling: Coupling
    pii: Pii
