"""Every user-facing string of the quality gate, in one place."""

CONFIG_FILE = "quality-gate.json"

# Complexity
FUNCTION_COMPLEXITY = "`{name}` has cyclomatic complexity {value} (before: {old})."
FUNCTION_COMPLEXITY_HINT = "Split branches into helpers, use early returns, or replace if/elif chains with a lookup."
NESTING_DEPTH = "`{name}` nests {value} blocks deep (before: {old})."
NESTING_DEPTH_HINT = "Flatten with guard clauses or extract the inner block."
COMPLEXITY_DELTA = "This change adds {value} decision points (branches) to the file."
COMPLEXITY_DELTA_HINT = "Large logic changes need tests; consider landing them in smaller steps."
CHANGED_LINES = "This change touches {value} lines."
CHANGED_LINES_HINT = "Split it into smaller, reviewable changes."

# Single responsibility
FUNCTION_LINES = "`{name}` is {value} lines long (before: {old})."
FUNCTION_LINES_HINT = "A function should do one thing; extract named steps."
PARAMETERS = "`{name}` takes {value} parameters (before: {old})."
PARAMETERS_HINT = "Group related parameters into a dataclass or Pydantic model."
CLASS_METHODS = "Class `{name}` has {value} methods (before: {old})."
CLASS_METHODS_HINT = "The class may hold several responsibilities; split it by reason to change."
MODULE_LINES = "The module is {value} lines long (before: {old})."
MODULE_LINES_HINT = "Split the module by responsibility."
CONJUNCTION_NAME = "`{name}` has 'and' in its name, which usually means two responsibilities."
CONJUNCTION_NAME_HINT = "Split it into two functions, each named for one job."

# DRY
DUPLICATE_FUNCTION = "`{name}` has the same body as `{other}` at {where}."
DUPLICATE_BLOCK = "{count} statements starting here repeat code at {where}."
DUPLICATE_HINT = "Extract the shared logic into one function and call it from both places."

# Constants and strings
MODULE_CONSTANT = "Constant `{name}` is defined outside the constants modules."
MODULE_CONSTANT_HINT = "Move it to a constants module ({modules}) and import it."
REPEATED_LITERAL = "The string {value} now appears {count} times in this file."
REPEATED_LITERAL_HINT = "Name it once in a constants or messages module."
MAGIC_NUMBER = "Magic number {value} added in `{name}`."
MAGIC_NUMBER_HINT = "Give it a name in a constants module, or read it from config."

# Data models
DATACLASS = "`{name}` is a new dataclass."
DATACLASS_HINT = "Prefer a Pydantic BaseModel (frozen=True for value objects): it validates data at the boundary."

# Coupling
FAN_OUT = "The module now imports {value} distinct modules (before: {old})."
FAN_OUT_HINT = "High fan-out couples this module to many others; depend on fewer, more abstract interfaces."
WILDCARD_IMPORT = "Wildcard import from `{module}`."
WILDCARD_IMPORT_HINT = "Import the names you use, so dependencies stay explicit."
CIRCULAR_IMPORT = "`{module}` already imports this module, so this import makes a cycle."
CIRCULAR_IMPORT_HINT = "Move the shared piece into a third module, or depend on an abstraction."
GLOBAL_STATEMENT = "`global {names}` added in `{name}`."
GLOBAL_STATEMENT_HINT = "Pass state explicitly instead of mutating module globals."
LAYER_VIOLATION = "`{module}` must not be imported here: this file belongs to the {layer} layer."
LAYER_VIOLATION_HINT = "Keep infrastructure behind an adapter and inject it from the outer layer."

# Reports
SEVERITY_HEADER = "Quality gate: {path} rated {severity} change ({count} finding(s))."
SUMMARY_HEADER = "Quality gate: uncommitted changes rated {severity} ({count} finding(s) in {files} file(s))."
FINDING_LINE = "- [{severity}] {location}{message} {hint}"
MORE_FINDINGS = "- ...and {count} more."
MEDIUM_GUIDANCE = "Proceed, but address these findings in this change or explain why not, and make sure tests cover it."
HIGH_GUIDANCE = "A HIGH severity change needs a person's approval. Approve only if the design is intended."
PARSE_SKIPPED = "Quality gate skipped {path}: it does not parse ({error})."
INTERNAL_ERROR = "Quality gate hook failed and let the action through: {error}"

# PII
PII_FOUND = "Possible PII ({kinds}) in {where}."
PII_PROMPT_BLOCKED = (
    "Your prompt was not sent: it appears to contain PII ({kinds}). Remove or mask it "
    "(use example.com addresses and fictional numbers), then send it again."
)
PII_INPUT_DENIED = (
    "Blocked: this {tool} call would send possible PII ({kinds}) through the model. "
    "Use synthetic values such as example.com addresses or 555-01xx phone numbers."
)
PII_FILE_DENIED = (
    "Blocked: {path} appears to contain PII ({kinds}) on line(s) {lines}. Its contents must not reach the model. "
    "Ask the user to inspect it outside Claude, or work from synthetic fixtures."
)
PII_PATH_DENIED = (
    "Blocked: {path} is a protected data or secrets path. Its contents must not reach the model. "
    "The user can run the command themselves with the ! prefix, or work from synthetic fixtures."
)
PII_DATA_QUERY = (
    "This command may print customer records from a data store ({command}). Approve only if the data is synthetic."
)
PII_OUTPUT_WARNING = (
    "The output of this {tool} call contained possible PII ({kinds}). Do not repeat, store, summarize "
    "or transmit those values; refer to them only by type."
)
PII_OUTPUT_NOTICE = "Quality gate: {tool} output contained possible PII ({kinds}). Claude was told not to repeat it."
PII_COMMIT_PATH = "- {path} is a protected data or secrets path and must not be committed."
PII_COMMIT_BLOCKED = "Commit blocked: possible PII in staged changes:"
PII_COMMIT_LINE = "- {path}:{line} ({kinds})"
PII_COMMIT_HINT = "Replace with synthetic values, or mark a synthetic fixture line with `{marker}`."

# Git hook
COMMIT_BLOCKED = "Commit blocked: staged changes rated {severity}. Fix the findings, or set {env}=1 to commit anyway."
COMMIT_PASSED = "Quality gate: staged changes rated {severity}."

# CLI
USAGE = "usage: python -m tools.quality_gate {commands}"
NOTHING_TO_REPORT = "Quality gate: uncommitted changes rated LOW."
