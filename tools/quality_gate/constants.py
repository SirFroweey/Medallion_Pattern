"""Non-string constants of the quality gate. Tunable thresholds live in quality-gate.json."""

IMPLICIT_PARAMETERS = frozenset({"self", "cls"})
ENCODING = "utf-8"
DATACLASS_DECORATOR = "dataclass"
BINARY_SNIFF_BYTES = 8192
GLOB_CHARACTERS = frozenset("*?[")
MAX_GLOB_MATCHES = 1000
DIFF_HEADER_WIDTH = 3

# Claude Code hook events.
PRE_TOOL = "PreToolUse"
POST_TOOL = "PostToolUse"
USER_PROMPT = "UserPromptSubmit"
STOP = "Stop"

HOOK_OK_EXIT = 0
# Claude Code shows a non-blocking hook error for exit 1; exit 2 would block the tool call.
HOOK_ERROR_EXIT = 1
COMMIT_BLOCKED_EXIT = 1
USAGE_EXIT = 64

# Claude Code tool names the hooks reason about.
SHELL_TOOLS = frozenset({"Bash", "PowerShell"})
FILE_WRITERS = frozenset({"Write", "Edit", "MultiEdit"})
NOTEBOOK_WRITER = "NotebookEdit"
READER = "Read"
CONTENT_FIELDS = ("content", "new_string", "new_source")
PATH_FIELDS = ("file_path", "notebook_path", "path")

# Fictional US phone numbers (555-0100 to 555-0199) are reserved for examples.
FICTIONAL_EXCHANGE = "555"
FICTIONAL_LINE_FIRST = 100
FICTIONAL_LINE_LAST = 199

IBAN_MIN_LENGTH = 15
IBAN_MAX_LENGTH = 34
IBAN_MODULUS = 97
IBAN_VALID_REMAINDER = 1
IBAN_PREFIX_LENGTH = 4
IBAN_DIGIT_BASE = 36

LUHN_MODULUS = 10
LUHN_CARRY = 9
