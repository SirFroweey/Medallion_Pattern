"""python -m tools.quality_gate {claude | pre-commit | report}"""

import sys

from tools.quality_gate import claude_hook, commit_check, config, constants, messages
from tools.quality_gate.hook_io import HookEvent


def _claude() -> int:
    """Never crash Claude Code: on an internal error, report it to the user and let the action through."""
    try:
        event = HookEvent.model_validate_json(sys.stdin.buffer.read())
        response = claude_hook.handle(event, config.load())
    except Exception as error:  # noqa: BLE001 - a broken gate must not block every tool call
        print(messages.INTERNAL_ERROR.format(error=error), file=sys.stderr)
        return constants.HOOK_ERROR_EXIT
    if response:
        print(response.to_json())
    return constants.HOOK_OK_EXIT


def _report() -> int:
    """Rating of uncommitted changes, for people: make quality."""
    response = claude_hook.handle(HookEvent(hook_event_name=constants.STOP), config.load())
    print(response.system_message if response else messages.NOTHING_TO_REPORT)
    return constants.HOOK_OK_EXIT


COMMANDS = {"claude": _claude, "pre-commit": commit_check.main, "report": _report}

if __name__ == "__main__":
    command = sys.argv[1] if len(sys.argv) > 1 else ""
    if command not in COMMANDS:
        print(messages.USAGE.format(commands=" | ".join(COMMANDS)), file=sys.stderr)
        sys.exit(constants.USAGE_EXIT)
    sys.exit(COMMANDS[command]())
