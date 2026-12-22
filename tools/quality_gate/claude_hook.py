"""Claude Code hook adapter: one entry point for PreToolUse, PostToolUse, UserPromptSubmit and Stop."""

from pathlib import Path

from tools.quality_gate import config, data_paths, findings, gate, git, messages, pii, proposed
from tools.quality_gate.constants import (
    ENCODING,
    FILE_WRITERS,
    POST_TOOL,
    PRE_TOOL,
    READER,
    SHELL_TOOLS,
    STOP,
    USER_PROMPT,
)
from tools.quality_gate.findings import Finding, Severity
from tools.quality_gate.hook_io import HookEvent, HookResponse, context, permission
from tools.quality_gate.settings import Settings


def handle(event: HookEvent, settings: Settings) -> HookResponse | None:
    handlers = {
        PRE_TOOL: _pre_tool,
        POST_TOOL: _post_tool,
        USER_PROMPT: _user_prompt,
        STOP: _stop,
    }
    handler = handlers.get(event.hook_event_name)
    return handler(event, settings) if handler else None


def _deny(reason: str) -> HookResponse:
    return permission(PRE_TOOL, "deny", reason)


def _pre_tool(event: HookEvent, settings: Settings) -> HookResponse | None:
    """PII guards first, because they deny; then the data-query prompt; then the design review."""
    for guard in (_outbound_pii, _protected_path, _file_pii, _data_query):
        response = guard(event, settings)
        if response:
            return response
    return _design_review(event, settings)


def _outbound_pii(event: HookEvent, settings: Settings) -> HookResponse | None:
    honor_marker = event.tool_name in FILE_WRITERS
    hits = pii.scan(proposed.outbound_text(event.tool_name, event.tool_input), settings.pii, honor_marker)
    if not hits:
        return None
    reason = messages.PII_INPUT_DENIED.format(tool=event.tool_name, kinds=pii.kinds(hits))
    return _deny(reason)


def _protected_path(event: HookEvent, settings: Settings) -> HookResponse | None:
    if event.tool_name in SHELL_TOOLS:
        path = data_paths.blocked_path_in_command(event.tool_input.get("command", ""), settings.pii)
    else:
        target = proposed.target_path(event.tool_input)
        path = target if target and data_paths.is_blocked(target, settings.pii) else None
    return _deny(messages.PII_PATH_DENIED.format(path=path)) if path else None


def _file_pii(event: HookEvent, settings: Settings) -> HookResponse | None:
    """Reading a file sends it to the model, so scan it first."""
    target = proposed.target_path(event.tool_input)
    if event.tool_name != READER or not target or not Path(target).is_file():
        return None
    if data_paths.is_scan_exempt(target, settings.pii):
        return None
    raw = Path(target).read_bytes()[: settings.pii.max_scan_bytes]
    if b"\0" in raw:
        return None
    hits = pii.scan(raw.decode(ENCODING, errors="ignore"), settings.pii, honor_marker=True)
    if not hits:
        return None
    reason = messages.PII_FILE_DENIED.format(path=config.relative(target), kinds=pii.kinds(hits), lines=pii.lines(hits))
    return _deny(reason)


def _data_query(event: HookEvent, settings: Settings) -> HookResponse | None:
    if event.tool_name not in SHELL_TOOLS:
        return None
    client = data_paths.data_query_in_command(event.tool_input.get("command", ""), settings.pii)
    return permission(PRE_TOOL, "ask", messages.PII_DATA_QUERY.format(command=client)) if client else None


def _design_review(event: HookEvent, settings: Settings) -> HookResponse | None:
    target = proposed.target_path(event.tool_input)
    after = proposed.file_after(event.tool_name, event.tool_input)
    if not target or after is None:
        return None
    path = config.relative(target)
    before = Path(target).read_text(encoding=ENCODING) if Path(target).is_file() else None
    return _guardrail(path, gate.review(path, before, after, settings), settings)


def _guardrail(path: str, found: list[Finding], settings: Settings) -> HookResponse | None:
    """Turns a rated change into the action configured for its severity."""
    if not found:
        return None
    severity = findings.overall(found)
    report = "\n".join(
        [
            messages.SEVERITY_HEADER.format(path=path, severity=severity.name, count=len(found)),
            findings.render(found, settings.report.max_findings),
        ]
    )
    action = settings.severity_actions.for_severity(severity)
    if action == "allow":
        return None
    if action == "warn":
        return context(PRE_TOOL, f"{report}\n{messages.MEDIUM_GUIDANCE}", report)
    return permission(PRE_TOOL, action, f"{report}\n{messages.HIGH_GUIDANCE}")


def _post_tool(event: HookEvent, settings: Settings) -> HookResponse | None:
    """Output already reached the model; tell it not to spread any PII and tell the user it happened."""
    hits = pii.scan(proposed.response_text(event.tool_response), settings.pii)
    if not hits:
        return None
    found = pii.kinds(hits)
    return context(
        POST_TOOL,
        messages.PII_OUTPUT_WARNING.format(tool=event.tool_name, kinds=found),
        messages.PII_OUTPUT_NOTICE.format(tool=event.tool_name, kinds=found),
    )


def _user_prompt(event: HookEvent, settings: Settings) -> HookResponse | None:
    hits = pii.scan(event.prompt, settings.pii)
    if not hits:
        return None
    return HookResponse(decision="block", reason=messages.PII_PROMPT_BLOCKED.format(kinds=pii.kinds(hits)))


def _stop(event: HookEvent, settings: Settings) -> HookResponse | None:
    """End-of-turn rating of everything not yet committed, shown to the user when it is MEDIUM or worse."""
    found, files = [], 0
    for path in git.changed_paths():
        file = config.ROOT / path
        if config.is_checked_python(path, settings) and file.is_file():
            files += 1
            found += gate.review(path, git.show("HEAD", path), file.read_text(encoding=ENCODING), settings)
    severity = findings.overall(found)
    if severity < Severity.MEDIUM:
        return None
    header = messages.SUMMARY_HEADER.format(severity=severity.name, count=len(found), files=files)
    return HookResponse(system_message=f"{header}\n{findings.render(found, settings.report.max_findings)}")
