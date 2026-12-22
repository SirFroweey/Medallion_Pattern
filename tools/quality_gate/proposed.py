"""What a file-writing tool call would put on disk, and which of its text the model is sending out."""

from collections.abc import Iterator
from pathlib import Path

from tools.quality_gate.constants import CONTENT_FIELDS, ENCODING, FILE_WRITERS, NOTEBOOK_WRITER, PATH_FIELDS


def target_path(tool_input: dict) -> str | None:
    return next((tool_input[f] for f in PATH_FIELDS if isinstance(tool_input.get(f), str)), None)


def _apply_edit(text: str, old: str, new: str, replace_all: bool) -> str | None:
    if old not in text:
        return None
    return text.replace(old, new) if replace_all else text.replace(old, new, 1)


def file_after(tool_name: str, tool_input: dict) -> str | None:
    """Full file content after a Write, Edit or MultiEdit; None if it cannot be known."""
    path = target_path(tool_input)
    if tool_name not in FILE_WRITERS or not path:
        return None
    if tool_name == "Write":
        return tool_input.get("content", "")
    file = Path(path)
    text = file.read_text(encoding=ENCODING) if file.is_file() else ""
    edits = tool_input.get("edits") if tool_name == "MultiEdit" else [tool_input]
    for edit in edits or []:
        updated = _apply_edit(
            text, edit.get("old_string", ""), edit.get("new_string", ""), bool(edit.get("replace_all"))
        )
        if updated is None:
            return None
        text = updated
    return text


def outbound_text(tool_name: str, tool_input: dict) -> str:
    """Text the model wrote into this call. For file writers that is only the new content, not the old."""
    if tool_name in FILE_WRITERS or tool_name == NOTEBOOK_WRITER:
        pieces = [tool_input.get(f) for f in CONTENT_FIELDS]
        pieces += [edit.get("new_string") for edit in tool_input.get("edits") or []]
        return "\n".join(p for p in pieces if isinstance(p, str))
    return "\n".join(_strings(tool_input))


def _strings(value: object) -> Iterator[str]:
    """Every string inside a JSON-like value, so multi-line output keeps its lines."""
    if isinstance(value, str):
        yield value
    elif isinstance(value, dict):
        for item in value.values():
            yield from _strings(item)
    elif isinstance(value, list):
        for item in value:
            yield from _strings(item)


def response_text(tool_response: object) -> str:
    return "\n".join(_strings(tool_response))
