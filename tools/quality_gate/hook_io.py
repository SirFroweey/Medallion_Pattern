"""Claude Code hook payloads, validated with Pydantic, and the responses we send back."""

import json
from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field
from pydantic.alias_generators import to_camel

Decision = Literal["allow", "deny", "ask"]


class HookEvent(BaseModel):
    """What Claude Code sends on stdin. Unknown fields are kept, so new Claude Code versions don't break us."""

    model_config = ConfigDict(extra="allow")

    hook_event_name: str
    tool_name: str = ""
    tool_input: dict[str, Any] = Field(default_factory=dict)
    tool_response: Any = None
    prompt: str = ""
    cwd: str = ""


class _Camel(BaseModel):
    model_config = ConfigDict(alias_generator=to_camel, populate_by_name=True)


class HookSpecificOutput(_Camel):
    hook_event_name: str
    permission_decision: Decision | None = None
    permission_decision_reason: str | None = None
    additional_context: str | None = None


class HookResponse(_Camel):
    system_message: str | None = None
    decision: Literal["block"] | None = None
    reason: str | None = None
    hook_specific_output: HookSpecificOutput | None = None

    def to_json(self) -> str:
        return json.dumps(self.model_dump(by_alias=True, exclude_none=True))


def permission(event: str, decision: Decision, reason: str) -> HookResponse:
    return HookResponse(
        hook_specific_output=HookSpecificOutput(
            hook_event_name=event, permission_decision=decision, permission_decision_reason=reason
        )
    )


def context(event: str, text: str, notice: str | None = None) -> HookResponse:
    """Tells the model something (and optionally the user) without changing the permission flow."""
    return HookResponse(
        system_message=notice, hook_specific_output=HookSpecificOutput(hook_event_name=event, additional_context=text)
    )
