"""Process environment the pipeline reads, validated once in one place.

Connection secrets are not here: each tenant config names its own environment variables, which
`pipeline.sources.resolve_secret` reads by name.
"""

from functools import cache

from pydantic_settings import BaseSettings, SettingsConfigDict


class ToolSettings(BaseSettings):
    """External programs the pipeline runs. The Docker images set these; locally the names on PATH apply."""

    model_config = SettingsConfigDict(frozen=True, extra="ignore")

    dbt_executable: str = "dbt"
    dct_executable: str = "dct"


@cache
def tool_settings() -> ToolSettings:
    return ToolSettings()
