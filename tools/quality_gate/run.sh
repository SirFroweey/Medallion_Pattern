#!/bin/sh
# Runs the quality gate with a Python that has Pydantic. Usage: tools/quality_gate/run.sh {claude|pre-commit|report}
#   1. the project's .venv, when it exists (fastest: no resolver work per hook call)
#   2. `uv run` with only Pydantic, from uv's cache: a fresh clone needs no setup step and the first call is quick
#   3. a system Python that already has Pydantic
root="${CLAUDE_PROJECT_DIR:-$(git rev-parse --show-toplevel 2>/dev/null)}"
cd "${root:-.}" || exit 1
for python in .venv/Scripts/python.exe .venv/bin/python; do
    if [ -x "$python" ]; then
        exec "$python" -m tools.quality_gate "$@"
    fi
done
if command -v uv >/dev/null 2>&1; then
    exec uv run --no-project --quiet --with "pydantic>=2.11,<3" python -m tools.quality_gate "$@"
fi
for python in python3 python; do
    if command -v "$python" >/dev/null 2>&1 && "$python" -c "import pydantic" 2>/dev/null; then
        exec "$python" -m tools.quality_gate "$@"
    fi
done
echo "quality gate: needs Python with Pydantic. Install uv (https://docs.astral.sh/uv/) or run 'uv sync'." >&2
exit 1
