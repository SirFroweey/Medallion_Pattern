"""Write the requirements*.txt files the Docker images install, from pyproject.toml.

pyproject.toml is the only dependency list people edit. `[tool.requirements-sync]` maps each file to the
project's dependencies (`project`) or a dependency group. Run with --check to fail instead of writing.
"""

import sys
import tomllib
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
HEADER = "# Generated from pyproject.toml by tools/sync_requirements.py. Edit pyproject.toml, not this file.\n"
PROJECT_SOURCE = "project"


def expected_files(root: Path = ROOT) -> dict[str, str]:
    """File name -> exact content, for every file listed in [tool.requirements-sync]."""
    pyproject = tomllib.loads((root / "pyproject.toml").read_text(encoding="utf-8"))
    groups = pyproject.get("dependency-groups", {})
    files = pyproject["tool"]["requirements-sync"]["files"]
    return {
        name: HEADER + "".join(f"{requirement}\n" for requirement in
                               (pyproject["project"]["dependencies"] if source == PROJECT_SOURCE else groups[source]))
        for name, source in files.items()
    }  # fmt: skip


def stale_files(root: Path = ROOT) -> list[str]:
    return [name for name, content in expected_files(root).items() if _read(root / name) != content]


def _read(path: Path) -> str | None:
    return path.read_text(encoding="utf-8") if path.is_file() else None


def main(argv: list[str]) -> int:
    stale = stale_files()
    if "--check" in argv:
        if stale:
            print(f"Out of date with pyproject.toml: {', '.join(stale)}. Run: python tools/sync_requirements.py")
        return 1 if stale else 0
    for name, content in expected_files().items():
        if name in stale:
            (ROOT / name).write_bytes(content.encode("utf-8"))
            print(f"Wrote {name}")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
