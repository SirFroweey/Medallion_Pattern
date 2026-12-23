"""pyproject.toml is the only dependency list; the requirements*.txt files Docker installs are generated from it."""

from tools.sync_requirements import stale_files


def test_requirements_files_are_generated_from_pyproject():
    assert stale_files() == [], "Run: python tools/sync_requirements.py"
