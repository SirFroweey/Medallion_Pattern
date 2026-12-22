"""pyproject.toml is the only dependency list; the requirements*.txt files Docker installs are generated from it."""

import unittest

from tools.sync_requirements import stale_files


class DependencyTests(unittest.TestCase):
    def test_requirements_files_are_generated_from_pyproject(self):
        self.assertEqual(stale_files(), [], "Run: python tools/sync_requirements.py")


if __name__ == "__main__":
    unittest.main()
