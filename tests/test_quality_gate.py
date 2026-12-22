import json
import tempfile
import unittest
from pathlib import Path

from pydantic import ValidationError

from tools.quality_gate import claude_hook, config, data_paths, gate, pii
from tools.quality_gate.findings import Severity, overall
from tools.quality_gate.hook_io import HookEvent
from tools.quality_gate.settings import Bands

SETTINGS = config.load()
# Synthetic PII, assembled at runtime so this file never holds a literal value.
EMAIL = "jane.doe" + "@" + "corp-mail.io"
CARD = "4111" + " 1111" * 3
SSN = "-".join(["123", "45", "6789"])
PHONE = "(415) 867-" + "5309"
IBAN = "GB82 WEST " + "1234 5698 7654 32"


def _branchy(name: str, branches: int) -> str:
    body = "".join(f"    if x == {i}:\n        return {i}\n" for i in range(branches))
    return f"def {name}(x):\n{body}    return x\n"


def _rules(findings) -> set[str]:
    return {f.rule for f in findings}


class SeverityTests(unittest.TestCase):
    def test_bands_must_be_ordered(self):
        with self.assertRaises(ValidationError):
            Bands(medium=10, high=5)

    def test_no_findings_is_low(self):
        self.assertEqual(overall([]), Severity.LOW)


class ComplexityTests(unittest.TestCase):
    def test_new_branchy_function_is_high(self):
        found = gate.review("pipeline/example.py", None, _branchy("route", 16), SETTINGS)
        self.assertEqual(overall(found), Severity.HIGH)
        self.assertIn("complexity.function", _rules(found))

    def test_existing_complexity_that_does_not_grow_is_not_flagged(self):
        source = _branchy("route", 16)
        edited = source + "\n\ndef helper():\n    return None\n"
        self.assertNotIn("complexity.function", _rules(gate.review("pipeline/example.py", source, edited, SETTINGS)))

    def test_extracting_helpers_is_not_added_complexity(self):
        body = "".join(f"    if x == {i}:\n        return {i}\n" for i in range(8))
        old = f"def route(x):\n{body}    return x\n"
        helpers = "".join(
            f"def check_{i}(x):\n    if x == {i}:\n        return {i}\n    return None\n\n\n" for i in range(8)
        )
        found = gate.review("pipeline/example.py", old, helpers, SETTINGS)
        self.assertNotIn("complexity.delta", _rules(found))

    def test_growing_an_existing_file_is_rated_by_the_delta(self):
        old = "def a():\n    return 1\n"
        found = gate.review("pipeline/example.py", old, old + "\n\n" + _branchy("b", 11), SETTINGS)
        self.assertIn("complexity.delta", _rules(found))
        self.assertEqual(overall(found), Severity.MEDIUM)


class DesignTests(unittest.TestCase):
    def test_too_many_parameters(self):
        source = "def load(a, b, c, d, e, f):\n    return a\n"
        self.assertIn("srp.parameters", _rules(gate.review("pipeline/x.py", None, source, SETTINGS)))

    def test_conjunction_in_a_name_suggests_two_jobs(self):
        source = "def load_" + "and_save(rows):\n    return rows\n"
        self.assertIn("srp.conjunction-name", _rules(gate.review("pipeline/x.py", None, source, SETTINGS)))

    def test_duplicate_function_body(self):
        body = "    total = 0\n    for item in items:\n        total += item.price\n    return total\n"
        source = f"def first(items):\n{body}\n\ndef second(items):\n{body}"
        self.assertIn("dry.function", _rules(gate.review("pipeline/x.py", None, source, SETTINGS)))

    def test_literals_belong_in_constants_modules(self):
        source = 'TIMEOUT = 30\n\ndef f():\n    return ["tenant", "tenant", "tenant"]\n'
        self.assertTrue(
            {"constants.module-constant", "constants.repeated-string"}
            <= _rules(gate.review("pipeline/x.py", None, source, SETTINGS))
        )
        self.assertEqual(gate.review("pipeline/constants.py", None, "TIMEOUT = 30\n", SETTINGS), [])

    def test_new_dataclasses_are_nudged_toward_pydantic(self):
        source = "from dataclasses import dataclass\n\n\n@dataclass\nclass Row:\n    id: int\n"
        self.assertIn("models.dataclass", _rules(gate.review("pipeline/x.py", None, source, SETTINGS)))
        self.assertNotIn("models.dataclass", _rules(gate.review("pipeline/x.py", source, source + "\n", SETTINGS)))

    def test_pure_layer_must_not_import_infrastructure(self):
        found = gate.review("pipeline/contracts.py", "import json\n", "import json\nimport psycopg\n", SETTINGS)
        self.assertIn("coupling.layer", _rules(found))
        self.assertEqual(overall(found), Severity.HIGH)

    def test_airflow_stays_in_dag_modules(self):
        self.assertIn("coupling.layer", _rules(gate.review("pipeline/gold.py", None, "import airflow\n", SETTINGS)))
        self.assertNotIn(
            "coupling.layer", _rules(gate.review("pipeline/local_dags.py", None, "import airflow\n", SETTINGS))
        )

    def test_wildcard_import(self):
        self.assertIn("coupling.wildcard", _rules(gate.review("pipeline/x.py", None, "from os import *\n", SETTINGS)))

    def test_excluded_paths_are_not_reviewed(self):
        self.assertEqual(gate.review(".venv/lib/x.py", None, _branchy("f", 20), SETTINGS), [])


class PiiTests(unittest.TestCase):
    def kinds(self, text: str) -> str:
        return pii.kinds(pii.scan(text, SETTINGS.pii))

    def test_detects_each_kind(self):
        for text, kind in ((EMAIL, "email"), (CARD, "creditCard"), (SSN, "ssn"), (PHONE, "phone"), (IBAN, "iban")):
            with self.subTest(kind=kind):
                self.assertIn(kind, self.kinds(f"value: {text}"))

    def test_synthetic_values_pass(self):
        for text in (
            "alice" + "@example.com",
            "noreply" + "@anthropic.com",
            "(415) 555-" + "0142",
            "4111 1111 1111 1112",
            "order 2026-12-05 cost 4000",
            "version 3.2.13",
        ):
            with self.subTest(text=text):
                self.assertEqual(self.kinds(text), "")

    def test_marker_only_applies_when_asked(self):
        line = f"{EMAIL}  # {SETTINGS.pii.file_suppress_marker}"
        self.assertEqual(pii.scan(line, SETTINGS.pii, honor_marker=True), [])
        self.assertTrue(pii.scan(line, SETTINGS.pii))


class DataPathTests(unittest.TestCase):
    def test_protected_paths(self):
        rules = SETTINGS.pii
        self.assertTrue(data_paths.is_blocked(".env", rules))
        self.assertTrue(data_paths.is_blocked("data/raw/demo/rows.jsonl", rules))
        self.assertFalse(data_paths.is_blocked(".env.example", rules))
        self.assertEqual(data_paths.blocked_path_in_command("cat .env | head", rules), ".env")
        self.assertIsNone(data_paths.blocked_path_in_command("cp .env.example /tmp/x", rules))
        self.assertIsNone(data_paths.blocked_path_in_command("echo '*.parquet binary' >> attributes", rules))
        self.assertEqual(
            data_paths.data_query_in_command("docker compose exec postgres psql -c 'SELECT 1'", rules), "psql"
        )


class ClaudeHookTests(unittest.TestCase):
    def run_hook(self, **payload):
        response = claude_hook.handle(HookEvent(**payload), SETTINGS)
        return json.loads(response.to_json()) if response else {}

    def decision(self, **payload):
        return self.run_hook(**payload).get("hookSpecificOutput", {}).get("permissionDecision")

    def test_writing_pii_is_denied(self):
        self.assertEqual(
            self.decision(
                hook_event_name="PreToolUse",
                tool_name="Write",
                tool_input={"file_path": "notes.md", "content": f"contact {EMAIL}"},
            ),
            "deny",
        )

    def test_reading_secrets_or_data_is_denied(self):
        for tool, tool_input in (("Read", {"file_path": ".env"}), ("Bash", {"command": "cat data/raw/x.json"})):
            with self.subTest(tool=tool):
                self.assertEqual(
                    self.decision(hook_event_name="PreToolUse", tool_name=tool, tool_input=tool_input), "deny"
                )

    def test_glob_that_expands_to_protected_files_is_denied(self):
        with tempfile.TemporaryDirectory(dir=config.ROOT) as folder:
            (Path(folder) / "export.csv").write_text("id\n1\n", encoding="utf-8")
            command = "cat " + Path(folder).name + "/*" + ".csv"
            self.assertIsNotNone(data_paths.blocked_path_in_command(command, SETTINGS.pii))

    def test_reading_a_file_with_pii_is_denied(self):
        with tempfile.TemporaryDirectory() as folder:
            file = Path(folder) / "export.txt"
            file.write_text(f"name,email\nJane,{EMAIL}\n", encoding="utf-8")
            self.assertEqual(
                self.decision(hook_event_name="PreToolUse", tool_name="Read", tool_input={"file_path": str(file)}),
                "deny",
            )

    def test_data_store_queries_ask_first(self):
        self.assertEqual(
            self.decision(
                hook_event_name="PreToolUse",
                tool_name="Bash",
                tool_input={"command": "psql -c 'SELECT * FROM gold.customer_summary'"},
            ),
            "ask",
        )

    def test_edit_guardrail_follows_severity(self):
        with tempfile.TemporaryDirectory() as folder:
            file = Path(folder) / "module.py"
            file.write_text("def a():\n    return 1\n", encoding="utf-8")
            high = {
                "file_path": str(file),
                "old_string": "    return 1\n",
                "new_string": "    return 1\n\n\n" + _branchy("b", 16),
            }
            self.assertEqual(self.decision(hook_event_name="PreToolUse", tool_name="Edit", tool_input=high), "ask")
            medium = {**high, "new_string": "    return 1\n\n\n" + _branchy("b", 10)}
            response = self.run_hook(hook_event_name="PreToolUse", tool_name="Edit", tool_input=medium)
            self.assertIn("MEDIUM", response["hookSpecificOutput"]["additionalContext"])
            self.assertNotIn("permissionDecision", response["hookSpecificOutput"])

    def test_clean_write_passes_silently(self):
        self.assertEqual(
            self.run_hook(
                hook_event_name="PreToolUse",
                tool_name="Write",
                tool_input={"file_path": "pipeline/constants.py", "content": "LIMIT = 5\n"},
            ),
            {},
        )

    def test_prompt_with_pii_is_blocked(self):
        self.assertEqual(
            self.run_hook(hook_event_name="UserPromptSubmit", prompt=f"email {EMAIL}")["decision"], "block"
        )

    def test_pii_in_tool_output_is_flagged(self):
        response = self.run_hook(
            hook_event_name="PostToolUse", tool_name="Bash", tool_response={"stdout": f"Author: Jane <{EMAIL}>"}
        )
        self.assertIn("email", response["hookSpecificOutput"]["additionalContext"])
        self.assertNotIn(EMAIL, json.dumps(response))


class ConfigTests(unittest.TestCase):
    def test_repo_config_is_valid(self):
        self.assertGreater(SETTINGS.report.max_findings, 0)

    def test_unknown_keys_are_rejected(self):
        raw = json.loads((config.ROOT / "quality-gate.json").read_text(encoding="utf-8"))
        raw["complexity"]["functionComplexty"] = {"medium": 1, "high": 2}
        with self.assertRaises(ValidationError):
            type(SETTINGS).model_validate(raw)


if __name__ == "__main__":
    unittest.main()
