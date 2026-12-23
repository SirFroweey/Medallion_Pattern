"""The quality gate: severity bands, design rules, PII detection, protected paths and the Claude hook replies."""

import json
import tempfile
import unittest
from pathlib import Path

import pytest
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


def _rules(path, old, new):
    return {f.rule for f in gate.review(path, old, new, SETTINGS)}


def _hook(**payload):
    response = claude_hook.handle(HookEvent(**payload), SETTINGS)
    return json.loads(response.to_json()) if response else {}


def _decision(**payload):
    return _hook(**payload).get("hookSpecificOutput", {}).get("permissionDecision")


# Severity


def test_bands_must_be_ordered():
    with pytest.raises(ValidationError):
        Bands(medium=10, high=5)


def test_no_findings_is_low():
    assert overall([]) == Severity.LOW


# Complexity


def test_new_branchy_function_is_high():
    found = gate.review("pipeline/example.py", None, _branchy("route", 16), SETTINGS)
    assert overall(found) == Severity.HIGH
    assert "complexity.function" in {f.rule for f in found}


def test_existing_complexity_that_does_not_grow_is_not_flagged():
    source = _branchy("route", 16)
    edited = source + "\n\ndef helper():\n    return None\n"
    assert "complexity.function" not in _rules("pipeline/example.py", source, edited)


def test_extracting_helpers_is_not_added_complexity():
    body = "".join(f"    if x == {i}:\n        return {i}\n" for i in range(8))
    old = f"def route(x):\n{body}    return x\n"
    helpers = "".join(
        f"def check_{i}(x):\n    if x == {i}:\n        return {i}\n    return None\n\n\n" for i in range(8)
    )
    assert "complexity.delta" not in _rules("pipeline/example.py", old, helpers)


def test_growing_an_existing_file_is_rated_by_the_delta():
    old = "def a():\n    return 1\n"
    found = gate.review("pipeline/example.py", old, old + "\n\n" + _branchy("b", 11), SETTINGS)
    assert "complexity.delta" in {f.rule for f in found}
    assert overall(found) == Severity.MEDIUM


# Design rules


@pytest.mark.parametrize(
    ("source", "rule"),
    [
        ("def load(a, b, c, d, e, f):\n    return a\n", "srp.parameters"),
        ("def load_" + "and_save(rows):\n    return rows\n", "srp.conjunction-name"),
        ("from os import *\n", "coupling.wildcard"),
    ],
    ids=["too-many-parameters", "conjunction-name", "wildcard-import"],
)
def test_design_rule_fires(source, rule):
    assert rule in _rules("pipeline/x.py", None, source)


def test_duplicate_function_body():
    body = "    total = 0\n    for item in items:\n        total += item.price\n    return total\n"
    source = f"def first(items):\n{body}\n\ndef second(items):\n{body}"
    assert "dry.function" in _rules("pipeline/x.py", None, source)


def test_literals_belong_in_constants_modules():
    source = 'TIMEOUT = 30\n\ndef f():\n    return ["tenant", "tenant", "tenant"]\n'
    assert {"constants.module-constant", "constants.repeated-string"} <= _rules("pipeline/x.py", None, source)
    assert gate.review("pipeline/constants.py", None, "TIMEOUT = 30\n", SETTINGS) == []


def test_new_dataclasses_are_nudged_toward_pydantic():
    source = "from dataclasses import dataclass\n\n\n@dataclass\nclass Row:\n    id: int\n"
    assert "models.dataclass" in _rules("pipeline/x.py", None, source)
    assert "models.dataclass" not in _rules("pipeline/x.py", source, source + "\n")


def test_pure_layer_must_not_import_infrastructure():
    found = gate.review("pipeline/contracts.py", "import json\n", "import json\nimport psycopg\n", SETTINGS)
    assert "coupling.layer" in {f.rule for f in found}
    assert overall(found) == Severity.HIGH


def test_airflow_stays_in_dag_modules():
    assert "coupling.layer" in _rules("pipeline/gold.py", None, "import airflow\n")
    assert "coupling.layer" not in _rules("pipeline/local_dags.py", None, "import airflow\n")


def test_excluded_paths_are_not_reviewed():
    assert gate.review(".venv/lib/x.py", None, _branchy("f", 20), SETTINGS) == []


# PII detection


@pytest.mark.parametrize(
    ("text", "kind"),
    [(EMAIL, "email"), (CARD, "creditCard"), (SSN, "ssn"), (PHONE, "phone"), (IBAN, "iban")],
    ids=["email", "card", "ssn", "phone", "iban"],
)
def test_detects_each_kind(text, kind):
    assert kind in pii.kinds(pii.scan(f"value: {text}", SETTINGS.pii))


@pytest.mark.parametrize(
    "text",
    [
        "alice" + "@example.com",
        "noreply" + "@anthropic.com",
        "(415) 555-" + "0142",
        "4111 1111 1111 1112",
        "order 2026-12-05 cost 4000",
        "version 3.2.13",
    ],
)
def test_synthetic_values_pass(text):
    assert pii.kinds(pii.scan(text, SETTINGS.pii)) == ""


def test_marker_only_applies_when_asked():
    line = f"{EMAIL}  # {SETTINGS.pii.file_suppress_marker}"
    assert pii.scan(line, SETTINGS.pii, honor_marker=True) == []
    assert pii.scan(line, SETTINGS.pii)


# Not yet converted to plain pytest.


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
