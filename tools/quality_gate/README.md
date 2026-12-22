# Quality gate

One engine, two entry points. Claude Code hooks ([`.claude/settings.json`](../../.claude/settings.json)) check every action Claude takes. The [pre-commit hook](../../.pre-commit-config.yaml) checks every commit, whoever writes it. Both read their thresholds, severities and paths from [`quality-gate.json`](../../quality-gate.json), which Pydantic validates on load. A typo there fails loudly instead of switching a check off.

## Complexity rating

Every change to a Python file is rated **LOW**, **MEDIUM** or **HIGH**. The rating is the highest severity among its findings. Rules are measured against the file's previous version, so a change is judged by what it adds. Existing debt never blocks unrelated work, but making a hot spot worse does.

| Rule | MEDIUM | HIGH |
| --- | --- | --- |
| Cyclomatic complexity of a function | 10 | 15 |
| Nesting depth of a function | 4 | 5 |
| Decision points (branches) a change adds to an existing file | 6 | 15 |
| Lines a change touches in an existing file | 120 | 300 |

Guardrails by rating (`severityActions`):

| Rating | Claude Code | `git commit` |
| --- | --- | --- |
| LOW | proceeds silently | passes |
| MEDIUM | proceeds; Claude is told the findings and asked to fix them or explain, and you see a notice | passes, findings printed |
| HIGH | stops and asks you to approve, showing the findings | blocked; set `QUALITY_GATE_ALLOW_HIGH=1` to override |

At the end of each Claude turn, the Stop hook rates all uncommitted work and shows you the result if it is MEDIUM or worse. Run `make quality` for the same report.

## Design rules

- **Single responsibility:** function length (50/80 lines), parameters (6/9), methods per class (12/20), module length (300/500), and names with `_and_` in them.
- **DRY:** a function body or a run of 5 statements that repeats code elsewhere in the repo. Identifiers are ignored when comparing, so renamed copies still match. Field declarations and imports don't count.
- **Constants and strings:** module-level literal constants outside the `constantsModules`, strings repeated 3 or more times, and magic numbers. Strings go in a `messages.py`, other constants in a `constants.py`, and tunables in config.
- **Data models:** new `@dataclass` classes are nudged toward Pydantic `BaseModel`.
- **Loose coupling:**
  - Fan-out counts project and third-party imports. The `compositionRoots` are exempt, because wiring things together is their job.
  - Wildcard imports, new import cycles and `global` statements are flagged.
  - Layer rules: the pure domain modules (contracts, transforms, serialization, query config) may not import infrastructure such as psycopg, duckdb, boto3 or Airflow, and Airflow stays in the DAG modules.

## PII guardrails

Nothing that looks like personal data should pass through the model.

| Hook | Check |
| --- | --- |
| UserPromptSubmit | A prompt containing PII is not sent. |
| PreToolUse | Denies tool input (file content, commands, web requests) that contains PII. |
| PreToolUse | Denies reading secrets and data files (`.env`, `data/`, `*.csv`, `*.parquet`, databases), by path or by shell command. Shell globs count only if they expand to such a file. |
| PreToolUse | Denies reading any file whose content contains PII. |
| PreToolUse | Asks first before data-store clients run (`psql`, `sqlite3`, `duckdb`, Athena). |
| PostToolUse | Output already reached the model, so if it contained PII, Claude is told not to repeat or store it, and you are told it happened. |
| pre-commit | Blocks PII on lines a commit adds, and blocks protected data files. |

Detectors: email, phone, US SSN, payment cards (brand prefix and Luhn), and IBAN (mod 97).

- Allowed: `example.com` and other reserved domains, fictional `555-0100`–`555-0199` numbers, and lockfiles.
- Findings report kinds and line numbers, never the values.
- A synthetic fixture line can carry `pii-ok` to skip the scan. This works in files only, never in prompts or commands.

Limits: these are heuristics. Names and street addresses are not detected. Hooks see tool calls, not what Claude Code itself loads, such as CLAUDE.md files. Keep real customer data out of the working tree.

## Running it

```sh
make hooks                            # install the pre-commit hooks
sh tools/quality_gate/run.sh report   # rate uncommitted changes
uv run pytest tests/test_quality_gate.py
```

`run.sh` needs a Python with Pydantic. It uses the project's `.venv` if there is one. Otherwise it uses `uv run` with only Pydantic, so a fresh clone works without a setup step: about 3 seconds on the first call, under 1 second after. Review or disable the Claude hooks with `/hooks` in Claude Code.
