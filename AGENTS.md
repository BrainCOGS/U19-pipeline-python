# U19-pipeline-python

The DataJoint pipeline for the U19 projects: schemas in `u19_pipeline/`, the
automation that runs on the u19proc host (cron jobs, Slack alerts, cluster job
handling) and the ephys/imaging element pipelines. Python >= 3.12, managed with uv.

## Setup and tests

```bash
uv sync                       # base deps + dev group
uv run pytest -rs             # what CI's base legs run (3.12, 3.14)
uv run ty check               # type check (prek runs it too); see below
```

- The `pipeline` extra (suite2p, cellpose, element-* git deps) is heavy. CI
  installs it on 3.13 without torch/CUDA and runs `pytest -rs --require-extras`,
  which turns `pytest.importorskip` skips into failures.
- Tests marked `db` skip when no DataJoint database is reachable (`tests/dbskip.py`).
  `--run-db` makes them fail instead. This dev host has no database.
- Lint: `uvx prek run --all-files` (the same as CI's Lint workflow).

## Type checking

- ty is the type checker and the language server. It is pinned in the `dev`
  group and configured in `ty.toml`. Do not add pyright, mypy or another
  Python type checker or LSP.
- Run `uv run ty check` (whole project, must report no errors) or
  `uv run ty check <paths>` for the files you touched. Use `uv run`, not
  `uvx ty`: under uvx, ty cannot see the project's `.venv` and every
  third-party import fails to resolve.
- Claude Code: `.claude/settings.json` turns off the `pyright-lsp` plugin and
  enables `ty-lsp` (`.claude/plugins/ty-lsp/`), which pushes ty's diagnostics
  after each edit. Install it once with
  `claude plugin install ty-lsp@u19-pipeline --scope project`.
- Editors: `.vscode/` recommends the ty extension and turns off Pylance
  (VS Code and its forks, such as Cursor); `.zed/settings.json` swaps
  basedpyright for ty. PyCharm: Settings → Python → Tools → External Tools →
  ty. Any other LSP client: run `uv run --no-sync ty server` from the repo
  root.
- Do not suppress type errors merely to make validation pass. Fix the code:
  narrow `X | None` with a check, correct the annotation, pass the missing
  argument. Suppress only a false positive you have confirmed (DataJoint's
  metaclass tables, untyped third-party code), and say why on the line.
- Write suppressions in the standard PEP 484 form that every checker reads,
  naming ty's rule with a `ty:` prefix:
  `x = table.fetch1()  # type: ignore[ty:invalid-assignment]  # why`.
  Never a bare `# type: ignore` (ruff PGH003), `# ty: ignore[...]` or
  `# pyright: ignore[...]` (a prek hook rejects both). ty reports unused and
  unknown-rule suppressions as errors; `uv run ty check --fix` (also run by
  prek) deletes the unused ones. It fixes nothing else.
- `ty.toml` ends with a baseline of pre-existing errors, downgraded to
  warnings per file and rule (like the ruff baseline in `ruff.toml`). The
  warnings in a file you edit are real issues: fix the ones in code you
  change, and delete an entry once its file is clean. Never add entries, or
  `allowed-unresolved-imports`, to get a change through.

## Pins and gotchas

- `datajoint==0.14.10` exactly: 2.x reads `datajoint.json` and ignores the
  `dj_local_conf.json` every deployment uses. Dependabot ignores datajoint >= 2.
- `suite2p==1.1.0`. Imaging paramset names must not contain `_`.
- `exclude-newer = "7 days"` in pyproject.toml (the same as the other BrainCOGS
  repos). Dependabot's uv cooldown must stay >= it.
- Git history holds old Slack webhooks; never add new secrets (gitleaks runs on
  commit and in CI).

## Agent workflow

- Bugs: always log them. Before fixing an error, whether the user reported it in Slack or you found it while working, file an agent bug report issue from the user's account (`gh issue create -R BrainCOGS/U19-pipeline-python`, template `.github/ISSUE_TEMPLATE/agent_bug_report.md`). Put the error exactly as the user pasted it under **Reported error**; don't ask for or invent a Slack link. Then fix it with the `bugfix-from-slack` skill (`.claude/skills/bugfix-from-slack/`, vendored from [agent-tooling](https://github.com/BrainCOGS/agent-tooling)); the PR says `Fixes #<issue>`. Commits, pushes, issues and PRs all go through the user's account.
- Commits end with one `Assisted-by: <Harness>:<model>` trailer per agent, e.g. `Assisted-by: ClaudeCode:claude-opus-5-5`. No AI co-authors, and no `Generated with` lines.
- PRs target `master` on `BrainCOGS/U19-pipeline-python`, opened from the user's own account.
