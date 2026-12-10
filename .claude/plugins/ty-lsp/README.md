# ty-lsp

A Claude Code plugin that runs [ty](https://docs.astral.sh/ty/) as the Python
language server, in place of the official `pyright-lsp` plugin. After each edit
Claude Code gets ty's diagnostics for the file, plus go-to-definition, find
references and hover.

It starts `uv run --no-sync ty server`, so ty comes from the project's `.venv`
(the `dev` dependency group pins it) and reads the project's `ty.toml`. Run
`uv sync` once first; `--no-sync` keeps the language server from changing the
environment.

`.claude/settings.json` registers this plugin and turns `pyright-lsp` off for
the repository. Each person installs it once:

```bash
claude plugin install ty-lsp@u19-pipeline --scope project
```

To try a local change to the plugin without installing it:

```bash
claude --plugin-dir .claude/plugins/ty-lsp
```
