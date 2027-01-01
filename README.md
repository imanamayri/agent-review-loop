# Agent Review Loop (Duoloop)

A tiny, independent Claude Code ↔ Codex proposal and review loop. **0.1.0 MVP; not yet live-validated.** Works on macOS and Linux with Python 3.10+ and the two official CLIs. No extra libraries, hooks, agents, plugins, API keys or services to install for the runner itself.

## Try it now (offline, zero model calls)

Open this folder in VS Code and use its terminal:

```sh
python3 duoloop.py --demo
python3 -m unittest discover -s tests -v
```

The demonstration uses synthetic replies, not model accounts. Without `--live` the program only shows a dry run, by default.

## Live use

Install the official [Claude Code CLI](https://code.claude.com/docs/en/setup) and [Codex CLI](https://developers.openai.com/codex/cli/) yourself, then sign into your authorized subscription accounts. Do not run `--live` until you have checked which account/provider is active, that your subscription allows CLI usage, and that you have disabled billable overage. Never put API keys in the project or task.

```sh
python3 duoloop.py "Design a testable import feature"
python3 duoloop.py --live --project /path/to/your/project --context src/import.py --context README.md "Design a testable import feature"
```

Only listed files (up to 8, 24 KB total UTF-8) are read; by default no project content is read. Review the task and selected files for secrets and private information yourself; the simple secret check is incomplete. Selected excerpts go to BOTH model providers on a live run. Use non-sensitive/synthetic examples first. Do not provide employer, client or patient data.

Workflow: Claude proposes; Codex independently reviews. A REVISE answer goes back to Claude and is reviewed in round two. APPROVED or BLOCKED stops immediately. The cap produces ROUND_LIMIT, never a fake approval. Use `--planner codex` to reverse roles. Optional `--kind patch` requests a code patch proposal instead of a plan; the patch is **only text**, never executed or applied. A human must inspect the result and separately approve any actual code modification. No automatic git commit, push, merge, CI, deployment or installation.

## Bounds

- Default 2 rounds, maximum 3: at most 4 or 6 model invocations. Each is a fresh, limited call in a private temporary directory, with a default 90-second deadline (10–180 seconds configurable). Any error/invalid JSON/size overrun fails closed without automatic retry.
- Independent tools: the subprocess arguments request Claude restricted/safe mode, no built-in/MCP tools, strict empty MCP and no browser; Codex read-only sandbox, shell tool/apps/plugins/hooks disabled, empty MCP, no web search, no user config or rules. No bypass-approval flags. Managed policy/runtime versions can affect behavior, so this is not a security sandbox guarantee; verify on your own machine and use an isolated low-privilege environment. Both CLIs start outside your actual project. The explicit context is sent via stdin, not an argument containing a file path.
- Only a small named allowlist of OS environment variables is passed (not API tokens or copied agent config). The official CLIs may access their existing local login state themselves and maintain their own operational files; the runner does not read them. It requests Codex ChatGPT login and uses Claude's normal login in safe mode. This cannot guarantee zero provider billing: no paid API integration is supplied; actual subscription limits, CLI behavior and any overage must be checked by the user. No model calls occur in demo/dry-run/tests. Exact currency spend is not tracked.
- This is a conservative proposal-review loop rather than an autonomous code executor. The actual live adapter still needs a smoke test with both CLIs installed. Use a disposable project and check that tool blocking really works before allowing private context.
- Outputs are local stdout JSON; exit 0 = reviewed/dry-run, 1 = runner failure, 2 = blocked or round cap. Nothing is published or changed. A model's approval is not human approval or a security audit. No automatic write/patch application is included in this release.

Official references for flags:
[Claude Code CLI reference](https://code.claude.com/docs/en/cli-reference),
[Codex CLI reference](https://developers.openai.com/codex/cli/reference).

## Repository

Original code; no copied third-party implementation. MIT license. This is a separate project, not tied to any particular repository. See SECURITY.md. If publishing, verify that the repository contains only the supplied code and docs, never run output or selected project context. The optional public-repository GitHub Actions workflow runs only offline unit tests and the synthetic demo on a standard Ubuntu runner; no provider credentials or model calls.
