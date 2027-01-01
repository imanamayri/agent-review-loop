# Bounded job execution and skill pre-screen

This experimental branch adds two independently scoped tools. It preserves
the stable review loop and the synthetic connected-staging demo.

## Job runner: one review job, durable status

The project backlog and task tracker remain authoritative for which work is
due. The local execution ledger records what actually ran, so two local
workers using the same ledger cannot unintentionally run the same job.

```sh
python3 job_runner.py --demo --job-id demo-001 "Synthetic review"
```

By default the ledger, result and redacted status are under the private
`~/.duoloop-jobs` directory. The status shows only a stable job ID, running
phase, times, status and model calls started, not the prompt, file paths,
source code or raw model output. Each job requires a distinct ID. A lock
prevents overlapping local workers; interrupted, failed and previously run
IDs are not automatically restarted. A new job ID is a deliberate retry,
not an implicit replay. Do not mix multiple ledgers to evade the limits.

An explicitly authorized real review job can call the existing adapters with
`--live`, a selected project and specific context files, and an explicit
`--daily-call-budget`. The worst-case calls (two per round) are reserved
before the first call. Reservations remain even on failures, and are local
call counts, not a financial meter or a provider quota counter. The provider
subscription and overage settings still need independent verification; the
runner stops rather than trying another provider. No code is applied or run.

If the owner already has a trusted private Drive-synchronized local
directory, pass `--status-dir /path/to/dedicated/status-folder` to also write
the redacted `DUOLOOP_STATUS.json` there. This is a local file projection, not
a Drive connector. No automatic upload, phone notification, chat routing,
or background service is installed. A scheduler can later invoke this
one-job process for explicitly permitted jobs, with stable IDs, bounded
budgets, a halt switch and a verified connection. Until then, a human starts
it. Never mirror the ledger or private result folder unless the owner has
separately approved its contents and access.

## SkillSpector gate: no installation

```sh
python3 skill_gate.py /path/to/pinned/single-skill-directory
```

The default looks for the existing SkillSpector 2.14.0 executable in
`~/.venvs/skillspector/bin` or on PATH. An explicit `--scanner` path may be
used. The single-skill candidate must have a SKILL.md, fit the small bounded
snapshot policy, contain no symlinks or special files, and have a clean pinned
source (do not scan an entire Git checkout as a single skill).

The tool copies the candidate into scratch without running it, invokes
SkillSpector in static-only mode with no inherited model credentials and a
strict complete-coverage/no-findings gate, verifies the exact scanned
inventory and version, and prints the candidate's content/mode fingerprint.
Failure, timeout, altered content, incomplete coverage, omitted files,
suppressed/active findings or a different scanner version all block.

`STATIC_SCREEN_CLEAR_MANUAL_REVIEW_REQUIRED` is deliberately not permission
to install. Verify the pinned exact bytes and inspect dependencies, hooks,
scripts, execution privileges and connector/data access separately. A
multi-skill plugin needs a full package review including non-skill files.
The scanner is not an OS sandbox, and this wrapper is not a universal hook
inside either assistant or package manager. Nothing is installed by the
gate. No LLM inference or automatic dependency installation is requested.

All automated tests use synthetic fixtures or mocked responses. The local
scanner can be validated on a harmless one-file fixture independently. Run
`python3 -m unittest discover -s tests -v` for the combined offline suite.
