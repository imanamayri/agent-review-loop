# Approved local review queue (experimental)

The queue is a local execution manifest, not a second product backlog. An owner
selects a specific task and context files, and the runner binds them to a content
digest. This is the next step toward a scheduler; it does not install one or
ingest jobs automatically from a sync folder, a ticket, a chat or the web.
The initial scope is one read-only **plan** review, not patch application.

## Prepare and inspect one job

Keep the queue outside the checked-out project and any synchronized directory.
Use a private user-owned directory (0700). The manifest is created once with
0600 permissions, disabled and unapproved, and will not overwrite an existing
one.

```sh
python3 queue_runner.py --queue-dir ~/.duoloop-pilot prepare \
  --project ~/some-project --job-id pilot-001 \
  --context src/example.py --planner codex \
  "Review a narrowly scoped improvement; propose a plan, no edits."
python3 queue_runner.py --queue-dir ~/.duoloop-pilot preview
```

Preview checks the approved snapshot, schema, ordered queue, history and stop
marker, without writing or starting a model. Once the actual subscription
accounts, quotas, disabled paid overage and CLI isolation settings have been
checked, the owner may approve the displayed exact task and context and run
the one selected job:

```sh
python3 queue_runner.py --queue-dir ~/.duoloop-pilot authorize &&
python3 queue_runner.py --queue-dir ~/.duoloop-pilot run-one
```

The authorize command requires an interactive TTY and the exact printed
challenge. Enter cancels. It authorizes only the first pending job. The runner
will not skip past an unapproved job, automatically retry a failed or
interrupted ID, or run two jobs simultaneously in the same execution ledger.
A changed context or manifest stops the job; the same reserved call allowance
is not automatically refunded. The default budget is two model calls per UTC
day (one planner, one reviewer), limited to 2–6 in this experiment. These
are **call counts**, not provider balance or financial guarantees. The planner
and reviewer use the existing bounded CLI adapters. Only one review round is
permitted; the returned plan and status are not authority to execute code.

The private execution result and redacted status file are under
`~/.duoloop-pilot/state/`. No project file, Git branch, PR, deployment, external
message or Drive file is changed by the runner. Do not copy the manifest or
ledger into a shared folder. The minimal status does not contain prompts or
context; a separate verified sync may project it later.

## Pause

```sh
touch ~/.duoloop-pilot/STOP
```

This blocks future starts and checks the marker before each next model call.
It does not kill a call already in flight; interrupt its terminal if necessary.
Resume only after reviewing the state and removing the marker explicitly.
The scheduler must never clear a pause marker on its own. If an earlier
RUNNING record is left after interruption, the queue stops for manual state
reconciliation rather than replaying it.

Do not use separate queues to bypass a limit. The current manifest can
accommodate multiple independently approved entries; new content snapshots and
IDs require deliberate preparation, not automatic trust in remote documents.
Unattended dispatch, continuous sync, production writes, broader tool access
and runtime tests of generated code require separate isolation and testing.
The CLI adapters are not a substitute for OS-level isolation.

## Checks

```sh
python3 -m unittest discover -s tests -q
```

Tests use synthetic data and mocked model calls. The real-project pilot
preflight can be exercised on a bounded read-only source snapshot with mock
responses, then on the owner's authenticated computer with one real plan job.
This avoids claiming a simulated review was actual model output.
