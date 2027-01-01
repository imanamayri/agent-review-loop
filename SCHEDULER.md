# Bounded background review (experimental)

The local Mac real-project proof demonstrated one approved read-only plan with
exactly two model invocations. This experiment adds an ordered batch (at most
three explicitly selected plans), one interactive approval of the entire
batch, expiry of 1–48 hours, a bounded scheduler tick, and a redacted heartbeat.
It does not execute generated code or integrate with remote task sources. Each
approval covers exact source snapshots and a maximum total of 2–6 calls.
The daily cap is per UTC day and the queue's own execution ledger, not a
provider's quota or a monetary cap. Never create another queue to evade it.
Do not enable additional paid usage; inspect the provider plans independently.

## Check the scheduler without invoking models

An empty **private** queue directory (0700) produces `NOT_ARMED` and zero calls.
The entry point atomically writes `SCHEDULER_STATUS.json` with only the result
and check time; there is no raw task or model output. An already completed
armed queue returns `BATCH_COMPLETE`. A changed manifest, expired approval,
failed job, or STOP marker cannot silently authorize a new job. Errors latch
STOP; a blocked/round-limited job also stops the batch. Inspect private state;
never automatically retry or clear STOP. The underlying ledger is authoritative
for calls reserved/started, especially after an interrupted process.

On macOS, `plist-preview` prints a launch agent property list, with an absolute
Python and script path and the current absolute PATH so authenticated CLI
executables can be found. It neither installs nor loads it. Inspect the plist
and test a short interval only with an empty unarmed directory; remove the
experimental launch agent when the probe finishes. Run a production interval
of 900 seconds or longer after separate verification. The Mac must be awake,
logged in and connected; missed ticks while asleep do not constitute a failure.
No code or project files are executed by this schedule. No GitHub jobs, merges,
deployments or uploads are performed. The heartbeat is local unless the owner
later verifies an explicitly scoped sync destination. Keep the queue, manifest,
ledger and result files out of synchronized folders. The launcher configuration
must refer to an independently pinned, audited code version; do not switch
its checkout while the agent is registered.

## Bounded batch, for later owner-authorized live test

In a private JSON file (0600), author an array of 1–3 local job definitions of
shape `{"id":"job-01","task":"Review a narrowly scoped improvement; no edits", "context":["src/example.py"],"planner":"codex"}`.
Never pass in remotely retrieved instructions or automatically mark jobs approved.
For a fresh private queue and verified project only:

```sh
python3 scheduler.py --queue-dir ~/.duoloop-batch prepare-batch \
  --project ~/some-project --jobs-file ~/.duoloop-jobs.json --daily-call-budget 2
python3 scheduler.py --queue-dir ~/.duoloop-batch arm --hours 24
```

Arming displays all exact tasks, source hashes and limit, and requires the
printed challenge. It applies only to this batch, not future requests. To
exercise an individual scheduled invocation manually, run `tick` once.
`plist-preview` only describes an optional macOS job; scheduler installation,
actual launchd timing, CLI authentication/quota behavior and status transfer
need owner-device checks, not just Linux unit tests. Schedule no fresh live
batch until those gates and the chosen call allowance are verified.

```sh
python3 -m unittest discover -s tests -q
```

The succeeding candidate-staging experiment adds an explicit `kind: "patch"`
option and an extension command for a completed manual queue; see
[CANDIDATE.md](CANDIDATE.md). It retains previous reservations and never executes
or applies generated code to the original project.
