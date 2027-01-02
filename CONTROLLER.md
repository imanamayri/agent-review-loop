# Durable local dispatcher (experimental)

The persistent user login LaunchAgent runs **one** controller tick on a fixed
interval. It performs no work until a local owner has explicitly approved a
specific batch with `scheduler.py arm` and registered its exact manifest and
arm record with `controller.py register`. Direct scheduler and queue runner
invocations refuse registered batches. The dispatcher takes a nonblocking
global lock and checks aggregate UTC-day reservations across registered
queues, including historical completed or stopped pilots. This cap counts
reserved calls, not actual provider quota. There is no remote instruction
ingest, shell execution from model output, automated repo write, CI, merge,
deployment, payment, or self-update.

Only one controller should be used per OS account. The cap covers its
registered queues, not separate manual CLI calls or other installations.
Before registering, unload all old standalone queue LaunchAgents and verify
nothing is running. Keep existing private ledgers (including STOP files).
History-only registrations do not modify their original queue or ledger.

Use a separate pinned checkout for the persistent code. Do not edit that
checkout while the service is loaded. On another computer, install Python,
Git, the relevant CLI tools and their own authorized accounts; install Node
for JS/TS testing, then clone this repo and repeat the local installation.
Never transfer auth tokens or sync raw private queues to Drive.

## Initial installation, no new model calls

```sh
python3 controller.py --controller-dir ~/.duoloop-controller init \
  --daily-call-budget 4 --history /absolute/path/to/first-completed-queue \
  --history /absolute/path/to/second-completed-queue
python3 controller.py --controller-dir ~/.duoloop-controller tick
python3 controller.py --controller-dir ~/.duoloop-controller plist-preview --interval 300
```

The owner may install the generated plist in their user's LaunchAgents folder
and load it explicitly with launchctl. The default initial status is IDLE;
the owner must confirm the system's actual heartbeat. It only operates when
macOS is running and the user's session is available. The approved queue
files, registry, and ledgers remain local and private. Use `controller.py
--controller-dir ... stop` to stop all queued work at the next guard; unload
the LaunchAgent for removal. A crashed/mutated ledger, blocked job, or STOP
requires inspection, not automatic retry or resetting history.

New jobs: create a disabled queue with `scheduler.py prepare-batch`, configure
a dedicated private status destination if desired (including before any job
has run), explicitly approve `arm`, and interactively `register`. The
controller executes at most one job per tick and preserves the exact review
and staging behavior. Each active queue has its own cap and expiry, in
addition to the controller's aggregate cap. An unfinished batch never starts
after expiry; reserve the full possible review round count before calls.
Nothing applied to the source repository. Integration, runtime tests and
pushes remain separate owner-controlled steps.

This is an experimental transport and dispatch layer, not a fully autonomous
coding/release system. No untrusted task document is automatically consumed.

## Combined approval for a new batch and an aggregate cap

The owner can prepare a new disabled queue and use a single exact local
approval for its scope, maximum reservations, expiry and global cap:

```sh
python3 controller.py --controller-dir ~/.duoloop-controller approve-batch \
  --queue-dir ~/.private-new-queue --daily-call-budget 10 --hours 8
```

The registry accepts an explicitly chosen global cap between 2 and 48; default
pilot batches remain capped at six reservations and one job per tick. Larger
independent batches require the opt-in below. The confirmation
pins the disabled manifest, registry, UTC day, requested cap and expiry.
It will not approve more reservations than the new cap minus today's prior
reservations. The existing private ledgers remain intact. No calls begin
inside approval itself; the installed dispatcher handles the registered
batch. Update the pinned worker only when unloaded and no job is running.

## Optional independently scoped batches

Use `approve-batch --independent` only when the owner explicitly confirms
that all jobs are independent. The controller also rejects overlapping
selected source files. The exact local approval pins that option along
with the tasks, expiry, cap and registry. Existing approvals keep their
original fail-closed behavior.

A valid completed REVISE-only result exhausting its reserved review rounds
remains terminal ROUND_LIMIT; it is not staged, retried, or used by another
job. Other approved independent jobs may run on subsequent ticks within the
original expiry and aggregate budget. Malformed results, unsafe findings,
BLOCKED, provider failure, unexpected scope, changed snapshots, and any
STOP still halt work. The previous reservation remains counted and the
ledger remains immutable. No original project files are changed.

Existing stopped queues and controller STOP markers are not cleared by
this upgrade. Inspect them and explicitly authorize any recovery separately.

## Explicit recovery of a previously stopped ordinary rejection

Only after a human has read the actual failed job's review findings and
confirmed the failure was a normal correctness/quality issue (not security,
malformed output, provider error, changed scope or a manual STOP), the owner
may explicitly recover the untouched independent pending jobs from a prior
batch with an exact interactive confirmation:

```sh
python3 controller.py --controller-dir ~/.duoloop-controller recover-independent \
  --queue-dir ~/.private-previous-queue --hours 8
```

This checks local result, original scheduler heartbeat, unique job IDs,
private original STOP markers, pinned registry and source snapshots, disjoint
scopes, and remaining reservations under the **unchanged** global daily cap.
The failed job stays terminal and no model calls occur in recovery itself.
The original registry, arm, ownership marker, heartbeat and both STOP
markers are preserved in private recovery records. A fresh bounded expiry
must be explicitly approved for the exact untouched jobs, even if the old
expiry passed. Root STOP is the last barrier released; a partial operation
remains stopped for inspection. Do not run this after a safety or manual
stop, or if you cannot actually verify the failed job's findings.

## Scaling only after an explicit owner decision

Default pilot preparation remains limited to three jobs and six calls.
Larger **disabled** independent batches can be prepared with
`scheduler.py prepare-batch --scaled --daily-call-budget 12`, up to six
explicit jobs and at most twelve reserved calls. They cannot be run through
the standalone scheduler or manual queue executor. Use the controller's
exact `approve-batch --independent --daily-call-budget N` confirmation,
where N is the owner's chosen aggregate UTC-day reservation limit (2–48).
The existing registry and ledger are not raised by installing this code.
Every batch is subject to disjoint source scopes, the actual reserved total,
its unchanged context snapshot, expiry and provider/security stop rules.

A plan can explicitly request `"kind":"plan","rounds":2` just like a
bounded patch: one revision with an independent reviewer, maximum four
reserved calls. No infinite retries, generated commands or self-updates.
The owner should choose the cap against their actual provider allowances;
the cap is neither provider usage information nor permission for paid overage.

## Owner questions, alert events, and retirement

The review schema separates harmless missing context or a product decision
(`CLARIFY`, exactly one short non-sensitive question) from a genuine rights,
privacy, safety or permission barrier (`BLOCKED`). A completed clarification
is parked as `NEEDS_CLARIFICATION` in an independent batch, keeping its prior
reservation. The remaining independently approved jobs continue. A normal
revision can use its explicit second round; a blocked proposal is never
applied. There is no automatic new model call for an answered question yet.

Configure a dedicated, local user-owned status folder with
`python3 controller_mirror.py --controller-dir <controller> configure --destination <folder> --include-questions`.
The optional question flag projects only validated short owner questions, not
raw findings, task text, project paths, source, or credentials. The read-only
projection contains controller status and the latest 100 deduplicated event
IDs. Repeated PAUSED ticks from the same STOP share an event; ordinary job
questions have stable job-specific keys. The service never ingests data from
this folder. The remote notification consumer must independently verify its
private destination and deduplicate alerts.

After actual human inspection of a blocked result, an explicitly authorized
`retire-and-approve` may retire that old batch without deleting the old STOP,
ledger, result, candidate or reserved calls. Every previously untouched
task must be explicitly transferred exactly once, with its source snapshot
unchanged and a fresh ID. No identical previously started task may be replayed.
A new independent batch and its proposed aggregate cap are shown in one
exact approval. The old queue stays stopped and history-only; root STOP is
archived only after the new registry is fully verified. This is not a way
to override a rights or security rejection. The owner must confirm unrelated
new jobs are safe to start. If the operation is interrupted, inspect without
retrying or deleting history.

## Independent provider lanes and quota windows

An explicitly independent controller batch may include `"kind":"solo_plan"`
with `"planner":"claude"` or `"planner":"codex"` and one reserved call.
The outcome is SOLO_PROPOSED, an unreviewed read-only plan, not an approved
patch, live feature, or execution. Paired plan/patch jobs still require both
providers. The registry counts aggregate reservations and separately
attributes each reservation to the correct provider (including historical
paired jobs); these are **local reservation counts**, not provider tokens
or actual subscription percentages.

Each provider has separate session, weekly, model, and unknown pause records.
A detected, narrowly recognized CLI subscription-limit failure parks the
affected job, retains all reservations and pauses only that provider/window.
Independent eligible jobs with the other provider continue in their original
approved scope. Pending jobs resume when every recorded pause window for their
required providers has expired. Use a provider's exact reset timestamp when
the CLI makes it available; if no reliable timestamp is returned, the pause
is indefinite until explicitly confirmed. Do not guess reset times or buy
credits; no unsupported or private quota endpoint is called. Unknown errors
remain technical failures rather than being misclassified as budget limits.

The owner may enter a verified timezone-aware provider reset using
`controller.py --controller-dir <controller> pause-provider --provider claude --window session --until <ISO-TIMESTAMP-WITH-OFFSET>`.
The analogous weekly window is distinct. An indefinite pause may be lifted
with an exact interactive local `resume-provider` confirmation only when
the provider allowance is actually available. These commands neither set
provider billing limits nor increase the aggregate controller cap.

The patch compiler now performs fixed syntax-only checks before sending the
candidate to review and can use a reserved second round to fix safe anchor
or syntax mistakes. If the ordinary quality limit is reached, park that
candidate without applying or executing it. Scope/secret violations and
unexpected technical errors still stop globally. Technical failure events
include only a fixed diagnostic label, not raw private exception text. The
older technical-stop retirement requires verified local event evidence, no
partial candidate, unchanged original source snapshots and a fresh explicit
owner approval for untouched independent jobs, never a retry of the unknown
failure.

## Opt-in signed remote intake (release-candidate workflow only)

The local owner may install a separate RSA public key, a fixed project and
explicit source-file allowlist, private queue root, synced inbox and redacted
status root. `signed_intake.py` prints the policy, key SHA-256, maximum daily
cap and an exact local `ENABLE-INBOX` confirmation. The signing key is never
stored in the synced inbox or in the repository. Never accept unsigned text,
raw task documents, or instructions from a model/provider as authorization.
The signed envelope is base64 payload and base64 RSA/SHA256 signature, verified
with the system OpenSSL. Its payload pins version, type, project ID, unique
32-hex request ID, created/expiration timestamps and exact jobs, or the exact
prior job ID, SHA-256 of the recorded clarification question and bounded owner
answer. Expiry is for admission; approved local work has the existing bounded
batch expiry. Use an authenticated owner-directed signer, not a public webhook.

Each controller CLI tick may admit one verified batch only if no prior batch
is pending, the current registry is unchanged, and the same existing local
cap and remaining reservations suffice. There is no remote cap increase,
file-scope expansion, shell execution, runtime testing, main write, merge,
deploy, purchase or provider-account change. A response to a clarification
uses the same original verified question and unchanged source scope, unique
new job ID, new reservation and existing review controls. A replay, unknown
signature, expired request, duplicate job or out-of-scope path cannot launch a
model. Signed invalid requests are privately recorded with a bounded receipt;
unsigned invalid files do not stop otherwise authorized work. `STOP` disables
admission and work; `INTAKE_DISABLED` disables new admission only. A partial
registration is never automatically retried. The status root contains only
redacted intake receipts and per-batch status, not prompts or raw output.

The local CLI deadline is up to 180 seconds (not extra model calls). In an
independently approved controller batch only, a typed CLI timeout after the
process group was terminated may park its specific job as TECHNICAL_TIMEOUT,
provided the source snapshot, guard, ledger and absence of a partial candidate
are verified. The full reservation stays counted and the job is never retried.
A second such timeout in that batch stops the controller for inspection.
Unknown errors, changed state, malformed responses, security/rights concerns
and manual STOP retain the existing fail-closed behavior. A timeout is not a
provider quota reset or permission to buy credits.
