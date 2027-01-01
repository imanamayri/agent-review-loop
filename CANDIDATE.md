# Scoped reviewed candidate (experimental)

An explicitly selected job can now have `kind: "patch"`. The planner and
reviewer still make only text-based calls; an independently approved, exact
Git unified diff is validated and applied to disposable copies, never the
source checkout. No shell command from a model is accepted. File creation,
deletion, renames, mode changes, binaries, unselected paths and secret-like
contents are refused. The local owner approves the exact preselected purpose,
source files, snapshots, expiry and call cap, including **candidate staging**,
not the not-yet-produced patch or any real-repository application.

The private ledger records CANDIDATE_STAGED only after scope, exact diff,
original-source consistency and static checks. A private candidate directory
contains the exact review diff, changed-file copies and an integrity marker.
Always require both CANDIDATE_STAGED in the ledger and the complete marker
before inspection, since an interrupted copy may leave incomplete artifacts.
No change is pushed or applied to the app. No generated code is imported or
executed; no test suite is claimed to have run. Python AST is a syntax-only
check; optional Node parser checks JS and TypeScript on supported installed
versions without execution. If Node is unavailable or unsupported, that check
is explicitly null. TypeScript parser does not perform type checking.

A failed, stale, malformed, out-of-scope or unapproved candidate stops the
batch; no retries. Review and integration require a separate release decision,
tests in an isolated environment, and normal branch protections. Never copy
the private candidate directory, manifest or ledger into a synchronized folder.

## Preserve a completed pilot's call ledger

The local scheduler may extend a completed, successful **manual** queue once
with a new bounded job; no extension of stopped or already scheduled queues.
The old history, original project path and its reservations stay intact.
Only new selected sources are snapshotted. The owner inspects the new task and
explicitly approves the new cap and expiry:

```sh
python3 scheduler.py --queue-dir ~/.duoloop-pilot extend-batch \
  --jobs-file ~/.private-new-jobs.json --daily-call-budget 4
python3 scheduler.py --queue-dir ~/.duoloop-pilot arm --hours 1
```

These example four calls include the earlier two **in the same ledger**. Do
not create a new queue just to evade limits. This is a count of explicitly
reserved calls and not a provider quota/credit balance. At most three total
jobs and six calls in this pilot. For a live run use the already authenticated
subscriptions with paid overage disabled. Stop if a provider rejects the call.
A fresh, user-approved, bounded job must be deliberately added; arbitrary
remote ingestion is not enabled. The existing macOS launch-agent probe can
invoke `tick` with that approved private queue and remove itself afterwards.

## Deterministic diff and bounded revision

After the first real timed pilot, the reviewer rejected a handwritten diff
due to incorrect hunk counts, ambiguous global ordering, a contradictory
comment and an undefined-city edge case. The new structured candidate path
requests exact unique original-text anchors and replacement strings, never
handwritten diff headers. Local code rejects duplicates, overlap, unselected
files, invalid JSON and unsafe input, computes Git blob IDs and hunk counts,
and forwards only the exact deterministic diff to the independent reviewer.
No model text is executed.

A patch job may explicitly declare `"rounds": 2` at preparation. The owner
sees and authorizes up to four calls; the ledger reserves all four before
starting, even if the first review approves. Only a genuine REVISE verdict
can lead to the second bounded round, against the same original snapshot.
Aborted/invalid model output, BLOCKED, source changes and the stop marker
stop the job, not trigger retries. Total pilot reservations remain at most
six and the daily reservation cap remains enforced. Plan jobs are still
one round. The existing rejected/live queue remains stopped and intact;
do not clear its history or create another queue to evade a prior limit.
