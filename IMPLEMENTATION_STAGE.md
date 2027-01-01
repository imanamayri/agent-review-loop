# Implementation stage experiment

The v0.1.0 proposal/review loop remains unchanged. This branch is an offline
prototype toward issue #2, **not an autonomous coding release**.

## What is actually implemented

- `python3 staging.py --demo` stages a fixed, synthetic correction in a
  disposable directory and checks Python syntax without executing the file.
- The experimental library binds an explicitly supplied patch to its SHA-256,
  permits only listed existing regular text files, validates the unified diff
  via Git, checks actual changed paths and modes, and checks the original files
  are unchanged. Copies are disposed of afterward.
- The normal loop is still text-only. No model calls, runtime tests, persistent
  writes to a real project, commits, pushes, installs, web access or external
  tools are enabled by the staging demo. A hash is an integrity check, **not**
  proof of human authorization.

## Run offline

```sh
python3 -m unittest discover -s tests -v
python3 staging.py --demo
```

The demo reports `STAGED_OFFLINE`, one changed fixture, a syntax check, zero
model calls and no source-project changes. The test suite also rejects an
altered approval digest, wrong files, traversal, symlinks, new files, executable
mode changes, possible secrets, bad diff context, invalid Python and duplicate
or no-op changes.

## Before enabling the next stage

1. Validate both actual provider CLI directions and tool/context isolation on
   synthetic inputs; do not treat successful plan output as proof of sandbox
   strength.
2. Provide a real human approval step tied to the exact task, selected source
   hashes, patch digest, base revision, allowed paths and test commands.
3. Use a disposable least-privilege checkout (not a shared Git worktree for
   executing untrusted code); prohibit inherited credentials, hooks, network,
   dependency installs and arbitrary model-generated commands. The v0.1
   provider flags are not a security sandbox guarantee.
4. Execute only approved tests under an independently verified offline sandbox,
   with time, memory, process and output bounds. Neither syntax validation nor
   a mocked result is a real runtime test.
5. Present the exact diff, test evidence, review findings and remaining risks.
   Applying to a real checkout, creating a commit, merging, pushing or deploying
   still requires separate permission. Keep the read-only review default.

This intermediate prototype deliberately exposes only the synthetic staging
demo at the command line. It is not intended for secrets, private data,
employer material or production code execution.
