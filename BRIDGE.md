# Connected review and staging experiment

This is the next synthetic-only milestone after the offline staging experiment.
It preserves the stable v0.1.0 entry point.

## Run the connected flow

```sh
python3 bridge.py --demo
```

In an interactive terminal the program shows a reviewed patch and a full
approval bundle SHA-256. Read the diff and type the exact displayed
`STAGE <prefix>` challenge only if you want to test the disposable staging
step. Enter cancels. No piped approval or default confirmation is accepted.

The resulting `CONNECTED_FIXTURE_STAGED` report checks that the staged content
matches the known corrected fixture and the original is unchanged. Syntax is
checked, but the file is deliberately not executed. The demo uses zero AI
calls. For a noninteractive review-only test, use
`python3 bridge.py --demo --prepare-only`.

## Live synthetic smoke test

Only after verifying the authorized subscription accounts, available quota,
disabled paid overage and the installed CLI versions:

```sh
python3 bridge.py --live-fixture
```

This uses one Codex proposer and one Claude reviewer (Haiku and Terra, two
model calls maximum; `--planner claude` reverses roles). The only supplied
context is the known artificial conversion function. An independent
approval, exact canonical fixture patch and human approval are all required.
It stops on an invalid reply, noncanonical patch, rejected review, quota or
timeout error, or changed source. It never automatically retries.

## Boundaries

- The approval bundle binds the task, selected source hash, patch bytes and
  hash, and independent review evidence within the current session.
- Staging changes only a temporary copy and then removes it; no project
  execution, dependency installation, commit, push or deployment is enabled.
- The fixture's expected hash is an intentional deterministic smoke-test
  oracle. This is not a general patch validator or general runtime test.
- CLI flags, a digest and a model review do not guarantee isolation or
  security. Real-project context, runtime execution and applying changes to
  a checkout still require separately designed and verified controls.
- The original read-only `duoloop.py` remains unchanged.

Run the combined offline test suite with:

```sh
python3 -m unittest discover -s tests -v
```
