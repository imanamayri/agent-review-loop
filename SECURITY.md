# Security

This MVP is not a security boundary and does not claim to make untrusted models or CLIs safe. The installed CLI programs are trusted software; install them from official sources, review versions and managed settings, and run in an isolated disposable environment for live validation. User subscriptions and overage policies determine billing.

- No tooling or credentials are extracted from local agent configs, session logs, registry, API-key files, or secret stores. The CLI itself handles its normal authentication.
- Provider calls occur only with explicit `--live`. Inputs go to both providers; never use sensitive or third-party project data unless authorized. The file selection denylist/secret regex is only an additional safeguard, not a DLP guarantee.
- Model results remain data. A review's approval is only an advisory opinion. No generated commands are executed, no changes applied, no deploy/merge/publication.
- Per-call timeout terminates the child process group; software that escapes that group is outside this mechanism. Temporary result data is deleted on normal exit; CLI-owned caches/logs and failures can leave traces.
- Safeguards depend on current documented CLI behavior; test in an isolated project with no credentials beyond provider login before using real data. Windows live support, full cost tracking and a write-enabled workflow are future work.
