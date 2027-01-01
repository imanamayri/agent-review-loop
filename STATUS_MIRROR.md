# Private, one-way status mirror

The scheduler stores its authoritative private ledger and a redacted status
locally. Only the small validated status projection can be copied to an
explicit existing dedicated synchronization folder. No task text, source
paths, code, diffs, results, findings, provider logs, credentials or manifest
are sent. The destination itself is not a task source. It must not overlap the
private queue or original project. An already existing unrelated status file,
externally edited status file, removed status file or symlink is refused.

Before pointing the tool at a synchronized folder, verify the connected
account and sharing permissions in the cloud. Use a private, dedicated folder
and an official sync client with streaming rather than downloading a complete
Drive. The user must explicitly select that exact destination. Do not copy
the whole queue or project. To configure one-time and sync the current status:

```sh
python3 status_mirror.py --queue-dir ~/.duoloop-pilot configure --destination "/absolute/path/to/explicit/private/status/folder"
```

A subsequent scheduler tick refreshes the projection, or the owner can
explicitly invoke `sync`. The output is deduplicated and replaces only the
previously verified own file; the cloud-side file and permissions must be
read back independently before declaring synchronization successful. A
projection failure cannot trigger a new model call or retry. This is status
only, not remote execution or automatic publishing. The private ledger
remains authoritative. Local projection tests use temporary directories;
actual cloud synchronization needs an owner-device test.
