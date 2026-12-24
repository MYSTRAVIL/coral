# Known gaps

Limits we accept.

- **A target that never calls `coral_complete`** leaves its request `accepted` until the completion
  deadline (24 h for a session). This concerns Hermes chats most, because nothing reminds the model.
- **A result for a session that has ended** waits for a resume of that session. A headless run stays
  open for its requests, unless omp has `async.printWake: false`.
- **omp does not tell an extension why it aborts a job**, a cancel or the end of the conversation. So
  a cancel leaves 3 s late, and a rewind of a turn that omp has not recorded yet cancels the open
  requests. See [Requests as background jobs](omp-integration.md#requests-as-background-jobs).
- **`omp mv` refuses to move a session with an open request**, as with any running background job.
- **Subagents can call the Coral tools.** They are not on the bus, but omp registers tools per process,
  so the hook cannot take them away. It needs an omp feature.
- **What an omp persona started can outlive corald on Windows** when corald is killed while it stops:
  listing those processes takes a PowerShell start. The persona itself always ends.
- **The broker proves only the machine.** Session, harness, project and title in `from` are the sender's
  own claim, and the link has no TLS.
- **An offline machine leaves its retained topics on the broker** after an unclean end. Readers hide
  them. Only a person may clear them: `scripts/purge-ghosts.mjs`.
- **A `service` must handle its own inbox.** Coral gives it HTTP and CLI calls and no adapter. The only
  service today takes no requests.
