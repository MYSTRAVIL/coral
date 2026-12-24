# omp integration

How the omp hook, personas and spawned runs behave, and what they need from omp. Read this before you
change `hooks/coral-omp-hook.ts`. The comments there hold the detail.

Every field the hook reads from omp needs an assertion in the
[release gate](e2e-desktop-loopback.md). The hook needs omp 19.2 or later.

## Parts

- **Hook** (`~/.omp/agent/extensions/coral-omp-hook.ts`): registers the session, delivers requests and
  events, posts activity and title, and provides `coral_request` and `coral_complete`. Both have
  `loadMode: 'essential'`. Without it omp mounts them as bash commands, and models get the quoting of
  a multi-line body wrong.
- **MCP server** (`src/mcp.ts`): `coral_graph`, `coral_status`, `coral_spawn`. omp shows them as the
  bash commands `mcp__coral_*`.
- **omp-session-core** (`@mystravil/omp-session-core`, exact pin): gives the hook the session id and
  folder, the subagent flag, silent moves and busy or idle. The hook must start it first in its
  factory. Several extensions bundle it; their copies elect one provider per session.

## Who is on the bus

- **Subagents are not.** omp calls the extension factory again for each subagent. A subagent never
  registers and gets no brief, events or inbox. Its `coral_request` carries the pid of the omp
  process, so corald files it under the main session. Its Coral tools cannot be taken away, because
  tool registration is per process.
- **A session id belongs to the live process that registered it.** A second terminal that resumes the
  same session gets 409 and stands by. Its `/status` and `/deregister` are ignored, its
  `coral_request` waits for an id of its own, and its `coral_complete` is refused. omp 19.4.3 and later
  give the copy a new id as it opens, so it joins at once.
- **Each corald drops its own dead sessions.** Every 30 s it checks the pids of its registry. This
  catches a closed terminal, a crash and a kill, which skip the shutdown handler.
- **A corald restart empties the registry.** Each hook registers again when its `/events` stream
  reconnects, about 1 s later. Do not wait for the next turn: a headless run has one turn for hours.
- corald compares folders without case and trailing separators on Windows (`src/daemon/path-key.ts`),
  because VS Code reports `c:\` and Windows Terminal `C:\`.

## Settings the hook needs in omp

`scripts/install-omp.mjs` sets both. Keep them.

- **`task.workerThreads: 0`**. The hook keeps its submit queue, failure notices and identity check in
  module variables that a subagent shares with the main session. By default omp moves subagents to
  worker threads once 9 run at once, and each worker loads the hook again with its own copy. A request
  from there skips the check for a resumed copy and can go out as `@unknown`, a final failure is only
  logged, and the retry stops with the worker; the main thread takes the entry over after 3 minutes.
  Drop the setting only when the hook works per thread.
- **`mcp.shared: false`** (decided 2026-12-04). The MCP server names its caller by its parent
  pid (`src/mcp.ts`). With shared servers that parent is the omp daemon, which no session registered
  with, so `coral_status` and `coral_spawn` lose their session. omp gives a server no other session
  identity. Drop the setting only when the server can name its caller another way.

## Delivery

- The hook holds an SSE stream on `/events`. A signal makes it read the inbox and send the items as an
  `aside`, which also starts a turn in an idle session. It accepts requests by itself and never polls.
- omp starts the turn of an agent-attributed aside, or of a background job's result, **without
  `before_agent_start`**. So the hook posts `working` on `agent_start` too, and everything such a turn
  needs must be in the aside.
- omp keeps one event order per extension. Keep every corald call in a handler short (2.5 s).
- A headless run (`omp -p`) exits when its turn ends and no background job runs. Without jobs, the brief
  and the submit note tell it to stay in its turn while it needs a result.

**Queue.** The hook writes each request, cancel, completion, accept and ack to `~/.coral/omp-hook-queue/`
before it sends it, and sends it again until corald answers.

- Transport errors and 5xx retry (1 s, doubling to 30 s). A 404 retries for 60 s, because a restarted
  corald does not know its sessions yet. Other 4xx answers are final.
- After the first failed attempt (5 s) the tool returns `pending`.
- Another omp process takes over the entries of a dead one, or of one silent for 3 minutes. An entry
  expires after 24 h with a "could not confirm delivery" notice.
- Before you send a request again by hand, look for its text in `coral outbox --all --json`. A record
  means that it was sent.

**Shutdown.** omp waits 2 s for the handler. The hook uses 1.8 s in all: queued completions first, then
  accepts and cancels, then the deregister. Keep new shutdown work inside that budget; the pid check
  covers a missed deregister.

## Requests as background jobs

The hook starts each `coral_request` as an omp background job (`ctx.startAsyncJob`, omp 19.4.9 or
later). Code: `hooks/request-jobs.ts`.

- The user sees it in the job list and cancels it there or with `/jobs kill <job>`. The agent writes an
  empty string to `proc://<job>/kill`. Both send `POST /cancel`.
- omp delivers the result as the job's result, and the hook sends no aside for it. Receipt and
  acceptance only change the job's progress text and wake nobody.
- A headless run stays open for its jobs, so it needs no `sleep` loop.
- A subagent's request is a job of the main session, which also gets its result.
- `/new`, `/resume`, `/clear`, a branch and a rewind abort the jobs like a cancel does. The hook tells
  them apart by the transition event, and starts a new job in the conversation that follows. An abort
  without such an event within 3 s is a cancel.
- When the session ends, the target goes on. A later resume gets its open requests back as jobs.
- Without a job (an older omp, or `async.maxJobs` reached) events arrive as asides, as before.
- An older corald answers `/cancel` with 404. The job then comes back and says so.

## When the session changes

| Event | Bus effect |
|---|---|
| `/fork`, a branch, a silent move to a new file | new id; everything moves with it |
| `/new`, `/resume` | new id; accepted requests fail ("target session ended"), the rest moves. A `/resume` of the session the last fork or branch left counts as a return, so nothing fails |
| `/move`, `omp mv` | same id; registers again under the new folder's project |
| `/clear` | same id; open requests come back at once as an aside, with the brief |
| Rewind (Esc Esc, `/branch`, `/tree`, Edit, Retry) | same id; at the next turn start the brief and the open requests return, if the conversation no longer holds them |
| Compaction | same id; the same check. A running turn gets them at once, an idle session with its next turn |

- **New id:** the hook registers it with `previousSession`. corald moves the spool and the unfinished
  outbox records and answers `moved: true` once they are on disk. `moved: false` means that another
  live process owns the old id. An unconfirmed move is tried again at each turn boundary.
- omp sends no event for a silent move. The core follows each hop; the header field
  `providerPromptCacheKey` holds the first id and finds a chain of moves the hook missed.
- `/clear` brings open requests back instead of failing them (decided 2026-11-20). A rewind and
  a manual `/compact` send no aside: it would start a turn while the user still edits the prompt.

## Titles

The graph shows the first title omp gave the session: from the `session` record, else from the first
`title_change` record, else omp's name in memory, since the session file does not exist before the
first reply ends. Later renames are ignored on purpose. A session that a Coral request opened has no
title: omp makes one only from the user's own input, and the hook delivers a request as an aside. The
title appears once the user types. The hook does not set one itself, because omp then treats the name
as the user's and never changes it.

## Cards

In the terminal a card is a `{ render(width) }` rows object. In Tern it must be pi-tui nodes, because
omp drops the rows of a tool result there and cuts the rows of a message. `rowsOrNodes` picks the form.
Import the pi-tui modules statically and as a namespace: omp rejects the whole hook on an unknown path,
but a missing export is then only `undefined`.

## Personas and spawned runs

Both get their prompt on stdin. As an argument omp would read a leading `-`, `@` or `/` as its own
syntax, and Windows limits a command line to about 32,000 characters. The flags and their reasons are
in `src/daemon/spawn.ts`.

- **Persona:** `omp -p --no-session` without extensions, skills, rules and LSP. It stays single-shot
  and does not wait for background jobs: `config/omp-persona.yml`.
- **Spawned run:** a full session with the hook and `--wait-async`. corald chooses its id with
  `--session-id`, so the reply can name its address. It does not depend on corald.
- On Windows a spawned run needs a hidden console, or every console program that omp starts opens a
  window. Node cannot give one to a child that outlives it, so corald starts `cmd.exe` hidden, and cmd
  starts omp. corald takes omp's pid from the run's registration.
- Usage limits: Coral has no session reviver. omp waits for the reset by itself with
  `retry.maxDelayMs: 0` in its config (since 2026-09-07).

## Deploy a hook change

omp loads an extension without `node_modules`, so only the bundle works, never the source file.
`scripts/bundle-omp-hook.mjs` writes `dist/coral-omp-hook.ts` (needs bun; the core goes in,
`@oh-my-pi/*` stays external), and `scripts/install-omp.mjs` builds and installs it. Deploy corald with
it. Running omp sessions keep the hook they loaded until they restart.

`CORAL_HOOK_DEBUG=<file>` makes the hook log its events.
