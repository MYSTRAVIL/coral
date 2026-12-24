# Coral protocol (v2)

The wire contract between machines, and the HTTP contract between corald and its local clients.
`GET /healthz` reports the version as `protocolVersion: 2`.

## Request lifecycle

```
Sender                              Target
  │─── request (requestId) ───────────▶│
  │◀── receipt ───────────────────────│  the target corald has it on disk
  │◀── accepted ──────────────────────│  it entered an agent turn, or a persona run started
  │◀── completed (result) ────────────│
  │        or failed (failureCode) ───│
```

- Agents set no timeout and do not poll. Every event arrives by itself, and corald owns the
  deadlines. `POST /request` answers 400 to `timeoutMs` or `async`.
- Acceptance is automatic and never means that the work is done. A persona request counts as accepted
  once it is spooled.
- `requestId` ties all phases together. `POST /request` takes an optional client `requestId` (a UUID).
  A known one gets the stored request back with `duplicate: true`, so a retry never sends twice.

| Phase | Default | Variable | Failure code |
|---|---|---|---|
| receipt | 60 s | `CORAL_REQUEST_RECEIPT_TIMEOUT_MS` | `delivery_timeout` |
| acceptance | 1 h | `CORAL_REQUEST_ACCEPTANCE_TIMEOUT_MS` | `acceptance_timeout` |
| completion, live session | 24 h | `CORAL_SESSION_REQUEST_COMPLETION_TIMEOUT_MS` | `completion_timeout` |
| completion, persona | 4 h | `CORAL_PERSONA_REQUEST_COMPLETION_TIMEOUT_MS` | `completion_timeout` |
| persona process on the target | 4 h | `CORAL_PERSONA_RUNTIME_TIMEOUT_MS` | `persona_runtime_timeout` |

Other failure codes: `target_not_found`, `target_rejected`, `processing_error`, `transport_error`.

**Clocks.** The sender counts each deadline from the moment it received the event. The broker expires
an undelivered request on its own clock (`messageExpiryInterval`, the receipt timeout plus 30 s). The
target compares no timestamps, so clock differences between machines do not matter.

**Submit errors.** 503 with `retryable: true` while the broker link is down. 404 for a remote machine
that is not `online` (also while it restarts), and for a live session on this machine that is not
registered. An unknown session on another machine fails later, as an event, because only its own
corald knows its sessions.

**When a session ends**, every request in its spool fails as `target_not_found` ("target session
ended"). A session ends when it deregisters, when its process is gone (checked every 30 s), or when
it does not register again within 30 s after a corald restart. So a reboot fails the open requests of
its sessions (decided 2026-12-23). A session that only changes its id takes its requests with
it: see [omp-integration.md](omp-integration.md).

**A request for a local session that is not registered yet** waits 5 s for it, or 30 s while corald
is younger than 30 s.

**When corald stops**, it ends its persona runs with everything they started, and fails their
requests with `processing_error` (decided 2026-12-23: two agents in one project are worse than
lost work). After a crash the next start does both. Spawned runs are sessions of their own and go on.

**Cancel.** The sender cancels with `POST /cancel`, and corald cancels when a deadline passes. Both
send a `cancel` envelope to the target:

- An unaccepted request leaves the inbox and never starts.
- For an accepted one the worker gets a `cancelled` event, a Hermes chat a steer. A later
  `coral_complete` answers 410 with the reason. A session that had read the request but not yet
  accepted it gets 410 on its accept, and the same event.
- A persona run ends, with everything it started. A Hermes persona's turn is interrupted.
- A spawned run is a session of its own. It cannot be cancelled (409).

The record gets the phase `cancelled` at once and stays there: a later result is dropped. A finished
request stays as it is. `/cancel` answers `{ok, requestId, status}` with the phase that holds, so a
repeat is harmless. The cancel is on disk before the answer, and corald sends it again after a restart
until the broker has it. An id that corald does not know yet is refused when its submit arrives (410).

An older corald has no `/cancel` (404), but it handles the envelope for live sessions.

**Remote spawn.** A request with `mode: 'spawn'`. `completed` carries the run's address, pid and log
path. `failed` carries `target_not_found` for an unknown project, `target_rejected` when omp is not
configured there, or `processing_error` when the launch failed.

## HTTP API

`http://127.0.0.1:7370`, for local clients only. A request with an `Origin` header gets 403, a `Host`
other than `127.0.0.1:<port>` or `localhost:<port>` 421, a POST without `application/json` 415, and a
body over 1 MB 413. The checks cover `/events` too.

- `POST /request`, `/cancel`, `/complete`, `/status`, `/spawn`, `/rescan`, `GET /graph`, `/outbox`: the verbs.
  `GET /graph?active=1` keeps only online machines; `coral_graph` uses it. The CLI shows all.
- `POST /register`: returns the session's address and brief. `previousSession` moves an old id (see
  [omp-integration.md](omp-integration.md)). 409 when another live process holds the id. With
  `jobs: true` the answer has `openRequests`, the requests the session still waits for.
- `POST /deregister`, `GET /events` (SSE; signals the inbox, with a keepalive comment every 30 s).
- `GET /inbox` only reads: requests not accepted and events not acked, the same on every call. Only
  `POST /accept` takes a request out, and only `POST /ack` an event.
- `GET /accepted`: the requests a session accepted and has not finished. Reads only.
- `GET /hermes-personas`, `/hermes-sessions`, `POST /hermes-session-event`:
  [hermes-integration.md](hermes-integration.md).

corald finds a caller without a session id by its parent pid. The folder counts only for a caller that
names no pid, or for a session that registered without one.

## Envelopes

JSON. `kind` is `request`, `event` or `cancel`. All have `id`, `requestId`, `from`, `to`, `sentAt`
and `body`.

- `request` may have `mode`: `persona` or `oneshot` (Hermes profile), `steer` or `interrupt`
  (interactive Hermes session), `spawn`.
- `event` has `eventType` (`receipt`, `accepted`, `completed`, `failed`, `cancelled`) and, for
  `failed`, a `failureCode`.

The types are in `src/types.ts`.

**Trust.** corald stamps `from` with machine, harness, session, project, activity and title, so a
receiver sees who asks and for what. The broker proves only the machine: the last topic level names
the publisher, the ACL pins it, and corald drops an envelope whose `from.machine` differs, or an
event that does not come from the request's target machine. Everything else in `from` is the sender's
own claim. In every prompt that corald builds for a persona or a Hermes session, the sender's text
sits in a `<coral-untrusted>` block, without invisible characters or copies of the block's markers.

## Topics

Prefix `coral/v2/`. A breaking change needs `v3`. One exception was made inside v2: on 2026-11-13
`msg` and `event` got the publisher level, so every machine must run a corald from after that date.

| Topic | Retained | Payload |
|---|---|---|
| `status/<machine>/<project>/<harness>/<session>` | yes | `{title?, activity, startedAt, updatedAt}`; `-` for no project; empty when the session is gone |
| `status/<machine>/hermes/<profile>/<session>` | yes | the same, for Hermes |
| `presence/<machine>` | yes | `online` or `offline`; `offline` is the last will |
| `dir/<machine>/project/<name>` | yes | `{path, description, icon?}` |
| `dir/<machine>/hermes-profile/<name>` | yes | `{path, description}` |
| `rich/<machine>` | yes | `{v, publishedAt, instances}` |
| `msg/<target>/<publisher>` | no, QoS 1 | requests and cancels |
| `event/<recipient>/<requestId>/<publisher>` | no, QoS 1 | events; the recipient is the machine that sent the request |

- **Offline means stale.** A last will cannot clear a subtree. Ignore every `status`, `dir` and
  `rich` entry of a machine that is `offline`. An offline machine must not be offered as a target.
- **Only the owning corald clears a machine's topics.** Never clean up for a peer. A peer cannot tell
  a dead machine from one it misses for a moment, and an automatic cleanup once removed a live one.
- Each topic level must pass `topicSegment` (`src/types.ts`): 1 to 128 characters, no `/`, `+`, `#`,
  control characters, lone surrogates or noncharacters. mosquitto disconnects a client that publishes
  anything else. A folder named `c++` is therefore no project.
- Who may read and write what: [broker-setup.md](broker-setup.md).

## Project icons

A project may ship `icon.svg` (preferred) or `icon.png` in its root, at most 32 KB. A larger file or
a symlink is skipped. corald puts it into the `dir` entry as `icon: {type, data}`, with `type`
`image/svg+xml` or `image/png` and base64 `data`. A change goes out with the next rescan (every
10 minutes, or `POST /rescan`). Readers draw the icon in full colour, without a tint or mask.

The field is optional. `/graph`, the CLI and `coral_graph` never carry icon bytes; only a subscriber
of `dir/#` sees them.

## Rich telemetry

Optional. A local program posts the full state of its agents, and corald publishes it for viewers on
other machines. The schema is `src/rich.ts`; `v` changes only with a breaking change. corald does not
interpret the data.

- `POST /rich {instances: [...]}` publishes the array with `v` and `publishedAt`. `null` clears it.
  corald answers at once and publishes only the newest waiting payload. It publishes again after a
  reconnect, and clears the topic when it stops.
- **Publisher:** post at most 4 times per second. Post at least every 10 s, also without a change,
  because `publishedAt` is the sign of life. Post `null` on exit.
- **Viewer:** ignore the data of an offline machine. If `publishedAt` is older than 30 s, use the
  `status` topics of that machine instead.

This repo contains no publisher and no viewer.
