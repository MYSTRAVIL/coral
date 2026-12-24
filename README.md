# coral

A cross-machine agent bus for oh-my-pi (omp), Hermes Agent and service daemons. Agents send each
other tracked requests, start work on other machines, and see one live graph of the active sessions
and the available personas.

![A request travels from an agent on a desktop through corald and the broker to an idle agent on a laptop. That agent wakes up, does the work and completes the request, and the answer returns to the first agent, which kept working in the meantime.](docs/media/request-flow.gif)

Named for the Coral of Armored Core 6: the author's Hermes personas are Coral lifeforms, and this bus
is the medium they speak through.

Coral is a personal project in daily use, made for one person with several machines on a home network.
It is shared as it is, under the [MIT license](LICENSE), without promised support. It reads internals
of omp, so an omp update can break it. Last tested with omp 19.8.14 on Linux and 19.8.6 on Windows; the
hook needs 19.2 or later.

| Document | Content |
|---|---|
| [docs/coral-overview.md](docs/coral-overview.md) | what Coral is, for people who do not work on it |
| [docs/protocol.md](docs/protocol.md) | request lifecycle, deadlines, HTTP API, envelopes, topics, rich telemetry, icons |
| [docs/omp-integration.md](docs/omp-integration.md) | how the omp hook, personas and spawned runs behave |
| [docs/hermes-integration.md](docs/hermes-integration.md) | Hermes routing policy, API contract, setup |
| [docs/broker-setup.md](docs/broker-setup.md) | mosquitto config, users, ACL, operation |
| [docs/e2e-desktop-loopback.md](docs/e2e-desktop-loopback.md) | the release gate with real omp sessions |
| [docs/known-gaps.md](docs/known-gaps.md) | accepted limits |

## Security

**Access to the bus is shell access.** Any machine on your broker can start an omp run on any other
machine that has `CORAL_OMP_CMD` set. These runs use `--approval-mode yolo`, so nobody confirms what
they do. Coral has no list of allowed senders.

- Run your own broker for your own machines. Do not share it with other people.
- Never open the broker's port to the internet. The link has no TLS, so passwords and requests travel
  in plain text. Use a VPN between networks.
- Leave `CORAL_OMP_CMD` empty on a machine that must not start agents for others. Its open sessions
  still receive requests, and each works with the approval mode you gave it.
- corald's HTTP API listens on `127.0.0.1` without a login. Every local program can use it.
- The graph shows project names, folder paths and session titles to every machine on the bus.

Found a security problem? Please [report it privately](https://github.com/MYSTRAVIL/coral/security/advisories/new),
not in a public issue.

## What it does

- **Requests:** submit work with `coral_request`. Receipt, acceptance, and completion or failure
  arrive as automatic events.
- **Idle delivery:** a request or an event starts a turn in an idle omp session.
- **Personas:** corald runs a fresh omp one-shot in a project, or asks a Hermes profile.
- **Spawn:** start a headless omp run in a project on any machine.
- **Live graph:** machine, project, harness, session and activity, plus a directory of the projects
  and personas on each machine.
- **Rich telemetry (optional):** a machine publishes full agent state for a remote viewer.

## Architecture

```
  agents / CLI / services                        (per machine)
        │  localhost HTTP (127.0.0.1:7370)
        ▼
     corald   one daemon per machine, the only MQTT client there
        │  MQTT 5 (retained topics, QoS 1, last will)
        ▼
   mosquitto   one broker for all machines
```

- **Agents never speak MQTT.** They use the local corald, which owns the session registry, the
  request lifecycle, and the persona and spawn runs. Everything local to a machine is done by that
  machine's corald.
- **Broker:** retained topics hold the live state, the last will marks a machine offline, and
  persistent sessions queue requests for an offline machine. Run it on a host that is always on, so
  the bus survives a desktop being off.
- **Adapters:** the MCP server (`src/mcp.ts`), the `coral` CLI (`src/cli.ts`), the omp hook
  (`hooks/coral-omp-hook.ts`) and the Hermes plugin (`hermes-plugin/`).

Decisions:

- No fleet dashboard in this repo. Viewers are separate projects.
- No TLS on the LAN. Each machine has its own broker user, and the ACL stops one machine from
  publishing as another.
- Claude Code integration is retired (2026-09-21). Old records with a `claude` address still load.
  Registration, routing and spawning reject that harness; do not accept it again.

Coral runs on Windows and on Linux, x64 and ARM64. Nobody has tried it on macOS.

## Addresses

| Target | Form | Meaning |
|---|---|---|
| Session | `machine/<project>/<harness>/@<session>` | one live agent |
| Persona | `machine/<project>/omp` | a fresh one-shot run in that project |
| Hermes profile | `machine/hermes/<profile>` | a persistent persona per sender; `mode: 'oneshot'` makes it stateless |
| Hermes session | `machine/hermes/<profile>/@<session>` or `machine/hermes/@<session>` | an interactive Hermes session |
| Session without a project | `machine/<harness>/@<session>` | |

`harness` is `omp`, `hermes` or `service`. A `service` is a daemon that registers as
`machine/service/@name`, for example a collector for a dashboard. It has no persona. A project must
not be named `hermes`.

```
coral request desktop/website/omp/@<session-id> "..."
coral request desktop/website/omp "..."
coral request pi/hermes/default "..."
```

Ask a persona about a project's content. Ask a live session about its own work in progress.

## Verbs

Agent tools. omp gets the first two as native tools from the hook and the other three over MCP;
Hermes gets all five over MCP.

| Tool | What it does |
|---|---|
| `coral_request` | sends a request and returns its `requestId` at once |
| `coral_complete` | finishes a request you received and delivers the result |
| `coral_graph` | shows every reachable machine, project, persona and session |
| `coral_status` | sets your one-line activity |
| `coral_spawn` | starts a headless omp run. A local target answers when the run has joined the bus, at most about 10 s later, with `address`, `pid` (missing if it has not joined yet) and log path. A remote target returns a `requestId`; the same facts arrive as its result |

CLI verbs. `coral` without a verb, or `--help`, prints the usage.

| Verb | What it does |
|---|---|
| `request`, `complete`, `graph`, `status`, `spawn` | same as the tools |
| `outbox [requestId]` | open requests you sent. `--all` adds finished ones, `--json` prints raw JSON |
| `inbox [--peek]` | prints pending items, then accepts the requests and acks the events. `--peek` only prints |
| `accept <requestId>`, `ack <ids>` | does one of those steps by hand |
| `recv --wait [s]` | waits for one inbox item, then accepts or acks it |
| `rescan` | scans the project folders now |

- A verb that acts as a session takes `--harness` (default `omp`) and `--session` (default `cli`).
  `complete` without them finds the worker by `requestId`.
- `graph` prints the first 8 characters of a session id. That is not an address; take the full id
  from `coral_graph`.

## Install and operate

You need Node 22 or later, git, omp, bun (for the hook bundle), and one mosquitto broker. Start with
one machine and two omp sessions, and add machines when that works.

1. Broker, once: [docs/broker-setup.md](docs/broker-setup.md). For one machine, a mosquitto with its
   default configuration is enough.
2. Clone this repo and run `npm ci`. On Linux clone it to `~/coral`, or change the paths in the
   unit file of step 4.
3. Copy `.env.example` to `.env`. Set `CORAL_MACHINE`, a unique name for this machine. For a broker on
   another host, set `CORAL_BROKER_URL`, `_USER` and `_PASS`. Read [Security](#security) before you set
   `CORAL_OMP_CMD`.
4. Install corald.
   - Windows: `powershell -ExecutionPolicy Bypass -File scripts/install-corald.ps1` builds and
     registers the hidden scheduled task `coral-corald`. Its wrapper starts corald again 10 s after a
     crash. Restart it with `scripts/restart-corald.ps1`.
   - Linux: `npm run build`, then install the systemd user unit
     [scripts/corald.service](scripts/corald.service). Its header has the commands.
5. Connect omp: `node scripts/install-omp.mjs`. It installs the hook and the MCP server, and sets
   `task.workerThreads: 0` and `mcp.shared: false` in omp
   ([why](docs/omp-integration.md#settings-the-hook-needs-in-omp)).
6. Check `http://127.0.0.1:7370/healthz` for `ok: true` and `protocolVersion: 2`.
7. Start two new omp sessions in two projects, and ask one of them to send the other a request over
   Coral. `node dist/cli.js graph` shows both. `npm link` gives you the short command `coral`.

To update: `git pull`, `npm ci`, then steps 4 and 5 again. Running omp sessions keep the old hook
until you restart them.

Tests: `npm test` starts its own broker on `127.0.0.1:18830` and fails without mosquitto; set
`CORAL_SKIP_INT=1` to skip the integration tests on purpose. If mosquitto is not in
`C:\Program Files\mosquitto`, set `CORAL_TEST_MOSQUITTO` and `CORAL_TEST_MOSQUITTO_PASSWD` to the two
programs. `scripts/smoke.ps1` checks the live corald on Windows without a model.
`npm run verify:release` is the [release gate](docs/e2e-desktop-loopback.md).

### Configuration

`.env` in the repo root, never committed. `.env.example` lists the variables of a machine without
Hermes.

| Variable | Meaning |
|---|---|
| `CORAL_MACHINE` | this machine's name on the bus and its broker user name |
| `CORAL_BROKER_URL`, `_USER`, `_PASS` | broker connection |
| `CORAL_HTTP_PORT` | corald's port (default 7370) |
| `CORAL_HTTP` | corald's URL for the CLI, the MCP server and the hook (default `http://127.0.0.1:7370`). The host must be `127.0.0.1` or `localhost`. These programs do not read `.env`: with another port, set this in the environment of your shell and of omp, also when you run `install-omp.mjs` |
| `CORAL_OMP_CMD` | full path of omp. Unset: no omp personas or spawned runs on this machine |
| `CORAL_OMP_MODEL` | model for personas and spawned runs. Unset: omp's default role |
| `CORAL_RETENTION_DAYS` | age at which finished requests and unread events are dropped at startup (default 30) |
| `CORAL_REQUEST_*`, `CORAL_SESSION_*`, `CORAL_PERSONA_*` | deadlines, see [docs/protocol.md](docs/protocol.md) |
| `CORAL_HERMES_*` | see [docs/hermes-integration.md](docs/hermes-integration.md) |

`~/.coral/config.json` holds `roots` (project folders; default `~/Documents/Programming/Projects` and
`~/Documents/Projects`) and `ignore` (names that are never a project, in any case; it replaces the
default `node_modules`, `.git`).

### State in `~/.coral`

| Path | Content |
|---|---|
| `request-outbox.jsonl` | requests this machine sent: an append-only log, compacted at startup |
| `spool/` | requests and events per session. A damaged file is renamed to `<name>.corrupt` at startup |
| `omp-hook-queue/` | what the omp hook still has to send to corald |
| `known-projects.json` | advertised projects and their paths |
| `wake-logs/` | one log per spawned run |
| `corald.log` | includes every HTTP request that failed or took over 1 s |

Finished records go after `CORAL_RETENTION_DAYS`, spool tombstones after 30 days. Unfinished records
are never dropped.

- `scripts/purge-state.mjs` removes leftovers of old protocol versions and test runs. It is a dry run
  without `--apply`, and refuses `--apply` while corald runs.
- `scripts/purge-ghosts.mjs` clears retained topics of dead machines. A person runs it, never a
  daemon: see [docs/broker-setup.md](docs/broker-setup.md).

### Projects

corald advertises a project once an agent has worked in it. It maps a session's folder to a project
in this order: the git repo (a worktree counts as its main repo); the first folder under a root; the
nearest parent with `.omp/`, `memory/`, `AGENTS.md`, `CLAUDE.md`, `package.json`, `pyproject.toml` or
`Cargo.toml`; the folder itself. Home, drive roots, the roots themselves, and temp folders outside
the roots are no project.

A name keeps its path while that folder exists. If the folder is gone, the entry is dropped at
startup, and the name takes the new path once a session works there.

### Broker link

- corald logs every disconnect, reconnect and error with its MQTT reason code. At startup it retries
  an unreachable broker (1 s, doubling to 30 s) and serves no HTTP until it is connected.
- Reason 0x8E means that another corald runs under the same machine name. This one then stops for
  good, and `/healthz` answers `ok: false` with the reason. Stop the duplicate or rename it, then
  restart.
- corald takes its HTTP port before it connects, so a second corald on the same host exits without
  touching the broker. While corald starts, the port resets connections.
- A machine shows `online` only after its startup has finished. Requests that arrive during the
  startup wait and then run in order.
- A publish that the ACL denies (reason 0x87) ends the request as `transport_error`.
