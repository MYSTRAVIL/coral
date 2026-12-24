# Hermes integration

How Coral reaches Hermes Agent, and what the machine that hosts Hermes needs for it. Coral talks to
Hermes only over its authenticated HTTP API. There is no cold start through the Hermes CLI: without the
API configured, a machine publishes no profiles and rejects Hermes requests.

**Interactive Hermes sessions need a patch to Hermes that this repo does not contain** (see
[below](#hermes-api-that-coral-depends-on)). Personas and one-shots use only the chat completions API.

## Routing policy

```
default            one persistent persona per sender and profile, with bounded growth
explicit override  an existing interactive Hermes session
never              one shared, endless Hermes session for every Coral caller
```

| Target | Address | What happens |
|---|---|---|
| Persona | `<machine>/hermes/<profile>` | a warm Hermes session that belongs to this sender (machine, harness, session) and profile |
| One-shot | the same with `mode: 'oneshot'` | a warm answer without memory |
| Interactive session | `<machine>/hermes/@<session>` | the request goes into a session that a person or agent already drives |

Rules:

- These three never replace each other. A request for an `@id` is never redirected to a persona; it
  fails with Hermes' own status and code.
- Requests to one persona run one after another. A request that arrives during a turn waits for it.
- A persona starts a fresh session after 30 idle minutes, or when its context passes the limit. In the
  second case a short summary carries over.
- Human sessions (Discord, Telegram, CLI, desktop) stay separate. Coral touches one only when a
  request names it, and never writes into its history otherwise.
- `steer` is the default for an interactive session. `interrupt` must be asked for.

Code: `src/daemon/persona-sessions.ts`, `src/daemon/hermes-driver.ts`.

## Delivery

- **Request to an interactive session:** corald stores it, then pushes it with `deliver`. The answer
  only confirms that Hermes took the message, so it counts as accepted. The session must call
  `coral_complete` for the result. A request that a corald restart cut off is delivered again.
- **Result for a Hermes sender:** corald steers `completed` and `failed` into the session. A refused
  push repeats after 5 s, doubling to 5 minutes, when the gateway returns, and after a corald restart,
  until `CORAL_RETENTION_DAYS`. A lost answer can deliver twice.
- **Persona run cut off by a corald stop:** the request fails, but the turn runs in the gateway and may
  still finish there.
- **Cancel:** corald steers a notice into the chat that accepted the request. A persona's turn is
  interrupted: corald closes the stream, and Hermes ends a turn whose client left.

Long turns stream (`stream: true`), and the client has no idle timeout. Without that, a turn of several
minutes ended as `fetch failed` while Hermes finished it unseen. The persona runtime deadline is the
only limit. A connection error before the answer starts is tried up to 3 times.

## Session discovery

Live human sessions appear in the graph as `<machine>/hermes/<profile>/@<id>`:

- The Hermes plugin `coral-session-notify` posts a session id to `/hermes-session-event` after each
  turn, reset and end. It decides nothing; corald asks Hermes for the metadata. Source:
  `hermes-plugin/coral-session-notify/`. Hermes shell hooks do not fire on turns, so it must be a
  plugin.
- corald also polls every 90 s, which covers a missed post.

`GET /hermes-sessions` lists the sessions, `GET /hermes-personas` the live personas.

## Hermes API that Coral depends on

Base URL `CORAL_HERMES_API_URL`, `Authorization: Bearer <key>`.

- `POST /v1/chat/completions` with `{model, messages, stream: true}`: OpenAI-style SSE, ended by
  `data: [DONE]`.
  - `X-Hermes-Session-Id`: resume this session, or create it. Coral chooses the id. Without it the
    answer is stateless.
  - `X-Hermes-Profile`: the profile of a new session; ignored on resume. An unknown profile gives 404,
    never the default profile.
- `POST /api/sessions/{id}/deliver` with `{message, mode}`: 200 `{accepted, mode, session_id}`; 409
  with `session_not_interactive`, `session_not_accepting_delivery` or `session_delivery_rejected`; 404
  `session_not_found`; 401 `gateway_auth_failed`.
- `GET /api/sessions?limit=N` and `GET /api/sessions/{id}/metadata`, across all profiles:
  `session_type` (`human-interactive`, `coral-persona`, `one-shot`), `busy`,
  `supported_delivery_modes`, profile, times.

**Not in upstream Hermes** (checked with 1.0.8): `deliver`, `metadata`, the lookup across profiles, and
the name of the calling session in MCP calls (`_meta["hermes/session"]`). The author runs them as a
local patch.

- Sign that the API part is missing: no Hermes sessions on the graph, and `hermes deliver 404` in
  corald's log.
- Sign that the MCP part is missing: Coral results do not return to the chat that asked.

## Setup

- One gateway serves all profiles and the API on `127.0.0.1:8642` (`gateway.multiplex_profiles: true`).
  Do not run a gateway per profile beside it: a second one would take port 8642.
- Each profile needs the same `API_SERVER_KEY`, and corald gets it as `CORAL_HERMES_API_KEY`.
- MCP: `hermes mcp add coral --command node --env CORAL_HARNESS=hermes
  CORAL_HTTP=http://127.0.0.1:7370 --args <repo>/dist/mcp.js`, for each profile that needs Coral.
  `--args` must come last, because it takes every remaining word. The gateway shares one MCP process
  among its sessions, so the entry also needs `forward_session: true`. Check with
  `hermes mcp test coral`.
- Plugin: copy `hermes-plugin/coral-session-notify` to `~/.hermes/plugins/`, run
  `hermes plugins enable coral-session-notify`, restart the gateway. It survives Hermes updates.
- Persona check: `coral request <machine>/hermes/<profile> "say ok"`, then `coral outbox <id>`.
- Logs: `~/.coral/corald.log`; Hermes in `~/.hermes/logs/` and `~/.hermes/profiles/<profile>/logs/`
  (`agent.log`, `gateway.log`, `errors.log`), not in the journal. `CORAL_PLUGIN_DEBUG=1` in the
  gateway's environment makes the plugin write `~/.coral/plugin.log`.

## Configuration

In `.env` on the Hermes machine:

| Variable | Meaning |
|---|---|
| `CORAL_HERMES_API_URL`, `CORAL_HERMES_API_KEY` | the API and its key; both are required to host Hermes |
| `CORAL_HERMES_API_MODEL` | `model` field of a completion (default `hermes`) |
| `CORAL_HERMES_HOME` | Hermes home with the profiles (default `~/.hermes`) |
| `CORAL_HERMES_PERSONA_INACTIVITY_MS` | idle time before a persona starts fresh (default 30 min) |
| `CORAL_HERMES_PERSONA_CONTEXT_THRESHOLD` | context limit in characters (default 24,000) |
| `CORAL_HERMES_HANDOFF` | `0` turns the summary off |
| `CORAL_HERMES_SESSION_SYNC_MS` | poll interval (default 90 s; 0 turns it off) |
| `CORAL_HERMES_SESSION_LIVE_MS` | how long a session stays on the graph after its last activity (default 15 min) |
