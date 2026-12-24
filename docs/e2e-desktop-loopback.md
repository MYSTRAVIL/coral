# Interactive omp release gate

`npm run test:e2e` runs real omp sessions the way a user does. `npm run verify:release` runs the clean
build, the whole Vitest suite, and this gate. In omp's bash tool, start it with
`env -u NODE_OPTIONS -u BUN_OPTIONS`; otherwise node-pty fails with "terminal relay did not connect".

Every field the hook reads from omp needs an assertion here. A fixture test repeats our own idea of
omp: for two months most sessions had no title on the graph, and the unit test passed, because its
fixture had the same wrong assumption as the hook.

## How it runs

- Each session is omp's interactive TUI in a pseudo terminal (`scripts/lib/omp-terminal-relay.mjs`,
  node-pty). The harness types each prompt and presses Enter, because omp titles a session only from a
  typed first message.
- Titles, skills, rules and LSP stay on. Only extension discovery is off, so the installed hook cannot
  join the test bus. `-e` loads a fresh hook bundle from a folder without `node_modules`, which proves
  that the bundle loads like an installed one.
- The broker, corald, ports, state and session folders are temporary. The gate never touches your
  real broker or `~/.coral`. After a failure it keeps the temporary folder with transcripts and hook logs,
  and prints its path.

## What it proves

1. Responder A registers and starts a subagent. The subagent stays off the bus.
2. After its first turn A is `idle`, with the title that omp shows in the terminal.
3. Requester B sends request 1 and ends its turn. The request wakes A, and A shows `working` during
   that turn. The completion wakes B.
4. B sends request 2 once its title is on the graph. Request 2 carries that title and the result of
   request 1. Request 1 may have no title, because it can leave before omp has named B. Each request
   was one omp job, and omp delivered each result once.
5. Both records are `completed`, with `acceptedAt` and `completedAt`. A's session file names each
   request in a `coral.delivery` message.
6. A second terminal resumes A's file. omp gives the copy a new id; the copy joins under it, and A stays
   on the graph.
7. The copy rewinds with `/branch`. It keeps its id, its hook gets `session_before_tree` and
   `session_tree`, and its next turn carries the brief again.
8. B runs `/clear` with a request open that the harness accepted as a worker. Its hook gets
   `session_clear`, B stays on the graph under the same id, and the request lives on with a new job.
9. `/jobs kill` cancels that request, and the worker is told. Then B's model cancels another request
   the way the answer of `coral_request` describes.
10. B accepts request 3 and holds it. `/compact` drops its delivery, the hook gets `session_compact`, and
    B's next turn has the request again and completes it.
11. B runs `/new` with a request open. It moves to the new id, and the new conversation gets the result.
12. A headless run (`omp -p`) ends its turn with a request open. It stays, and answers with the result.
13. No other session id appears on the graph, and each session leaves it after `/exit`.
14. Every reply in the three session files came from the gate's model. omp's `retry.fallbackChains`
    could otherwise move a run to another model without a visible error.

## Model

The gate has no default model. Set `CORAL_E2E_MODEL` in the environment or in `.env`; a small, cheap
model is enough. Titles come from this model first, then from the user's own title model. When both
give none, the gate types another message, and omp tries again.

| Variable | Purpose |
|---|---|
| `CORAL_E2E_MODEL` | required: the omp model of every session, such as `provider/model:low` |
| `CORAL_E2E_OMP_CMD`, `CORAL_E2E_MOSQUITTO` | path of omp and of mosquitto |
| `CORAL_E2E_TIMEOUT_MS` | overall limit: default 15 minutes, at least 5 |
| `CORAL_E2E_VISIBLE` | `1` shows each session in its own Windows Terminal window |
