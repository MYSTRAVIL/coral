// Release gate: real interactive omp sessions on an isolated Coral bus, driven like a user.
// Each session runs omp's TUI in a pseudo terminal, and the harness types prompts into it.
// Every assertion compares Coral's view with what omp itself shows or writes, never with a
// fixture: the graph title must equal the terminal title omp sets for the user.
import { spawn, spawnSync } from 'node:child_process';
import { randomBytes } from 'node:crypto';
import { createServer, connect } from 'node:net';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { parseEnvFile } from '../dist/config.js';
import { bundleOmpHook } from './bundle-omp-hook.mjs';
import { openOmpTerminal, titleFromTerminal } from './lib/omp-terminal.mjs';

const HOST = '127.0.0.1';
const MODEL = e2eModel();
// The selector without its thinking level: the provider/model omp records on each reply.
const MODEL_ID = MODEL.replace(/:(?:off|minimal|low|medium|high|xhigh|max)$/, '');
const TIMEOUT_MS = Number(process.env.CORAL_E2E_TIMEOUT_MS ?? 900_000);
const VISIBLE = process.env.CORAL_E2E_VISIBLE === '1';
const TAIL_LIMIT = 8 * 1024;
// How long after omp writes a session's title the hook may still be posting it to corald.
const TITLE_POST_MS = 10_000;
const here = dirname(fileURLToPath(import.meta.url));
const repoRoot = resolve(here, '..');
const tempRoot = mkdtempSync(join(tmpdir(), 'coral-omp-terminal-e2e-'));
// What install-omp.mjs installs: the hook bundle, loaded from a directory with no node_modules.
const hookPath = join(tempRoot, 'coral-omp-hook.ts');
const stateDir = join(tempRoot, 'state');
const machine = `e2e-${process.pid}-${Date.now().toString(36)}`;
const requestOneBody = 'CORAL_E2E_REQUEST_ONE';
const completionOne = `CORAL_E2E_COMPLETION_ONE_${randomBytes(12).toString('hex')}`;
const completionTwo = `CORAL_E2E_COMPLETION_TWO_${randomBytes(12).toString('hex')}`;
const completionThree = `CORAL_E2E_COMPLETION_THREE_${randomBytes(12).toString('hex')}`;
// Request 2's body is request 1's result, which proves the requester received that completion.
const requestTwoBody = completionOne;

let broker;
let brokerOutput = '';
let daemon;
let stopping = false;
const sessions = [];
const seenSessions = new Set();

// Only this one value comes from .env: the rest names the real broker, which the gate must not reach.
function e2eModel() {
  const envFile = join(resolve(dirname(fileURLToPath(import.meta.url)), '..'), '.env');
  const model = process.env.CORAL_E2E_MODEL
    || (existsSync(envFile) && parseEnvFile(readFileSync(envFile, 'utf8')).CORAL_E2E_MODEL);
  if (!model) throw new Error('Set CORAL_E2E_MODEL (environment or .env) to an omp model, such as provider/model:low');
  return model;
}

function delay(ms) {
  return new Promise(resolveDelay => setTimeout(resolveDelay, ms));
}

async function freePort() {
  const server = createServer();
  await new Promise((resolveListen, reject) => {
    server.once('error', reject);
    server.listen(0, HOST, resolveListen);
  });
  const address = server.address();
  if (!address || typeof address === 'string') throw new Error('could not allocate a local port');
  await new Promise((resolveClose, reject) => server.close(error => error ? reject(error) : resolveClose()));
  return address.port;
}

function portOpen(port) {
  return new Promise(resolveOpen => {
    const socket = connect({ host: HOST, port });
    const finish = open => {
      socket.destroy();
      resolveOpen(open);
    };
    socket.setTimeout(500);
    socket.once('connect', () => finish(true));
    socket.once('timeout', () => finish(false));
    socket.once('error', () => finish(false));
  });
}

class FatalWaitError extends Error {}

async function waitFor(check, label, timeoutMs) {
  const deadline = Date.now() + timeoutMs;
  let lastError;
  while (Date.now() < deadline) {
    if (stopping) throw new Error(`aborted while waiting for ${label}`);
    try {
      const value = await check();
      if (value) return value;
    } catch (error) {
      if (error instanceof FatalWaitError) throw error;
      lastError = error;
    }
    await delay(500);
  }
  const detail = lastError instanceof Error ? `: ${lastError.message}` : '';
  throw new Error(`timed out waiting for ${label}${detail}`);
}

function findExecutable(envName, candidates, fallback) {
  const configured = process.env[envName];
  if (configured) return configured;
  return candidates.find(candidate => candidate && existsSync(candidate)) ?? fallback;
}

function readText(path) {
  try {
    return readFileSync(path, 'utf8');
  } catch {
    return '';
  }
}

async function fetchJson(path, body) {
  const response = await fetch(`http://${HOST}:${daemon.port}${path}`, body && {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });
  if (!response.ok) throw new Error(`${path} returned HTTP ${response.status}`);
  return response.json();
}

// A session that the harness plays over corald's HTTP API, so it decides when a request is accepted
// and completed.
function playWorker(session) {
  const inbox = async () => (await fetchJson(`/inbox?harness=omp&session=${session}`)).items.map(item => item.envelope);
  return {
    register: () => fetchJson('/register', { harness: 'omp', session, project: 'coral' }),
    address: `${machine}/coral/omp/@${session}`,
    inbox,
    // Waits for the request with this body, accepts it and returns its id.
    async accept(body) {
      const requestId = await waitFor(async () => (await inbox())
        .find(envelope => envelope.kind === 'request' && envelope.body.trim() === body)?.requestId, `request ${body} to reach the worker`, 240_000);
      await fetchJson('/accept', { harness: 'omp', session, requestId });
      return requestId;
    },
    complete: (requestId, body) => fetchJson('/complete', { harness: 'omp', session, requestId, body }),
  };
}

async function outboxRecord(requestId) {
  return (await fetchJson(`/outbox?requestId=${requestId}`)).requests[0];
}

// The omp jobs the hook started for a request, oldest first.
function jobsOf(session, requestId) {
  return [...readText(session.debugPath).matchAll(/ job (\S+): request (\S+)/g)]
    .filter(match => match[2] === requestId)
    .map(match => match[1]);
}

// The results of background jobs that omp delivered into a conversation, as the model reads them.
// (The record's `details` also hold each job's intent, which is the text of the request.)
function jobResults(sessionFile) {
  return readText(sessionFile).split(/\r?\n/).flatMap(line => {
    try {
      const record = JSON.parse(line);
      return record.type === 'custom_message' && record.customType === 'async-result' ? [record.content] : [];
    } catch {
      return []; // omp may be mid-write on the last line.
    }
  });
}

// omp aborts a conversation's jobs when it ends, as it does for a cancel. The request must live on
// with a new job, also after the time in which the hook takes an abort for a cancel.
async function expectSurvival(session, requestId, cause) {
  await waitFor(() => jobsOf(session, requestId).length === 2, `a new job for the request after ${cause}`, 60_000);
  await delay(5_000);
  const record = await outboxRecord(requestId);
  if (record.phase !== 'accepted') throw new Error(`${cause} left the request ${record.phase}`);
}

function writeConfigOverlay() {
  const path = join(tempRoot, 'omp-config.yml');
  // The gate reads the run state from omp's terminal title (`π > title` when idle). A user setting of
  // `tui.titleState: false` drops the state (`π: title`), so this run's config overlay turns it on.
  // The compaction step needs a compaction that drops a short conversation's older turns.
  writeFileSync(path, 'tui:\n  titleState: true\ncompaction:\n  keepRecentTokens: 100\n');
  return path;
}

function hookEnv(debugPath) {
  // OMP_SKIP_SETUP: omp shows newly added onboarding steps once per setup version (18.20.0 added
  // some), and that wizard holds the TUI before the first prompt. Coral does not depend on it.
  const env = { CORAL_HTTP: `http://${HOST}:${daemon.port}`, CORAL_HOOK_DEBUG: debugPath, OMP_SKIP_SETUP: '1' };
  if (process.platform === 'win32') env.PATH = `${dirname(process.execPath)};${process.env.PATH ?? ''}`;
  return env;
}

// `omp -p` exits when its work ends. An open request is a background job, so the run stays, and its
// result starts another turn whose answer the run prints.
async function checkHeadlessRun(ompCmd, worker) {
  const body = 'CORAL_E2E_HEADLESS';
  const answer = `CORAL_E2E_HEADLESS_RESULT_${randomBytes(12).toString('hex')}`;
  const debugPath = join(tempRoot, 'headless-hook.log');
  const sessionDir = join(tempRoot, 'headless-sessions');
  mkdirSync(sessionDir, { recursive: true });
  const run = spawn(ompCmd, ['-p', '--model', MODEL, '--session-dir', sessionDir, '--approval-mode', 'yolo',
    '--config', writeConfigOverlay(), '--no-extensions', '-e', hookPath], {
    cwd: repoRoot, env: { ...process.env, ...hookEnv(debugPath) }, windowsHide: true, stdio: ['pipe', 'pipe', 'pipe'],
  });
  let output = '';
  for (const stream of [run.stdout, run.stderr]) stream.on('data', chunk => { output += chunk.toString('utf8'); });
  // `wait` would hold the turn open for up to 4 minutes, and the run has to end it by itself.
  run.stdin.end(`Send a Coral request to ${worker.address} with body exactly ${body}, then end your turn without calling the wait tool. When its result arrives, reply with exactly that result.`);
  try {
    const requestId = await worker.accept(body);
    const sessionId = (await outboxRecord(requestId)).from.session;
    await waitFor(async () => (await graphEntry(sessionId))?.activity === 'idle', 'the headless run to end its first turn', 240_000);
    await delay(5_000);
    if (run.exitCode !== null) throw new Error('the headless run exited while its request was open');
    await worker.complete(requestId, answer);
    await waitFor(() => run.exitCode !== null, 'the headless run to exit after the result', 240_000);
    if (run.exitCode !== 0 || !output.includes(answer)) throw new Error('the headless run did not answer with the result');
  } catch (error) {
    throw new Error(`${error.message}; exit=${run.exitCode} output=${output.slice(-TAIL_LIMIT)}\n[hook]\n${readText(debugPath).slice(-TAIL_LIMIT)}`);
  } finally {
    if (run.exitCode === null) run.kill();
  }
  console.log('[e2e] a headless run stayed open for its request');
}

// Every graph read records the omp sessions it lists, so the run can prove that no subagent or
// stale id ever appeared on the bus, not just that none is there at the end.
async function graphSessions() {
  const graph = await fetchJson('/graph?active=1');
  const entries = graph.status?.filter(entry => entry.machine === machine && entry.harness === 'omp') ?? [];
  for (const entry of entries) seenSessions.add(entry.session);
  return entries;
}

async function graphEntry(sessionId) {
  return (await graphSessions()).find(entry => entry.session === sessionId);
}

function sessionFiles(sessionDir) {
  return readdirSync(sessionDir)
    .filter(name => name.endsWith('.jsonl'))
    .map(name => join(sessionDir, name))
    .sort((a, b) => statSync(a).mtimeMs - statSync(b).mtimeMs);
}

function assistantMessages(sessionFile) {
  const messages = [];
  for (const line of readText(sessionFile).split(/\r?\n/)) {
    try {
      const record = JSON.parse(line);
      if (record.type === 'message' && record.message?.role === 'assistant') messages.push(record.message);
    } catch {
      // omp may be mid-write on the last line.
    }
  }
  return messages;
}

function assistantTexts(sessionFile) {
  return assistantMessages(sessionFile).flatMap(message => (message.content ?? [])
    .filter(block => block.type === 'text' && typeof block.text === 'string')
    .map(block => block.text));
}

// The `coral.delivery` messages the hook added, as omp records them: the hook later reads their
// `content` (the brief) and `details.items` (the requests) back from the session's branch.
function coralDeliveries(sessionFile) {
  const deliveries = [];
  for (const line of readText(sessionFile).split(/\r?\n/)) {
    try {
      const record = JSON.parse(line);
      if (record.type === 'custom_message' && record.customType === 'coral.delivery') deliveries.push(record);
    } catch {
      // omp may be mid-write on the last line.
    }
  }
  return deliveries;
}

// omp names a session during its first reply and records that as the session's first
// `title_change`. (The `title` record omp 18.20 writes at the top of the file holds the latest
// title, not when it appeared.)
function firstTitleChange(sessionFile) {
  for (const line of readText(sessionFile).split(/\r?\n/)) {
    try {
      const record = JSON.parse(line);
      if (record.type === 'title_change' && typeof record.title === 'string' && record.title && typeof record.timestamp === 'string') {
        return { title: record.title, at: record.timestamp };
      }
    } catch {
      // omp may be mid-write on the last line.
    }
  }
  return undefined;
}

async function openSession(name, ompCmd, sessionDir, extraArgs = [], ready = /register -> ok/) {
  mkdirSync(sessionDir, { recursive: true });
  const configOverlay = writeConfigOverlay();
  const debugPath = join(tempRoot, `${name}-hook.log`);
  const env = hookEnv(debugPath);
  const terminal = await openOmpTerminal({
    name,
    command: ompCmd,
    // The user's normal omp setup: titles, skills, rules and LSP stay on. Only extension discovery
    // is off, so the installed Coral hook cannot join the test bus beside the one under test.
    args: ['--model', MODEL, '--session-dir', sessionDir, '--approval-mode', 'yolo', '--config', configOverlay, '--no-extensions', '-e', hookPath, ...extraArgs],
    cwd: repoRoot,
    env,
    visible: VISIBLE,
    tempRoot,
  });
  const session = { name, terminal, debugPath, sessionDir };
  sessions.push(session);
  await waitFor(() => {
    if (terminal.closed) throw new FatalWaitError(`${name} terminal closed before the hook registered`);
    return ready.test(readText(debugPath));
  }, `${name} hook registration`, 180_000);
  return session;
}

// A user sees the session's title in the terminal tab; other agents see it on the graph.
// Both must show the same title once the first turn ends and the session is idle.
// omp gives up on a title when its model does not answer in 15 s (seen on 2026-12-23 with a busy gateway)
// and tries again with the next typed message, so an idle session without one gets another message.
async function waitForTitledIdle(session, sessionId) {
  let untitledSince;
  const entry = await waitFor(async () => {
    const current = await graphEntry(sessionId);
    const shown = titleFromTerminal(session.terminal.terminalTitle());
    if (current?.activity !== 'idle' || current.title || !shown?.idle) {
      untitledSince = undefined;
    } else if (Date.now() - (untitledSince ??= Date.now()) > 30_000) {
      untitledSince = undefined;
      console.log(`[e2e] ${session.name} is still untitled; sending another message`);
      await session.terminal.type('In one sentence, explain what this Coral release test checks between the two agents. Use no tools.');
    }
    return current?.activity === 'idle' && current.title && shown?.idle && shown.title === current.title ? current : undefined;
  }, `${session.name} titled and idle on both the graph and the terminal`, 240_000).catch(async error => {
    const current = await graphEntry(sessionId).catch(() => undefined);
    throw new Error(`${error.message}; graph=${JSON.stringify(current)} terminal=${JSON.stringify(session.terminal.terminalTitle())}`);
  });
  console.log(`[e2e] ${session.name} title: ${JSON.stringify(entry.title)}`);
  return entry;
}

async function exitSession(session, sessionId) {
  await session.terminal.type('/exit');
  await waitFor(() => session.terminal.closed, `${session.name} to exit after /exit`, 60_000);
  await waitFor(async () => !(await graphEntry(sessionId)), `${session.name} deregistered after /exit`, 30_000);
}

function formatDiagnostics(session) {
  return [
    `--- ${session.name} (terminal ${session.terminal.closed ? 'closed' : 'open'}, title=${JSON.stringify(session.terminal.terminalTitle())}) ---`,
    `[screen]\n${session.terminal.screenText().slice(-TAIL_LIMIT)}`,
    `[hook]\n${readText(session.debugPath).slice(-TAIL_LIMIT)}`,
  ].join('\n');
}

async function run() {
  if (!Number.isFinite(TIMEOUT_MS) || TIMEOUT_MS < 300_000) {
    throw new Error('CORAL_E2E_TIMEOUT_MS must be at least 300000');
  }
  bundleOmpHook(hookPath);

  const ompCmd = findExecutable(
    'CORAL_E2E_OMP_CMD',
    process.platform === 'win32'
      ? [join(process.env.LOCALAPPDATA ?? '', 'omp', 'omp.exe')]
      : ['/usr/local/bin/omp', '/usr/bin/omp'],
    process.platform === 'win32' ? 'omp.exe' : 'omp',
  );
  const mosquitto = findExecutable(
    'CORAL_E2E_MOSQUITTO',
    process.platform === 'win32'
      ? ['C:\\Program Files\\mosquitto\\mosquitto.exe', 'C:\\Program Files (x86)\\mosquitto\\mosquitto.exe']
      : ['/usr/sbin/mosquitto', '/usr/local/sbin/mosquitto', '/usr/bin/mosquitto'],
    process.platform === 'win32' ? 'mosquitto.exe' : 'mosquitto',
  );

  console.log(`[e2e] model: ${MODEL}`);
  console.log(`[e2e] omp: ${ompCmd}${VISIBLE ? ' (visible terminals)' : ''}`);

  const brokerPort = await freePort();
  const brokerConfig = join(tempRoot, 'mosquitto.conf');
  writeFileSync(brokerConfig, `listener ${brokerPort} ${HOST}\nallow_anonymous true\npersistence false\n`, 'utf8');
  broker = spawn(mosquitto, ['-c', brokerConfig], { windowsHide: true, stdio: ['ignore', 'pipe', 'pipe'] });
  for (const stream of [broker.stdout, broker.stderr]) {
    stream.on('data', chunk => { brokerOutput = (brokerOutput + chunk.toString('utf8')).slice(-TAIL_LIMIT); });
  }
  broker.once('error', () => { /* readiness timeout reports captured diagnostics */ });
  await waitFor(() => portOpen(brokerPort), 'ephemeral Mosquitto', 15_000);

  const { loadConfig } = await import('../dist/config.js');
  const { startCorald } = await import('../dist/daemon/corald.js');
  const previousMachine = process.env.CORAL_MACHINE;
  process.env.CORAL_MACHINE = machine;
  let base;
  try {
    base = loadConfig();
  } finally {
    if (previousMachine === undefined) delete process.env.CORAL_MACHINE;
    else process.env.CORAL_MACHINE = previousMachine;
  }
  daemon = await startCorald({
    ...base,
    machine,
    brokerUrl: `mqtt://${HOST}:${brokerPort}`,
    brokerUser: '',
    brokerPass: '',
    httpPort: 0,
    roots: [],
    ignore: [],
    stateDir,
    hermesHome: join(tempRoot, 'hermes'),
    hermesApiUrl: undefined,
    hermesApiKey: undefined,
    hermesSessionSyncMs: 0,
    ompCmd: undefined,
    requestReceiptTimeoutMs: 30_000,
    requestAcceptanceTimeoutMs: 180_000,
    sessionRequestCompletionTimeoutMs: TIMEOUT_MS,
  }, 0);
  daemon.setProjectResolver(name => name === 'coral' ? repoRoot : undefined);
  const activityLog = [];
  daemon.registry.on('change', (kind, entry) => {
    if (kind === 'status') activityLog.push({ session: entry.session, activity: entry.activity, at: Date.now() });
  });

  // Responder A: its first turn spawns a subagent, which must stay off the bus. Requests then
  // arrive while A is idle, so each one exercises the wake path a real idle session takes.
  const responderDir = join(tempRoot, 'responder-sessions');
  const responder = await openSession('responder', ompCmd, responderDir);
  const responderId = (await waitFor(async () => (await graphSessions())[0], 'responder on the graph', 30_000)).session;
  await responder.terminal.type([
    'You are responder A in a Coral release test that checks two agents can exchange requests.',
    'First use the task tool exactly once to run one subagent that answers what 2+2 is.',
    'Then reply READY and end your turn.',
    'Coral requests will arrive later and wake you, so never wait, sleep, or poll for them.',
    `When a request body is exactly ${requestOneBody}, complete it with the coral_complete tool, its delivered requestId and body exactly ${completionOne}.`,
    `When a request body is exactly ${requestTwoBody}, complete it the same way with body exactly ${completionTwo}.`,
    'End your turn after each completion.',
  ].join(' '));
  const responderEntry = await waitForTitledIdle(responder, responderId);
  if (!/session_start: skip subagent/.test(readText(responder.debugPath))) {
    throw new Error('responder never started a subagent session, so subagent gating went unexercised');
  }
  const responderAddress = `${machine}/${responderEntry.project}/omp/@${responderId}`;
  console.log(`[e2e] responder ready: ${responderAddress}`);

  // Requester B ends its turn after each request; completion events must wake it.
  const requester = await openSession('requester', ompCmd, join(tempRoot, 'requester-sessions'));
  const requesterId = (await waitFor(async () =>
    (await graphSessions()).find(entry => entry.session !== responderId), 'requester on the graph', 30_000)).session;
  await requester.terminal.type([
    'You are requester B in a Coral release test that checks two agents can exchange requests.',
    `Send a Coral request to ${responderAddress} with body exactly ${requestOneBody}, then end your turn.`,
    'Its completion arrives automatically and wakes you, so never wait, sleep, or poll.',
    'When the request 1 completion arrives, reply with the request 1 completion body and end your turn.',
    'I will tell you when to send request 2.',
  ].join(' '));
  // Request 1 goes out during B's first turn, often before omp has named B. Request 2 waits until
  // the graph shows B's title, so it must carry that title in `from`. Sent back to back, a fast model
  // finishes both requests before the title model answers (qwen4-obliterated did in 5 s).
  const requesterFile = await waitFor(() => sessionFiles(requester.sessionDir)[0], 'the requester session file', 240_000);
  await waitFor(() => assistantTexts(requesterFile).some(text => text.includes(completionOne)),
    'requester to report the request 1 completion', 240_000);
  await waitForTitledIdle(requester, requesterId);
  await requester.terminal.type([
    'Now send request 2 to the same address with body exactly the request 1 completion body, then end your turn.',
    'When the request 2 completion arrives, reply with the request 2 completion body.',
  ].join(' '));

  const records = await waitFor(async () => {
    const outbox = await fetchJson('/outbox');
    const sent = outbox.requests?.filter(record => record.from?.machine === machine && record.from?.session === requesterId) ?? [];
    return sent.length === 2 && sent.every(record => record.phase === 'completed') ? sent : undefined;
  }, 'two completed request records', TIMEOUT_MS - 120_000);
  const first = records.find(record => record.body === requestOneBody);
  const second = records.find(record => record !== first);
  if (!first) throw new Error(`request 1 body was not ${requestOneBody}: ${JSON.stringify(records.map(record => record.body))}`);
  if (first.from.session !== requesterId || first.to.session !== responderId) {
    throw new Error(`requests did not cross the two sessions: ${first.from.session} -> ${first.to.session}`);
  }
  if (!first.acceptedAt || !first.completedAt || !second.acceptedAt || !second.completedAt) {
    throw new Error('both request records must have separate acceptedAt and completedAt timestamps');
  }
  // Each request reached the responder while it was idle. omp starts such a turn without
  // before_agent_start, and the graph must still show the responder at work until it completes.
  for (const record of [first, second]) {
    const during = activityLog.filter(entry => entry.session === responderId
      && entry.at >= Date.parse(record.createdAt) && entry.at <= Date.parse(record.completedAt) + 1_000);
    if (!during.some(entry => entry.activity === 'working')) {
      throw new Error(`the responder never showed as working while it handled request ${record.requestId}: ${JSON.stringify(during)}`);
    }
  }
  if (first.result !== completionOne) throw new Error(`unexpected request 1 result: ${JSON.stringify(first.result)}`);
  if (second.body.trim() !== requestTwoBody) throw new Error(`request 2 did not carry request 1's completion: ${JSON.stringify(second.body)}`);
  if (second.result !== completionTwo) throw new Error(`unexpected request 2 result: ${JSON.stringify(second.result)}`);
  // A request the model sends before omp has named the requester carries no title, and so may one
  // sent in the moment after, before the hook has posted the new title to corald (TITLE_POST_MS).
  // Every later request carries exactly the title omp wrote.
  const named = await waitFor(() => firstTitleChange(requesterFile), 'omp to record the requester title', 30_000);
  const sinceTitleMs = Date.parse(first.createdAt) - Date.parse(named.at);
  const allowed = sinceTitleMs <= 0 ? [undefined] : sinceTitleMs <= TITLE_POST_MS ? [undefined, named.title] : [named.title];
  if (!allowed.includes(first.from.title)) {
    throw new Error(`request 1 created at ${first.createdAt} carried title ${JSON.stringify(first.from.title)}, `
      + `expected ${allowed.map(title => (title === undefined ? 'no title' : JSON.stringify(title))).join(' or ')}: omp named the requester `
      + `${JSON.stringify(named.title)} at ${named.at}`);
  }
  if (second.from.title !== named.title) {
    throw new Error(`request 2 carried title ${JSON.stringify(second.from.title)}, expected the requester's title `
      + `${JSON.stringify(named.title)}, which the graph showed before request 2 was sent`);
  }

  await waitFor(() => assistantTexts(requesterFile).some(text => text.includes(completionTwo)),
    'requester to report the request 2 completion', 240_000);
  // Each request was an omp job, and omp delivered its result. The hook delivered no event itself.
  for (const [record, completion] of [[first, completionOne], [second, completionTwo]]) {
    if (jobsOf(requester, record.requestId).length !== 1) throw new Error(`request ${record.requestId} did not run as one omp job`);
    if (jobResults(requesterFile).filter(text => text.includes(completion)).length !== 1) {
      throw new Error(`omp did not deliver the result of request ${record.requestId} as one job result`);
    }
  }
  const events = coralDeliveries(requesterFile).flatMap(delivery => delivery.details?.items ?? []).filter(item => item.kind === 'event');
  if (events.length) throw new Error(`the hook delivered events beside the jobs: ${JSON.stringify(events)}`);
  await waitForTitledIdle(requester, requesterId);
  await waitForTitledIdle(responder, responderId);

  // Resuming a live session from a second terminal must leave A's entry alone. omp 19.4.3 moves the
  // copy to a new id as it opens (header `continuationOf`), so its hook joins under that id at once.
  // omp 19.0 started the copy under A's id, which A's live process holds, so the hook stood by
  // (`register -> held`) until omp moved it without an extension event. Either way the copy must
  // join under a new id with A's title, and A, still running, must stay on the graph.
  const [responderFile] = sessionFiles(responderDir);
  // After a rewind the hook tells the requests a conversation still holds by their delivery's
  // `details.items`, so omp must record each delivered request there.
  for (const record of records) {
    const delivered = coralDeliveries(responderFile).some(delivery =>
      delivery.details?.items?.some(item => item.kind === 'request' && item.requestId === record.requestId));
    if (!delivered) throw new Error(`responder A's session file records no coral.delivery item for request ${record.requestId}`);
  }
  const resumed = await openSession('resumed', ompCmd, responderDir, ['--resume', responderFile], /register -> (?:held|ok)/);
  if ((await graphEntry(responderId))?.title !== responderEntry.title) {
    throw new Error('the resumed copy replaced responder A on the graph before it moved');
  }
  await resumed.terminal.type('In one sentence, summarize what responder A did in this session.');
  const resumedEntry = await waitFor(async () =>
    (await graphSessions()).find(entry => entry.session !== responderId && entry.session !== requesterId),
  'resumed session to join under its moved id', 240_000);
  if (resumedEntry.title !== responderEntry.title) {
    throw new Error(`moved session title ${JSON.stringify(resumedEntry.title)} differs from ${JSON.stringify(responderEntry.title)}`);
  }
  // The copy joins as it opens, so it shows idle before its turn starts: its brief, which the turn
  // start adds, marks the turn.
  const resumedFile = sessionFiles(responderDir).find(file => file.includes(resumedEntry.session));
  if (!resumedFile) throw new Error(`no session file for the resumed copy ${resumedEntry.session}`);
  const briefs = () => coralDeliveries(resumedFile)
    .filter(delivery => typeof delivery.content === 'string' && delivery.content.includes(`@${resumedEntry.session}`)).length;
  const resumedIdle = async () => (await graphEntry(resumedEntry.session))?.activity === 'idle'
    && titleFromTerminal(resumed.terminal.terminalTitle())?.idle;
  await waitFor(() => briefs() === 1, "the resumed copy's first turn to carry its brief", 240_000);
  await waitFor(resumedIdle, 'resumed session idle', 240_000);
  if (!(await graphEntry(responderId))) throw new Error('responder A left the graph when a second terminal resumed its session');

  // omp 19.4.9 rewinds in place: /branch (the picker behind Esc Esc) moves the leaf back, keeps the
  // session id, and tells the hook with session_tree. A rewind past the copy's only prompt drops the
  // brief its first turn carried, and the copy's next turn must carry it again.
  await resumed.terminal.type('/branch');
  await waitFor(() => resumed.terminal.screenText().includes('pick the point to continue from'), 'the /branch rewind picker', 30_000);
  // The picker opens on the last entry; Left steps to the last user turn, and Enter rewinds past it.
  await resumed.terminal.press('\x1b[D');
  await resumed.terminal.press('\r');
  await waitFor(() => readText(resumed.debugPath).includes(`session_tree: session=${resumedEntry.session}`),
    'resumed hook to receive session_tree', 30_000);
  // The hook takes a job abort for a rewind once omp announces it.
  if (!readText(resumed.debugPath).includes('session_before_tree: ')) throw new Error('the hook got no session_before_tree');
  // The rewound prompt is back in the editor; send it again.
  await resumed.terminal.press('\r');
  await waitFor(() => briefs() === 2, 'the brief back in the rewound conversation', 240_000);
  await waitFor(resumedIdle, 'resumed session idle after the rewind', 240_000);

  // omp's retry.fallbackChains moves a failing route to another model without a visible error: on
  // 2026-12-15 the gateway had dropped the gate's Qwen model, and a default run went on with Sonnet.
  // Every reply in the three sessions must come from the model under test.
  for (const [name, file] of [['responder', responderFile], ['requester', requesterFile], ['resumed', resumedFile]]) {
    const models = new Set(assistantMessages(file).map(message => `${message.provider}/${message.model}`));
    if (models.size !== 1 || !models.has(MODEL_ID)) {
      throw new Error(`${name} replies came from ${[...models].join(', ') || 'no model'}, expected only ${MODEL_ID}`);
    }
  }
  console.log(`[e2e] every reply came from ${MODEL_ID}`);

  const expected = new Set([responderId, requesterId, resumedEntry.session]);
  const strays = [...seenSessions].filter(id => !expected.has(id));
  if (strays.length) throw new Error(`unexpected omp sessions appeared on the graph: ${strays.join(', ')}`);

  // An open request of the requester has to survive the /clear below, which aborts its job.
  const worker = playWorker('e2e-worker');
  await worker.register();
  const held1 = 'CORAL_E2E_HOLD_ONE';
  const requesterRests = async () => (await graphEntry(requesterId))?.activity === 'idle';
  await requester.terminal.type(`Send a Coral request to ${worker.address} with body exactly ${held1}, then end your turn.`);
  const openRequest = await worker.accept(held1);
  await waitFor(requesterRests, 'requester idle with an open request', 240_000);

  // /clear empties the conversation but keeps the session id, and omp tells the hook with
  // session_clear. The requester accepted no request, so the hook only re-arms the brief.
  await requester.terminal.type('/clear');
  await waitFor(() => readText(requesterFile).includes('"type":"reset_boundary"'), 'omp to record the requester /clear', 30_000);
  await waitFor(() => readText(requester.debugPath).includes(`session_clear: session=${requesterId}`),
    'requester hook to receive session_clear', 30_000);
  if (!(await graphEntry(requesterId))) throw new Error('the requester left the graph after /clear');
  await expectSurvival(requester, openRequest, '/clear');

  // The user cancels the job; the worker, which has accepted the request, is told to stop.
  await requester.terminal.type(`/jobs kill ${jobsOf(requester, openRequest).at(-1)}`);
  await waitFor(async () => (await outboxRecord(openRequest)).phase === 'cancelled', 'the request to be cancelled after /jobs kill', 60_000);
  await waitFor(async () => (await worker.inbox()).some(envelope => envelope.eventType === 'cancelled' && envelope.requestId === openRequest),
    'the worker to hear of the cancel', 30_000);

  // The agent cancels a job the way coral_request's answer describes.
  const held2 = 'CORAL_E2E_HOLD_TWO';
  await requester.terminal.type(`Send a Coral request to ${worker.address} with body exactly ${held2}. Then cancel that request in the way its answer describes, and end your turn.`);
  await waitFor(async () => (await fetchJson('/outbox')).requests
    .some(record => record.body.trim() === held2 && record.phase === 'cancelled'), 'the agent to cancel its request', 240_000);
  await waitFor(requesterRests, 'requester idle after its cancel', 240_000);

  // A compaction can drop the delivery that names an accepted request, and its summary rarely
  // repeats the id. The next turn must carry the request again, or the model cannot complete it.
  const held = await fetch(`http://${HOST}:${daemon.port}/request`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({
      to: `${machine}/${resumedEntry.project}/omp/@${requesterId}`,
      body: `Do not complete this request yet and send no Coral request about it: write only OK in your own conversation. When the user says GO, complete it with body exactly ${completionThree}.`,
      from: { harness: 'omp', session: 'e2e-harness' },
    }),
  }).then(response => response.json());
  const heldRecord = () => outboxRecord(held.requestId);
  const requesterIdle = async () => (await graphEntry(requesterId))?.activity === 'idle'
    && titleFromTerminal(requester.terminal.terminalTitle())?.idle;
  const requesterDeliveries = () => coralDeliveries(requesterFile)
    .filter(delivery => delivery.details?.items?.some(item => item.kind === 'request' && item.requestId === held.requestId)).length;
  await waitFor(async () => (await heldRecord())?.phase === 'accepted' && requesterDeliveries() === 1, 'the requester to accept request 3', 120_000);
  await waitFor(requesterIdle, 'requester idle after request 3', 240_000);
  const replies = assistantMessages(requesterFile).length;
  await requester.terminal.type('Unrelated: explain in about 200 words how a B-tree splits a node.');
  await waitFor(() => assistantMessages(requesterFile).length > replies, 'the filler reply', 240_000);
  await waitFor(requesterIdle, 'requester idle after the filler reply', 240_000);
  await requester.terminal.type('/compact');
  await waitFor(() => readText(requester.debugPath).includes(`session_compact: session=${requesterId}`), 'requester hook to receive session_compact', 240_000);
  await waitFor(requesterIdle, 'requester idle after /compact', 60_000);
  if (requesterDeliveries() !== 1) throw new Error('the hook delivered request 3 again before a turn started');
  await requester.terminal.type('GO');
  const completedHeld = await waitFor(async () => {
    const record = await heldRecord();
    return record?.phase === 'completed' ? record : undefined;
  }, 'request 3 to complete after the compaction', 240_000);
  if (requesterDeliveries() !== 2) throw new Error('the turn after the compaction did not carry request 3 again');
  if (completedHeld.result !== completionThree) throw new Error(`unexpected request 3 result: ${JSON.stringify(completedHeld.result)}`);
  await waitFor(requesterIdle, 'requester idle after request 3 completed', 240_000);

  // /new ends the conversation and changes the session id. The open request moves along, and its
  // result reaches the new conversation as a job result.
  const held3 = 'CORAL_E2E_HOLD_THREE';
  await requester.terminal.type(`Send a Coral request to ${worker.address} with body exactly ${held3}, then end your turn.`);
  const movedRequest = await worker.accept(held3);
  await waitFor(requesterRests, 'requester idle before /new', 240_000);
  await requester.terminal.type('/new');
  await expectSurvival(requester, movedRequest, '/new');
  if (!readText(requester.debugPath).includes('session_before_switch: ')) throw new Error('the hook got no session_before_switch');
  const movedId = (await outboxRecord(movedRequest)).from.session;
  if (movedId === requesterId || !(await graphEntry(movedId))) throw new Error(`the open request did not move to the new session: ${movedId}`);
  await worker.complete(movedRequest, 'CORAL_E2E_AFTER_NEW');
  await waitFor(() => sessionFiles(requester.sessionDir).some(file => file.includes(movedId)
    && jobResults(file).some(text => text.includes('CORAL_E2E_AFTER_NEW'))), 'the result in the new conversation', 240_000);
  // The result says what it belongs to, so the model reports it instead of looking for work.
  await waitFor(async () => (await graphEntry(movedId))?.activity === 'idle', 'requester idle after /new', 120_000);

  await checkHeadlessRun(ompCmd, worker);

  await exitSession(resumed, resumedEntry.session);
  await exitSession(requester, movedId);
  await exitSession(responder, responderId);
  console.log(`[e2e] passed: ${first.requestId} -> ${second.requestId}`);
}

const runPromise = run();
let timeout;
try {
  const timeoutPromise = new Promise((_, reject) => {
    timeout = setTimeout(() => reject(new Error(`overall timeout after ${TIMEOUT_MS}ms`)), TIMEOUT_MS);
  });
  await Promise.race([runPromise, timeoutPromise]);
} catch (error) {
  console.error(`[e2e] FAILED: ${error instanceof Error ? error.stack ?? error.message : String(error)}`);
  for (const session of sessions) console.error(formatDiagnostics(session));
  if (brokerOutput) console.error(`--- mosquitto ---\n${brokerOutput}`);
  console.error(`[e2e] kept session files and hook logs in ${tempRoot}`);
  process.exitCode = 1;
} finally {
  stopping = true;
  clearTimeout(timeout);
  for (const session of sessions) session.terminal.close();
  if (daemon) {
    try {
      await daemon.stop({ purgeRetained: true });
    } catch (error) {
      console.error(`[e2e] corald cleanup failed: ${error instanceof Error ? error.message : String(error)}`);
      process.exitCode = 1;
    }
  }
  if (broker?.pid && broker.exitCode === null) {
    if (process.platform === 'win32') spawnSync('taskkill.exe', ['/PID', String(broker.pid), '/T', '/F'], { stdio: 'ignore', windowsHide: true });
    else broker.kill('SIGTERM');
  }
  await delay(1000);
  if (!process.exitCode) rmSync(tempRoot, { recursive: true, force: true, maxRetries: 5, retryDelay: 200 });
}
