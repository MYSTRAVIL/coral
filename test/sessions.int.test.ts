import { expect, it, vi } from 'vitest';
import { readFileSync } from 'node:fs';
import { execFile, spawn } from 'node:child_process';
import { once } from 'node:events';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import { describeInt } from './helpers/broker.js';
import { startDaemon } from './helpers/daemon.js';
import type { RequestRecord } from '../src/daemon/request-outbox.js';
import type { SpoolItem } from '../src/daemon/spool.js';

const execFileAsync = promisify(execFile);
const projectRoot = resolve(dirname(fileURLToPath(import.meta.url)), '..');

const unique = (label: string) => `s3-${label}-${Math.random().toString(36).slice(2, 8)}`;

async function post(port: number, path: string, body: unknown): Promise<Response> {
  return fetch(`http://127.0.0.1:${port}${path}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });
}

async function inbox(port: number, session: string): Promise<SpoolItem[]> {
  const response = await fetch(`http://127.0.0.1:${port}/inbox?harness=omp&session=${session}`);
  return (await response.json() as { items: SpoolItem[] }).items;
}

async function outboxRecord(port: number, requestId: string): Promise<RequestRecord | undefined> {
  const response = await fetch(`http://127.0.0.1:${port}/outbox?requestId=${encodeURIComponent(requestId)}`);
  return (await response.json() as { requests: RequestRecord[] }).requests[0];
}

async function waitForPhase(port: number, requestId: string, phase: RequestRecord['phase']): Promise<RequestRecord> {
  return vi.waitFor(async () => {
    const record = await outboxRecord(port, requestId);
    expect(record?.phase).toBe(phase);
    return record!;
  }, { timeout: 5_000, interval: 20 });
}

function findItem(items: SpoolItem[], requestId: string, eventType?: string): SpoolItem | undefined {
  return items.find(item => eventType
    ? item.envelope.kind === 'event' && item.envelope.requestId === requestId && item.envelope.eventType === eventType
    : item.envelope.kind === 'request' && item.envelope.requestId === requestId);
}

/** Waits until the session's inbox holds the request (no eventType) or the named event for it. */
async function waitForItem(port: number, session: string, requestId: string, eventType?: string): Promise<SpoolItem> {
  return vi.waitFor(async () => {
    const item = findItem(await inbox(port, session), requestId, eventType);
    expect(item).toBeDefined();
    return item!;
  }, { timeout: 5_000, interval: 20 });
}

async function submit(port: number, from: string, to: string, body: string): Promise<string> {
  const response = await post(port, '/request', { to, body, from: { harness: 'omp', session: from } });
  expect(response.status).toBe(200);
  return (await response.json() as { requestId: string }).requestId;
}

type OwnStatus = { machine: string; session: string; project?: string; activity?: string; startedAt?: string; updatedAt?: string };

/** Polls the graph (the daemon's broker mirror) until `check` passes for the session's retained statuses. */
async function waitForStatuses(
  d: { port: number; cfg: { machine: string } },
  session: string,
  check: (statuses: OwnStatus[]) => void,
): Promise<OwnStatus[]> {
  return vi.waitFor(async () => {
    const graph = await fetch(`http://127.0.0.1:${d.port}/graph`).then(response => response.json()) as { status: OwnStatus[] };
    const statuses = graph.status.filter(status => status.machine === d.cfg.machine && status.session === session);
    check(statuses);
    return statuses;
  }, { timeout: 5_000, interval: 20 });
}

function startIdleChild() {
  const child = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { stdio: 'ignore' });
  return { child, exited: once(child, 'exit') };
}

describeInt('session inbox, registration, and lifecycle', () => {
  it('keeps a request in the inbox across reads until it is accepted (R18)', async () => {
    const d = await startDaemon(unique('inbox'));
    try {
      await post(d.port, '/register', { harness: 'omp', session: 'sender' });
      await post(d.port, '/register', { harness: 'omp', session: 'worker' });
      const requestId = await submit(d.port, 'sender', `${d.cfg.machine}/omp/@worker`, 'read me twice');

      // The first read's response is discarded, as when the client times out.
      await waitForItem(d.port, 'worker', requestId);
      expect(findItem(await inbox(d.port, 'worker'), requestId)).toBeDefined();
      expect((await outboxRecord(d.port, requestId))?.phase).toBe('queued');

      const accept = () => post(d.port, '/accept', { harness: 'omp', session: 'worker', requestId });
      expect((await accept()).status).toBe(200);
      expect((await accept()).status).toBe(200);
      expect(findItem(await inbox(d.port, 'worker'), requestId)).toBeUndefined();
      await waitForPhase(d.port, requestId, 'accepted');

      const receipt = await waitForItem(d.port, 'sender', requestId, 'receipt');
      expect(findItem(await inbox(d.port, 'sender'), requestId, 'receipt')).toBeDefined();
      const ack = () => post(d.port, '/ack', { harness: 'omp', session: 'sender', ids: [receipt.envelope.id] });
      expect((await ack()).status).toBe(200);
      expect((await ack()).status).toBe(200);
      expect(findItem(await inbox(d.port, 'sender'), requestId, 'receipt')).toBeUndefined();
    } finally {
      await d.stop();
    }
  });

  it('coral inbox prints pending items, then accepts the requests and acks the events', async () => {
    const d = await startDaemon(unique('cli-inbox'));
    const cli = (args: string[]) => execFileAsync(
      process.execPath,
      [join(projectRoot, 'node_modules', 'vite-node', 'vite-node.mjs'), join(projectRoot, 'src', 'cli.ts'), ...args],
      { cwd: projectRoot, env: { ...process.env, CORAL_HTTP: `http://127.0.0.1:${d.port}` } },
    );
    try {
      await post(d.port, '/register', { harness: 'omp', session: 'sender' });
      await post(d.port, '/register', { harness: 'omp', session: 'worker' });
      const requestId = await submit(d.port, 'sender', `${d.cfg.machine}/omp/@worker`, 'read by the cli');
      await waitForItem(d.port, 'worker', requestId);
      await waitForItem(d.port, 'sender', requestId, 'receipt');

      const peeked = await cli(['inbox', '--peek', '--harness', 'omp', '--session', 'worker']);
      expect(peeked.stdout).toContain(requestId);
      expect(findItem(await inbox(d.port, 'worker'), requestId)).toBeDefined();

      const taken = await cli(['inbox', '--harness', 'omp', '--session', 'worker']);
      expect(taken.stdout).toContain('read by the cli');
      expect(findItem(await inbox(d.port, 'worker'), requestId)).toBeUndefined();
      await waitForPhase(d.port, requestId, 'accepted');

      await waitForItem(d.port, 'sender', requestId, 'accepted');
      await cli(['inbox', '--harness', 'omp', '--session', 'sender']);
      expect(await inbox(d.port, 'sender')).toEqual([]);
    } finally {
      await d.stop();
    }
  }, 30_000);

  it('R-B: coral recv takes the item it prints, so the next recv prints the next one', async () => {
    const d = await startDaemon(unique('cli-recv'));
    const recv = async (session: string) => {
      const { stdout } = await execFileAsync(
        process.execPath,
        [join(projectRoot, 'node_modules', 'vite-node', 'vite-node.mjs'), join(projectRoot, 'src', 'cli.ts'), 'recv', '--harness', 'omp', '--session', session],
        { cwd: projectRoot, env: { ...process.env, CORAL_HTTP: `http://127.0.0.1:${d.port}` } },
      );
      return JSON.parse(stdout) as { id: string; kind: string; requestId?: string };
    };
    try {
      await post(d.port, '/register', { harness: 'omp', session: 'sender' });
      await post(d.port, '/register', { harness: 'omp', session: 'worker' });
      const first = await submit(d.port, 'sender', `${d.cfg.machine}/omp/@worker`, 'first');
      await waitForItem(d.port, 'worker', first);
      const second = await submit(d.port, 'sender', `${d.cfg.machine}/omp/@worker`, 'second');
      await waitForItem(d.port, 'worker', second);

      expect(await recv('worker')).toMatchObject({ kind: 'request', requestId: first });
      await waitForPhase(d.port, first, 'accepted');
      expect(await recv('worker')).toMatchObject({ kind: 'request', requestId: second });
      await waitForPhase(d.port, second, 'accepted');

      // An event is acknowledged once printed.
      await waitForItem(d.port, 'sender', first, 'receipt');
      const [oldest] = await inbox(d.port, 'sender');
      expect(await recv('sender')).toMatchObject({ kind: 'event', id: oldest.envelope.id });
      expect((await inbox(d.port, 'sender')).some(item => item.envelope.id === oldest.envelope.id)).toBe(false);
    } finally {
      await d.stop();
    }
  }, 30_000);

  it('fails a queued request as soon as its target session deregisters (R4)', async () => {
    const d = await startDaemon(unique('deregister'));
    try {
      await post(d.port, '/register', { harness: 'omp', session: 'sender' });
      await post(d.port, '/register', { harness: 'omp', session: 'worker' });
      const requestId = await submit(d.port, 'sender', `${d.cfg.machine}/omp/@worker`, 'nobody will answer');
      await waitForPhase(d.port, requestId, 'queued');

      expect(await (await post(d.port, '/deregister', { harness: 'omp', session: 'worker' })).json()).toEqual({ ok: true });

      expect(await waitForPhase(d.port, requestId, 'failed')).toMatchObject({
        failureCode: 'target_not_found',
        failureMessage: 'target session ended',
      });
      expect((await waitForItem(d.port, 'sender', requestId, 'failed')).envelope).toMatchObject({
        failureCode: 'target_not_found',
      });
      expect(d.spool.terminalRequest('omp:worker', requestId)?.state).toBe('failed');
      expect(d.spool.pending('omp:worker')).toEqual([]);
    } finally {
      await d.stop();
    }
  });

  it('fails an accepted request when the reaper finds its target process gone (R4)', async () => {
    const d = await startDaemon(unique('reaper'));
    const { child, exited } = startIdleChild();
    try {
      await post(d.port, '/register', { harness: 'omp', session: 'sender' });
      await post(d.port, '/register', { harness: 'omp', session: 'worker', pid: child.pid });
      const requestId = await submit(d.port, 'sender', `${d.cfg.machine}/omp/@worker`, 'work, then die');
      await waitForItem(d.port, 'worker', requestId);
      await post(d.port, '/accept', { harness: 'omp', session: 'worker', requestId });
      await waitForPhase(d.port, requestId, 'accepted');

      child.kill();
      await exited;
      d.reapDeadSessions();

      expect(d.registry.get('omp', 'worker')).toBeUndefined();
      expect(await waitForPhase(d.port, requestId, 'failed')).toMatchObject({
        failureCode: 'target_not_found',
        failureMessage: 'target session ended',
      });
      expect(d.spool.terminalRequest('omp:worker', requestId)?.state).toBe('failed');
    } finally {
      child.kill();
      await d.stop();
    }
  });

  it('delivers results to the new id of a sender that changed session id (R8)', async () => {
    const d = await startDaemon(unique('sender-move'));
    try {
      await post(d.port, '/register', { harness: 'omp', session: 'old-id', pid: process.pid });
      await post(d.port, '/register', { harness: 'omp', session: 'worker' });
      const requestId = await submit(d.port, 'old-id', `${d.cfg.machine}/omp/@worker`, 'answer the new me');
      await waitForItem(d.port, 'old-id', requestId, 'receipt');
      await waitForStatuses(d, 'old-id', statuses => expect(statuses).toHaveLength(1));

      const moved = await post(d.port, '/register', {
        harness: 'omp', session: 'new-id', previousSession: 'old-id', pid: process.pid,
      });
      expect(moved.status).toBe(200);
      expect(d.registry.get('omp', 'old-id')).toBeUndefined();
      expect(findItem(await inbox(d.port, 'new-id'), requestId, 'receipt')).toBeDefined();
      expect((await outboxRecord(d.port, requestId))?.from.session).toBe('new-id');

      await waitForItem(d.port, 'worker', requestId);
      await post(d.port, '/accept', { harness: 'omp', session: 'worker', requestId });
      await waitForItem(d.port, 'new-id', requestId, 'accepted');
      const completed = await post(d.port, '/complete', {
        harness: 'omp', session: 'worker', requestId, body: 'THE ANSWER',
      });
      expect(completed.status).toBe(200);

      expect((await waitForItem(d.port, 'new-id', requestId, 'completed')).envelope).toMatchObject({
        body: 'THE ANSWER',
        to: { session: 'new-id' },
      });
      expect(await inbox(d.port, 'old-id')).toEqual([]);
      await waitForStatuses(d, 'old-id', statuses => expect(statuses).toEqual([]));
      await waitForStatuses(d, 'new-id', statuses => expect(statuses).toHaveLength(1));
    } finally {
      await d.stop();
    }
  });

  it('lets a worker that changed session id complete its accepted request', async () => {
    const d = await startDaemon(unique('worker-move'));
    try {
      await post(d.port, '/register', { harness: 'omp', session: 'sender' });
      await post(d.port, '/register', { harness: 'omp', session: 'w-old', pid: process.pid });
      const requestId = await submit(d.port, 'sender', `${d.cfg.machine}/omp/@w-old`, 'finish after the move');
      await waitForItem(d.port, 'w-old', requestId);
      await post(d.port, '/accept', { harness: 'omp', session: 'w-old', requestId });
      await waitForPhase(d.port, requestId, 'accepted');

      await post(d.port, '/register', { harness: 'omp', session: 'w-new', previousSession: 'w-old', pid: process.pid });
      const completed = await post(d.port, '/complete', {
        harness: 'omp', session: 'w-new', requestId, body: 'done after the move',
      });
      expect(completed.status).toBe(200);
      expect(await waitForPhase(d.port, requestId, 'completed')).toMatchObject({ result: 'done after the move' });
    } finally {
      await d.stop();
    }
  });

  it('moves nothing from a previous session held by another live process', async () => {
    const d = await startDaemon(unique('held-move'));
    const { child } = startIdleChild();
    try {
      await post(d.port, '/register', { harness: 'omp', session: 'sender' });
      await post(d.port, '/register', { harness: 'omp', session: 'theirs', pid: child.pid });
      const requestId = await submit(d.port, 'sender', `${d.cfg.machine}/omp/@theirs`, 'not yours');
      await waitForItem(d.port, 'theirs', requestId);

      const response = await post(d.port, '/register', {
        harness: 'omp', session: 'mine', previousSession: 'theirs', pid: process.pid,
      });
      expect(response.status).toBe(200);
      expect(d.registry.get('omp', 'theirs')?.pid).toBe(child.pid);
      expect(findItem(await inbox(d.port, 'theirs'), requestId)).toBeDefined();
      expect(await inbox(d.port, 'mine')).toEqual([]);
    } finally {
      child.kill();
      await d.stop();
    }
  });

  it('R-A: a rejoin refused as held leaves the old id unregistered and keeps its spool for a later move', async () => {
    const d = await startDaemon(unique('held-rejoin'));
    const { child } = startIdleChild();
    try {
      await post(d.port, '/register', { harness: 'omp', session: 'sender' });
      await post(d.port, '/register', { harness: 'omp', session: 'theirs', pid: child.pid });
      await post(d.port, '/register', { harness: 'omp', session: 'mine', pid: process.pid });
      const requestId = await submit(d.port, 'sender', `${d.cfg.machine}/omp/@mine`, 'still mine');
      await waitForItem(d.port, 'mine', requestId);
      await waitForStatuses(d, 'mine', statuses => expect(statuses).toHaveLength(1));

      // `/resume` of a session another live process owns: the hook stops reading `mine` and
      // corald refuses the new id.
      const held = await post(d.port, '/register', { harness: 'omp', session: 'theirs', previousSession: 'mine', pid: process.pid });
      expect(held.status).toBe(409);
      // Nothing reads `mine` any more, so it leaves the registry and the graph; its spool stays and
      // nothing is failed.
      expect(d.registry.get('omp', 'mine')).toBeUndefined();
      expect(d.registry.get('omp', 'theirs')?.pid).toBe(child.pid);
      await waitForStatuses(d, 'mine', statuses => expect(statuses).toEqual([]));
      expect(findItem(await inbox(d.port, 'mine'), requestId)).toBeDefined();
      expect((await outboxRecord(d.port, requestId))?.phase).toBe('queued');

      // omp moves the copy to its own id; naming `mine` moves its spool there.
      const moved = await post(d.port, '/register', { harness: 'omp', session: 'mine-2', previousSession: 'mine', pid: process.pid });
      expect(moved.status).toBe(200);
      expect(findItem(await inbox(d.port, 'mine-2'), requestId)).toBeDefined();
    } finally {
      child.kill();
      await d.stop();
    }
  });

  it('U-6: /register says whether it moved the previous session', async () => {
    const d = await startDaemon(unique('moved-flag'));
    const { child } = startIdleChild();
    const register = async (body: Record<string, unknown>) =>
      (await post(d.port, '/register', { harness: 'omp', ...body })).json() as Promise<{ moved?: boolean }>;
    try {
      expect(await register({ session: 'plain', pid: process.pid })).not.toHaveProperty('moved');
      expect(await register({ session: 'next', previousSession: 'plain', pid: process.pid })).toMatchObject({ moved: true });
      // Nothing registered under the previous id: whatever it left is this caller's to take.
      expect(await register({ session: 'after', previousSession: 'never-registered', pid: process.pid })).toMatchObject({ moved: true });
      await register({ session: 'theirs', pid: child.pid });
      expect(await register({ session: 'mine', previousSession: 'theirs', pid: process.pid })).toMatchObject({ moved: false });
      expect(d.registry.get('omp', 'theirs')?.pid).toBe(child.pid);
    } finally {
      child.kill();
      await d.stop();
    }
  });

  it.runIf(process.platform === 'win32')('names a session in another spelling of the same folder as a peer in the brief', async () => {
    const d = await startDaemon(unique('peer-spelling'));
    const brief = async (session: string, cwd: string) =>
      ((await post(d.port, '/register', { harness: 'omp', session, cwd })).json() as Promise<{ brief: string }>).then(r => r.brief);
    try {
      // A VS Code terminal session (`c:\`) and a Windows Terminal session (`C:\`) in one folder.
      await brief('vscode', 'c:\\coral-peer-test\\proj');
      expect(await brief('wt', 'C:\\Coral-Peer-Test\\proj\\')).toContain('Another session is live in this directory: omp/@vscode.');
      expect(await brief('elsewhere', 'C:\\coral-peer-test\\proj2')).not.toContain('live in this directory');
    } finally {
      await d.stop();
    }
  });

  it('R-E: a move to another conversation fails its accepted requests and moves the rest', async () => {
    const d = await startDaemon(unique('ended-move'));
    try {
      await post(d.port, '/register', { harness: 'omp', session: 'sender' });
      await post(d.port, '/register', { harness: 'omp', session: 'w-old', pid: process.pid });
      const accepted = await submit(d.port, 'sender', `${d.cfg.machine}/omp/@w-old`, 'in the old conversation');
      const unread = await submit(d.port, 'sender', `${d.cfg.machine}/omp/@w-old`, 'not read yet');
      await waitForItem(d.port, 'w-old', accepted);
      await waitForItem(d.port, 'w-old', unread);
      await post(d.port, '/accept', { harness: 'omp', session: 'w-old', requestId: accepted });
      await waitForPhase(d.port, accepted, 'accepted');
      // A request the old id sent leaves it an unread receipt.
      const own = await submit(d.port, 'w-old', `${d.cfg.machine}/omp/@sender`, 'sent from the old id');
      await waitForItem(d.port, 'w-old', own, 'receipt');

      // omp `/new` or `/resume`: the same process, a conversation that never saw `accepted`.
      const moved = await post(d.port, '/register', {
        harness: 'omp', session: 'w-new', previousSession: 'w-old', previousSessionEnded: true, pid: process.pid,
      });
      expect(moved.status).toBe(200);
      expect(await moved.json()).toMatchObject({ moved: true });

      expect(await waitForPhase(d.port, accepted, 'failed')).toMatchObject({
        failureCode: 'target_not_found',
        failureMessage: 'target session ended',
      });
      expect(d.spool.terminalRequest('omp:w-new', accepted)?.state).toBe('failed');
      const items = await inbox(d.port, 'w-new');
      expect(findItem(items, unread)).toBeDefined();
      expect(findItem(items, own, 'receipt')).toBeDefined();
      expect((await outboxRecord(d.port, unread))?.phase).toBe('queued');
      expect((await outboxRecord(d.port, own))?.from.session).toBe('w-new');
      expect((await post(d.port, '/complete', { harness: 'omp', session: 'w-new', requestId: accepted, body: 'late' })).status).toBe(404);
    } finally {
      await d.stop();
    }
  });

  it('R-C: /register answers a move only once the re-owned outbox records are on disk', async () => {
    const d = await startDaemon(unique('reown-flush'));
    try {
      await post(d.port, '/register', { harness: 'omp', session: 'old-id', pid: process.pid });
      await post(d.port, '/register', { harness: 'omp', session: 'worker' });
      const requestId = await submit(d.port, 'old-id', `${d.cfg.machine}/omp/@worker`, 'owned by the new id');
      await waitForPhase(d.port, requestId, 'queued');

      // Hold the outbox write that a move must wait for.
      const writable = Promise.withResolvers<void>();
      const flush = d.outbox.flush.bind(d.outbox);
      const flushed = vi.spyOn(d.outbox, 'flush').mockImplementation(async () => {
        await writable.promise;
        await flush();
      });
      let answered = false;
      const response = post(d.port, '/register', { harness: 'omp', session: 'new-id', previousSession: 'old-id', pid: process.pid })
        .then(reply => {
          answered = true;
          return reply;
        });
      await vi.waitFor(() => expect(flushed).toHaveBeenCalled(), { timeout: 2_000, interval: 10 });
      expect(answered).toBe(false);
      writable.resolve();
      expect((await response).status).toBe(200);
      const lines = readFileSync(join(d.cfg.stateDir, 'request-outbox.jsonl'), 'utf8').trim().split('\n');
      const records = lines.map(line => JSON.parse(line) as RequestRecord).filter(record => record.requestId === requestId);
      expect(records.at(-1)?.from.session).toBe('new-id');
    } finally {
      vi.restoreAllMocks();
      await d.stop();
    }
  });

  it('clears the old status topic when a session re-registers under another project (R11)', async () => {
    const d = await startDaemon(unique('project-move'));
    try {
      await post(d.port, '/register', { harness: 'omp', session: 'r11', pid: process.pid });
      await waitForStatuses(d, 'r11', statuses => expect(statuses.map(status => status.project)).toEqual([undefined]));
      await post(d.port, '/register', { harness: 'omp', session: 'r11', project: 'p2', pid: process.pid });
      await waitForStatuses(d, 'r11', statuses => expect(statuses.map(status => status.project)).toEqual(['p2']));
      await post(d.port, '/deregister', { harness: 'omp', session: 'r11', pid: process.pid });
      await waitForStatuses(d, 'r11', statuses => expect(statuses).toEqual([]));
    } finally {
      await d.stop();
    }
  });

  it('keeps activity and startedAt when the same process re-registers (F4)', async () => {
    const d = await startDaemon(unique('reconnect'));
    try {
      await post(d.port, '/register', { harness: 'omp', session: 'busy', activity: 'starting', pid: process.pid });
      await post(d.port, '/status', { harness: 'omp', session: 'busy', activity: 'working', pid: process.pid });
      const before = { ...d.registry.get('omp', 'busy')! };
      expect(before.activity).toBe('working');

      // The event stream reconnects and the hook registers again without an activity.
      await post(d.port, '/register', { harness: 'omp', session: 'busy', pid: process.pid });
      const after = d.registry.get('omp', 'busy')!;
      expect(after).toMatchObject({ activity: 'working', startedAt: before.startedAt });
      // The republished retained status carries the kept activity too.
      const [published] = await waitForStatuses(d, 'busy', statuses =>
        expect(statuses.map(status => status.updatedAt)).toEqual([after.updatedAt]));
      expect(published).toMatchObject({ activity: 'working', startedAt: before.startedAt });
    } finally {
      await d.stop();
    }
  });

  it('tells the worker when the sender gives up on an accepted request (R14)', async () => {
    const d = await startDaemon(unique('late-complete'), { sessionRequestCompletionTimeoutMs: 400 });
    try {
      await post(d.port, '/register', { harness: 'omp', session: 'sender' });
      await post(d.port, '/register', { harness: 'omp', session: 'worker' });
      const requestId = await submit(d.port, 'sender', `${d.cfg.machine}/omp/@worker`, 'too slow');
      await waitForItem(d.port, 'worker', requestId);
      await post(d.port, '/accept', { harness: 'omp', session: 'worker', requestId });

      const failed = await waitForPhase(d.port, requestId, 'failed');
      expect(failed.failureCode).toBe('completion_timeout');
      const cancelled = await waitForItem(d.port, 'worker', requestId, 'cancelled');
      expect(cancelled.envelope.body).toBe(failed.failureMessage);

      const late = await post(d.port, '/complete', { harness: 'omp', session: 'worker', requestId, body: 'finally' });
      expect(late.status).toBe(410);
      expect(await late.json()).toEqual({ error: failed.failureMessage });
      const record = await outboxRecord(d.port, requestId);
      expect(record).toMatchObject({ phase: 'failed', failureCode: 'completion_timeout' });
      expect(record?.result).toBeUndefined();
    } finally {
      await d.stop();
    }
  });
});
