import { expect, it, vi } from 'vitest';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { spawn } from 'node:child_process';
import mqtt from 'mqtt';
import { describeInt } from './helpers/broker.js';
import { startDaemon } from './helpers/daemon.js';
import type { CoralConfig } from '../src/config.js';
import type { RequestRecord } from '../src/daemon/request-outbox.js';
import { Spool, type SpoolItem } from '../src/daemon/spool.js';
import {
  PROTOCOL_TOPIC_PREFIX, eventTopic, msgTopic, presenceTopic,
  type CancelEnvelope, type RequestEnvelope, type RequestEventEnvelope,
} from '../src/types.js';

// The part of a started test daemon these tests use after a restart.
interface Started { port: number; stop(): Promise<void> }

const unique = (label: string): string => `${label}-${randomUUID().slice(0, 8)}`;

function post(port: number, path: string, body: unknown): Promise<Response> {
  return fetch(`http://127.0.0.1:${port}${path}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });
}

async function outboxRecord(port: number, requestId: string): Promise<RequestRecord | undefined> {
  const response = await fetch(`http://127.0.0.1:${port}/outbox?requestId=${encodeURIComponent(requestId)}`);
  const data = await response.json() as { requests: RequestRecord[] };
  return data.requests[0];
}

async function waitForPhase(port: number, requestId: string, phase: RequestRecord['phase']): Promise<RequestRecord> {
  return vi.waitFor(async () => {
    const record = await outboxRecord(port, requestId);
    expect(record?.phase).toBe(phase);
    return record!;
  }, { timeout: 15_000, interval: 20 });
}

async function inbox(port: number, session: string): Promise<SpoolItem[]> {
  const response = await fetch(`http://127.0.0.1:${port}/inbox?harness=omp&session=${session}&peek=1`);
  return (await response.json() as { items: SpoolItem[] }).items;
}

async function waitForRequest(port: number, session: string, requestId: string): Promise<void> {
  await vi.waitFor(async () => {
    const items = await inbox(port, session);
    expect(items.some(item => item.envelope.kind === 'request' && item.envelope.requestId === requestId)).toBe(true);
  }, { timeout: 15_000, interval: 20 });
}

async function submit(sender: Started, to: string, body: string): Promise<string> {
  const response = await post(sender.port, '/request', { to, body, from: { harness: 'omp', session: 'sender' } });
  expect(response.status).toBe(200);
  return (await response.json() as { requestId: string }).requestId;
}

// corald refuses a submit to a machine its graph does not show online.
async function waitOnline(port: number, machine: string): Promise<void> {
  await vi.waitFor(async () => {
    const graph = await fetch(`http://127.0.0.1:${port}/graph`).then(r => r.json()) as { presence: Record<string, string> };
    expect(graph.presence[machine]).toBe('online');
  }, { timeout: 15_000, interval: 20 });
}

function rawClient(cfg: CoralConfig, label: string): Promise<mqtt.MqttClient> {
  return mqtt.connectAsync(cfg.brokerUrl, {
    username: cfg.brokerUser,
    password: cfg.brokerPass,
    protocolVersion: 5,
    clean: true,
    clientId: unique(label),
  });
}

function isAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch {
    return false;
  }
}

// A project root holding `proj`, and a stand-in omp that reads its prompt from stdin. A spawned run
// (no --no-session) appends its prompt to runs.log and exits; with STAY in its prompt it records its
// pid and stays. A persona run (--no-session) prints an answer; with HOLD in its prompt it starts a
// child, records both pids, and stays. What stays ends itself after 90 s.
function fixture(label: string) {
  const dir = mkdtempSync(join(tmpdir(), `coral-${label}-`));
  const root = join(dir, 'root');
  mkdirSync(join(root, 'proj'), { recursive: true });
  const runs = join(dir, 'runs.log');
  const pids = join(dir, 'pids.log');
  const script = join(dir, 'fake-omp.cjs');
  writeFileSync(script, [
    "const fs = require('node:fs');",
    "const prompt = fs.readFileSync(0, 'utf8');",
    `const record = (kind, ids) => fs.appendFileSync(${JSON.stringify(pids)}, ids.map(id => kind + ' ' + id + '\\n').join(''));`,
    "if (!process.argv.includes('--no-session')) {",
    `  fs.appendFileSync(${JSON.stringify(runs)}, prompt + '\\n');`,
    "  if (prompt.includes('STAY')) { record('stay', [process.pid, process.argv[process.argv.indexOf('--session-id') + 1]]); setTimeout(() => {}, 90000); }",
    "} else if (prompt.includes('HOLD')) {",
    "  const child = require('node:child_process').spawn(process.execPath, ['-e', 'setTimeout(() => {}, 90000)'], { stdio: 'ignore', windowsHide: true });",
    "  record('hold', [process.pid, child.pid]);",
    '  setTimeout(() => {}, 90000);',
    '} else {',
    "  process.stdout.write('persona answer');",
    '}',
  ].join('\n'));
  return {
    dir,
    holds(): number[] {
      return this.recorded('hold').map(Number);
    },
    stays(): Array<{ pid: number; session: string }> {
      const ids = this.recorded('stay');
      return ids.flatMap((id, index) => (index % 2 === 0 && ids[index + 1] ? [{ pid: Number(id), session: ids[index + 1] }] : []));
    },
    recorded(kind: 'stay' | 'hold'): string[] {
      if (!existsSync(pids)) return [];
      return readFileSync(pids, 'utf8').split('\n').filter(line => line.startsWith(kind)).map(line => line.split(' ')[1]);
    },
    // Ends what still runs; its working directory cannot be removed while it lives.
    async endAll(): Promise<void> {
      const left = [...this.stays().map(run => run.pid), ...this.holds()].filter(isAlive);
      for (const pid of left) process.kill(pid, 'SIGKILL');
      await vi.waitFor(() => expect(left.filter(isAlive)).toEqual([]), { timeout: 15_000, interval: 50 });
    },
    targetCfg(): Partial<CoralConfig> {
      const stateDir = join(dir, 'target-state');
      mkdirSync(stateDir, { recursive: true });
      return { stateDir, roots: [root], ompCmd: [process.execPath, script] };
    },
    runLines(): string[] {
      return existsSync(runs) ? readFileSync(runs, 'utf8').split('\n').filter(Boolean) : [];
    },
    // Windows releases an exited run's working directory a moment late. Unlike rmSync, the async
    // rm retries EBUSY.
    cleanup(): Promise<void> {
      return rm(dir, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
    },
  };
}

describeInt('inbound requests across a target restart', () => {
  it('R5: accepts a live-session and a persona request that reach a restarting target', async () => {
    const fx = fixture('r5');
    const targetName = unique('r5-target');
    const targetCfg = fx.targetCfg();
    const sender = await startDaemon(unique('r5-sender'));
    const first = await startDaemon(targetName, targetCfg);
    const machine = first.cfg.machine;
    let firstStopped = false;
    let second: Started | undefined;
    try {
      await post(sender.port, '/register', { harness: 'omp', session: 'sender' });
      await post(first.port, '/register', { harness: 'omp', session: 'worker', project: 'proj' });
      await first.stop();
      firstStopped = true;
      await vi.waitFor(() => expect(sender.mirror.snapshot().presence[machine]).toBeUndefined(),
        { timeout: 15_000, interval: 20 });

      // Requests the broker queued for the stopped target reach it right behind CONNACK, before its
      // startup has finished (it goes online only after). The sender submits them while it still
      // sees the target online, as after a crash the broker has not noticed yet.
      sender.mirror.apply(presenceTopic(machine), 'online');
      const live = await submit(sender, `${machine}/proj/omp/@worker`, 'live work');
      const persona = await submit(sender, `${machine}/proj/omp`, 'persona work');

      const target = await startDaemon(targetName, targetCfg);
      second = target;
      // The worker's hook re-registers after the restart; the held request waits for it.
      await post(target.port, '/register', { harness: 'omp', session: 'worker', project: 'proj' });
      await waitForRequest(target.port, 'worker', live);
      expect((await post(target.port, '/accept', { harness: 'omp', session: 'worker', requestId: live })).status).toBe(200);
      expect(await waitForPhase(sender.port, live, 'accepted')).toMatchObject({ phase: 'accepted' });
      expect(await waitForPhase(sender.port, persona, 'completed')).toMatchObject({ result: 'persona answer' });
    } finally {
      await Promise.all([sender.stop(), firstStopped ? undefined : first.stop(), second?.stop()]);
      await fx.cleanup();
    }
  }, 60_000);

  it('rejects a request for a session that never registers once the live-target grace ends', async () => {
    const target = await startDaemon(unique('wait-target'));
    const origin = `test-${unique('wait-origin')}`;
    const raw = await rawClient(target.cfg, 'wait-raw');
    const events: RequestEventEnvelope[] = [];
    raw.on('message', (_topic, payload) => events.push(JSON.parse(payload.toString()) as RequestEventEnvelope));
    // A daemon younger than 30 s waits that long for its sessions to re-register; an older one
    // waits 5 s. Moving only the wall clock past the startup window keeps this test on the short
    // grace; timers stay real.
    vi.useFakeTimers({ toFake: ['Date'], shouldAdvanceTime: true });
    try {
      vi.setSystemTime(Date.now() + 31_000);
      const requestId = randomUUID();
      await raw.subscribeAsync(`${PROTOCOL_TOPIC_PREFIX}/event/${origin}/#`, { qos: 1 });
      const request: RequestEnvelope = {
        id: requestId,
        kind: 'request',
        requestId,
        from: { machine: origin, harness: 'omp', session: 'sender' },
        to: { machine: target.cfg.machine, harness: 'omp', session: 'ghost' },
        sentAt: new Date().toISOString(),
        body: 'anyone there?',
      };
      const publishedAt = performance.now();
      await raw.publishAsync(msgTopic(target.cfg.machine, origin), JSON.stringify(request), { qos: 1 });

      const failed = await vi.waitFor(() => {
        const event = events.find(candidate => candidate.eventType === 'failed');
        expect(event).toBeDefined();
        return event!;
      }, { timeout: 10_000, interval: 20 });
      expect(performance.now() - publishedAt).toBeGreaterThanOrEqual(4_900);
      expect(failed).toMatchObject({
        failureCode: 'target_not_found',
        body: `Live target not found: ${target.cfg.machine}/omp/@ghost`,
      });
    } finally {
      vi.useRealTimers();
      await raw.endAsync();
      await target.stop();
    }
  }, 20_000);

  it('U-3: a cancel ends a request that is still waiting for its session to register', async () => {
    const target = await startDaemon(unique('wait-cancel'));
    const origin = `test-${unique('wait-cancel-origin')}`;
    const raw = await rawClient(target.cfg, 'wait-cancel-raw');
    const events: RequestEventEnvelope[] = [];
    raw.on('message', (_topic, payload) => events.push(JSON.parse(payload.toString()) as RequestEventEnvelope));
    const request = (session: string, body: string): RequestEnvelope => {
      const requestId = randomUUID();
      return {
        id: requestId,
        kind: 'request',
        requestId,
        from: { machine: origin, harness: 'omp', session: 'sender' },
        to: { machine: target.cfg.machine, harness: 'omp', session },
        sentAt: new Date().toISOString(),
        body,
      };
    };
    const publish = (envelope: RequestEnvelope | CancelEnvelope) =>
      raw.publishAsync(msgTopic(target.cfg.machine, origin), JSON.stringify(envelope), { qos: 1 });
    const receiptOf = (requestId: string) => vi.waitFor(() => {
      expect(events.some(event => event.requestId === requestId && event.eventType === 'receipt')).toBe(true);
    }, { timeout: 15_000, interval: 20 });
    try {
      await raw.subscribeAsync(`${PROTOCOL_TOPIC_PREFIX}/event/${origin}/#`, { qos: 1 });
      await post(target.port, '/register', { harness: 'omp', session: 'here' });
      // The young daemon waits up to 30 s for `late` to register; the sender gives up meanwhile.
      const cancelled = request('late', 'given up on');
      await publish(cancelled);
      await publish({
        id: randomUUID(),
        kind: 'cancel',
        requestId: cancelled.requestId,
        from: cancelled.from,
        to: cancelled.to,
        sentAt: new Date().toISOString(),
        body: 'Target did not confirm durable delivery before the receipt deadline.',
      });
      // One publisher's envelopes arrive in order and a cancel is handled on arrival, so this
      // receipt means the cancel has reached the waiting request.
      const control = request('here', 'answered at once');
      await publish(control);
      await receiptOf(control.requestId);

      // `late` registers now; a request sent after it is answered after anything the register woke.
      await post(target.port, '/register', { harness: 'omp', session: 'late' });
      const after = request('late', 'sent after the register');
      await publish(after);
      await receiptOf(after.requestId);
      // No receipt, no rejection, and nothing in the inbox for the cancelled one.
      expect(events.filter(event => event.requestId === cancelled.requestId)).toEqual([]);
      expect((await inbox(target.port, 'late')).map(item => item.envelope.kind === 'request' && item.envelope.requestId))
        .toEqual([after.requestId]);
    } finally {
      await raw.endAsync();
      await target.stop();
    }
  });

  it('R13: a stop ends the persona runs with their children and reports them, and leaves spawned runs alone', async () => {
    const fx = fixture('r13');
    const targetName = unique('r13-target');
    const targetCfg = fx.targetCfg();
    const sender = await startDaemon(unique('r13-sender'));
    const first = await startDaemon(targetName, targetCfg);
    let firstStopped = false;
    let second: Started | undefined;
    try {
      await post(sender.port, '/register', { harness: 'omp', session: 'sender' });
      await waitOnline(sender.port, first.cfg.machine);
      // As a run's hook does: register under the minted session id, which ends the wait for it.
      const registerRun = async (count: number): Promise<number> => {
        await vi.waitFor(() => expect(fx.stays()).toHaveLength(count), { timeout: 30_000, interval: 50 });
        const { pid, session } = fx.stays()[count - 1];
        await post(first.port, '/register', { harness: 'omp', session, pid, project: 'proj' });
        return pid;
      };
      const localReply = post(first.port, '/spawn', { to: `${first.cfg.machine}/proj/omp`, prompt: 'STAY, local' });
      const localPid = await registerRun(1);
      expect(await (await localReply).json()).toMatchObject({ status: 'started', pid: localPid });
      const remote = await post(sender.port, '/spawn', {
        to: `${first.cfg.machine}/proj/omp`, prompt: 'STAY, remote', from: { harness: 'omp', session: 'sender' },
      });
      const remotePid = await registerRun(2);
      expect((await waitForPhase(sender.port, (await remote.json() as { requestId: string }).requestId, 'completed')).result)
        .toContain(`pid ${remotePid},`);
      const requestId = await submit(sender, `${first.cfg.machine}/proj/omp`, 'HOLD this run');
      await vi.waitFor(() => expect(fx.holds()).toHaveLength(2), { timeout: 30_000, interval: 50 });
      expect(fx.holds().filter(isAlive)).toHaveLength(2);

      await first.stop();
      firstStopped = true;
      // Reported by the stopping corald, before any restart.
      expect(await waitForPhase(sender.port, requestId, 'failed')).toMatchObject({
        failureCode: 'processing_error',
        failureMessage: 'corald stopped and ended the persona run',
      });
      await vi.waitFor(() => expect(fx.holds().filter(isAlive)).toEqual([]), { timeout: 15_000, interval: 50 });
      expect(fx.stays().filter(run => isAlive(run.pid))).toHaveLength(2);

      // The sender's retry is then the only persona at work.
      const target = await startDaemon(targetName, targetCfg);
      second = target;
      await waitOnline(sender.port, target.cfg.machine);
      await submit(sender, `${target.cfg.machine}/proj/omp`, 'HOLD it again');
      await vi.waitFor(() => expect(fx.holds()).toHaveLength(4), { timeout: 30_000, interval: 50 });
      expect(fx.holds().filter(isAlive)).toHaveLength(2);
      expect(fx.stays().filter(run => isAlive(run.pid))).toHaveLength(2);
    } finally {
      await Promise.all([sender.stop(), firstStopped ? undefined : first.stop(), second?.stop()]);
      await fx.endAll();
      await fx.cleanup();
    }
  }, 120_000);

  it('ends a cancelled persona run with its children, and no other run', async () => {
    const fx = fixture('persona-cancel');
    const sender = await startDaemon(unique('persona-cancel-sender'));
    const target = await startDaemon(unique('persona-cancel-target'), fx.targetCfg());
    try {
      await post(sender.port, '/register', { harness: 'omp', session: 'sender' });
      await waitOnline(sender.port, target.cfg.machine);
      const cancelled = await submit(sender, `${target.cfg.machine}/proj/omp`, 'HOLD until the cancel');
      await vi.waitFor(() => expect(fx.holds()).toHaveLength(2), { timeout: 30_000, interval: 50 });
      const kept = await submit(sender, `${target.cfg.machine}/proj/omp`, 'HOLD on');
      await vi.waitFor(() => expect(fx.holds()).toHaveLength(4), { timeout: 30_000, interval: 50 });

      expect((await post(sender.port, '/cancel', { requestId: cancelled })).status).toBe(200);
      await vi.waitFor(() => expect(fx.holds().slice(0, 2).filter(isAlive)).toEqual([]), { timeout: 60_000, interval: 50 });
      await vi.waitFor(() => expect(target.spool.terminalRequest('omp:*', cancelled)?.state).toBe('cancelled'),
        { timeout: 60_000, interval: 50 });
      expect(fx.holds().slice(2).filter(isAlive)).toHaveLength(2);
      expect((await outboxRecord(sender.port, cancelled))?.phase).toBe('cancelled');
      expect((await outboxRecord(sender.port, kept))?.phase).toBe('accepted');

      // A spawned run is a session of its own: its request only starts it, so it cannot be cancelled.
      const spawned = await post(sender.port, '/spawn', { to: `${target.cfg.machine}/proj/omp`, prompt: 'go', from: { harness: 'omp', session: 'sender' } });
      const { requestId } = await spawned.json() as { requestId: string };
      expect((await post(sender.port, '/cancel', { requestId })).status).toBe(409);
    } finally {
      await Promise.all([sender.stop(), target.stop()]);
      await fx.endAll();
      await fx.cleanup();
    }
  }, 120_000);

  it('ends a persona that a crashed corald left running, but no process that reused its pid', async () => {
    const fx = fixture('crash');
    const targetName = unique('crash-target');
    const targetCfg = fx.targetCfg();
    const sender = await startDaemon(unique('crash-sender'));
    const machine = `test-${targetName}`;
    const start = () => {
      const startedAt = Date.now();
      const child = spawn(process.execPath, ['-e', 'setTimeout(() => {}, 90000)'], { stdio: 'ignore', windowsHide: true });
      return { child, pid: child.pid!, startedAt };
    };
    const persona = start();
    const innocent = start();
    // What a corald that was killed leaves in its spool.
    const spool = new Spool(targetCfg.stateDir!);
    const leave = (requestId: string, process: { pid: number; startedAt: number }, mode?: 'spawn') => {
      const request: RequestEnvelope = {
        id: requestId, kind: 'request', requestId, body: 'work', sentAt: new Date().toISOString(),
        from: { machine: sender.cfg.machine, harness: 'omp', session: 'sender' },
        to: { machine, harness: 'omp', scope: 'proj' },
        ...(mode ? { mode } : {}),
      };
      sender.outbox.create(request, { receiptTimeoutMs: 60_000, acceptanceTimeoutMs: 60_000, completionTimeoutMs: 60_000 });
      spool.append('omp:*', { envelope: request, receivedAt: request.sentAt });
      spool.acceptRequest('omp:*', requestId);
      spool.setProcess('omp:*', requestId, process);
    };
    const [left, reused] = [randomUUID(), randomUUID()];
    leave(left, { pid: persona.pid, startedAt: persona.startedAt });
    leave(reused, { pid: innocent.pid, startedAt: innocent.startedAt - 3_600_000 });
    let target: Started | undefined;
    try {
      target = await startDaemon(targetName, targetCfg);
      expect(await waitForPhase(sender.port, left, 'failed')).toMatchObject({
        failureMessage: 'corald restarted during the persona run and ended it',
      });
      expect(await waitForPhase(sender.port, reused, 'failed')).toMatchObject({
        failureMessage: 'corald restarted during the persona run',
      });
      await vi.waitFor(() => expect(isAlive(persona.pid)).toBe(false), { timeout: 15_000, interval: 50 });
      expect(isAlive(innocent.pid)).toBe(true);
    } finally {
      persona.child.kill('SIGKILL');
      innocent.child.kill('SIGKILL');
      await Promise.all([sender.stop(), target?.stop()]);
      await fx.cleanup();
    }
  }, 120_000);

  it('fails the requests of sessions that did not come back after a restart, and only those', async () => {
    const targetName = unique('reboot-target');
    const stateDir = mkdtempSync(join(tmpdir(), 'coral-reboot-'));
    const sender = await startDaemon(unique('reboot-sender'));
    const first = await startDaemon(targetName, { stateDir });
    const machine = first.cfg.machine;
    let firstStopped = false;
    let second: Started | undefined;
    try {
      await post(sender.port, '/register', { harness: 'omp', session: 'sender' });
      for (const session of ['gone', 'back']) await post(first.port, '/register', { harness: 'omp', session });
      await waitOnline(sender.port, machine);
      const accepted = await submit(sender, `${machine}/omp/@gone`, 'accepted before the reboot');
      const queued = await submit(sender, `${machine}/omp/@gone`, 'queued before the reboot');
      const kept = await submit(sender, `${machine}/omp/@back`, 'its session resumes');
      for (const requestId of [accepted, queued]) await waitForRequest(first.port, 'gone', requestId);
      await waitForRequest(first.port, 'back', kept);
      await post(first.port, '/accept', { harness: 'omp', session: 'gone', requestId: accepted });
      await waitForPhase(sender.port, accepted, 'accepted');

      await first.stop();
      firstStopped = true;
      const target = await startDaemon(targetName, { stateDir });
      second = target;
      await post(target.port, '/register', { harness: 'omp', session: 'back' });
      target.endAbsentSessions();

      for (const requestId of [accepted, queued]) {
        expect(await waitForPhase(sender.port, requestId, 'failed')).toMatchObject({
          failureCode: 'target_not_found', failureMessage: 'target session ended',
        });
      }
      await vi.waitFor(async () => expect(await inbox(target.port, 'gone')).toEqual([]), { timeout: 15_000, interval: 20 });
      await waitForRequest(target.port, 'back', kept);
      expect((await outboxRecord(sender.port, kept))?.phase).toBe('queued');
    } finally {
      await Promise.all([sender.stop(), firstStopped ? undefined : first.stop(), second?.stop()]);
      await rm(stateDir, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
    }
  }, 30_000);
});

describeInt('forged lifecycle events', () => {
  it('R2: ignores a result published by a machine the request did not go to', async () => {
    const sender = await startDaemon(unique('r2-sender'));
    const target = await startDaemon(unique('r2-target'));
    const forger = await rawClient(sender.cfg, 'r2-forger');
    try {
      await post(sender.port, '/register', { harness: 'omp', session: 'sender' });
      await post(target.port, '/register', { harness: 'omp', session: 'worker' });
      await waitOnline(sender.port, target.cfg.machine);
      const requestId = await submit(sender, `${target.cfg.machine}/omp/@worker`, 'real work');
      await waitForPhase(sender.port, requestId, 'queued');

      // A third machine answers the request. Its envelope is consistent with its own topic, so
      // only the check against the request's target machine can catch it.
      const evil = `test-${unique('r2-evil')}`;
      const forged: RequestEventEnvelope = {
        id: randomUUID(),
        kind: 'event',
        eventType: 'completed',
        requestId,
        from: { machine: evil, harness: 'omp', session: 'worker' },
        to: { machine: sender.cfg.machine, harness: 'omp', session: 'sender' },
        sentAt: new Date().toISOString(),
        body: 'FORGED RESULT',
      };
      await forger.publishAsync(eventTopic(sender.cfg.machine, requestId, evil), JSON.stringify(forged), { qos: 1 });

      // The genuine result follows the forged one through the broker.
      await waitForRequest(target.port, 'worker', requestId);
      await post(target.port, '/accept', { harness: 'omp', session: 'worker', requestId });
      await post(target.port, '/complete', { harness: 'omp', session: 'worker', requestId, body: 'genuine result' });
      expect(await waitForPhase(sender.port, requestId, 'completed')).toMatchObject({ result: 'genuine result' });
      expect((await inbox(sender.port, 'sender')).some(item => item.envelope.body === 'FORGED RESULT')).toBe(false);
    } finally {
      await forger.endAsync();
      await Promise.all([sender.stop(), target.stop()]);
    }
  });
});

describeInt('remote spawn', () => {
  it('R6: runs a remote spawn once through the request lifecycle and never late', async () => {
    const fx = fixture('r6');
    const targetName = unique('r6-target');
    const targetCfg = fx.targetCfg();
    const sender = await startDaemon(unique('r6-sender'));
    const first = await startDaemon(targetName, targetCfg);
    const raw = await rawClient(sender.cfg, 'r6-raw');
    const machine = first.cfg.machine;
    let firstStopped = false;
    let second: Started | undefined;
    // Every request published to the target from the sender's machine, with its broker expiry.
    const published: Array<{ requestId?: string; expiry?: number }> = [];
    raw.on('message', (_topic, payload, packet) => {
      const envelope = JSON.parse(payload.toString()) as { requestId?: string };
      published.push({ requestId: envelope.requestId, expiry: packet.properties?.messageExpiryInterval });
    });
    const spawn = async (to: string, prompt: string): Promise<string> => {
      const response = await post(sender.port, '/spawn', { to, prompt, from: { harness: 'omp', session: 'sender' } });
      expect(response.status).toBe(200);
      const reply = await response.json() as { status: string; requestId: string };
      expect(reply).toMatchObject({ status: 'submitted', requestId: expect.any(String) });
      return reply.requestId;
    };
    try {
      await raw.subscribeAsync(msgTopic(machine, sender.cfg.machine), { qos: 1 });
      await post(sender.port, '/register', { harness: 'omp', session: 'sender' });
      await waitOnline(sender.port, machine);

      // The result of a remote spawn is a completed request naming the run's address, pid and log.
      const once = await spawn(`${machine}/proj/omp`, 'spawn once');
      expect((await waitForPhase(sender.port, once, 'completed')).result)
        .toMatch(new RegExp(`address ${machine}/proj/omp/@[0-9a-f-]{36}, pid (\\d+|not known yet), log .*proj-[0-9a-f]{8}\\.log`));
      expect((await inbox(sender.port, 'sender')).some(item =>
        item.envelope.kind === 'event' && item.envelope.requestId === once && item.envelope.eventType === 'completed',
      )).toBe(true);
      // The sender lets the broker expire the request once it is 30 s past its receipt deadline.
      const expiry = Math.ceil((sender.cfg.requestReceiptTimeoutMs + 30_000) / 1000);
      const sent = published.find(message => message.requestId === once);
      expect(sent?.expiry).toBeGreaterThan(expiry - 5);
      expect(sent?.expiry).toBeLessThanOrEqual(expiry);

      // The same request delivered a second time (a QoS1 redelivery) starts nothing.
      const record = (await outboxRecord(sender.port, once))!;
      const duplicate: RequestEnvelope = {
        id: once,
        kind: 'request',
        requestId: once,
        from: record.from,
        to: record.to,
        sentAt: record.createdAt,
        body: record.body,
        mode: 'spawn',
      };
      await raw.publishAsync(msgTopic(machine, sender.cfg.machine), JSON.stringify(duplicate), { qos: 1 });
      const another = (body: string, sentAt = new Date()): Record<string, unknown> => {
        const requestId = randomUUID();
        return { ...duplicate, id: requestId, requestId, body, sentAt: sentAt.toISOString() };
      };

      // A sender whose clock runs 95 s behind (the Pi has no RTC) is not dropped for it, even with
      // the receipt deadline older coralds stamped on a request.
      const slowClock = Date.now() - 95_000;
      await raw.publishAsync(msgTopic(machine, sender.cfg.machine), JSON.stringify({
        ...another('sent by a slow clock', new Date(slowClock)),
        receiptDeadlineAt: new Date(slowClock + 60_000).toISOString(),
      }), { qos: 1 });
      await vi.waitFor(() => expect(fx.runLines()).toContain('sent by a slow clock'), { timeout: 15_000, interval: 50 });

      // A request queued at the broker for an offline target expires there instead of running late
      // (its sender already failed it as delivery_timeout). One without an expiry still runs.
      await first.stop();
      firstStopped = true;
      await raw.publishAsync(msgTopic(machine, sender.cfg.machine), JSON.stringify(another('expired while down')),
        { qos: 1, properties: { messageExpiryInterval: 1 } });
      await raw.publishAsync(msgTopic(machine, sender.cfg.machine), JSON.stringify(another('queued while down')), { qos: 1 });
      // The broker expires messages on its own clock in whole seconds, so this waits real time.
      await new Promise(resolve => setTimeout(resolve, 2_500));
      second = await startDaemon(targetName, targetCfg);
      await waitOnline(sender.port, machine);

      // The target handles envelopes in arrival order, so this run starts after the replays.
      const after = await spawn(`${machine}/proj/omp`, 'after the replays');
      await waitForPhase(sender.port, after, 'completed');

      const missing = await spawn(`${machine}/nope/omp`, 'no such project');
      expect(await waitForPhase(sender.port, missing, 'failed')).toMatchObject({
        failureCode: 'target_not_found',
        failureMessage: 'Project not found: nope',
      });

      // Checked last, a broker round trip after the replays, so a run any of them started has
      // had time to write its line.
      // The runs are separate processes, so an earlier one can write its line after the last one.
      await vi.waitFor(() => expect(fx.runLines().length).toBeGreaterThanOrEqual(4), { timeout: 15_000, interval: 50 });
      expect(fx.runLines()).toContain('after the replays');
      expect(fx.runLines().sort()).toEqual(['after the replays', 'queued while down', 'sent by a slow clock', 'spawn once']);
    } finally {
      await raw.endAsync();
      await Promise.all([sender.stop(), firstStopped ? undefined : first.stop(), second?.stop()]);
      await fx.cleanup();
    }
  }, 60_000);
});
