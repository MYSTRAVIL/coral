import { expect, it, vi } from 'vitest';
import { mkdtempSync } from 'node:fs';
import { rm } from 'node:fs/promises';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { describeInt } from './helpers/broker.js';
import { startDaemon } from './helpers/daemon.js';
import type { RequestRecord } from '../src/daemon/request-outbox.js';
import type { SpoolItem } from '../src/daemon/spool.js';
import { CoralMqtt } from '../src/mqtt/client.js';
import { presenceTopic } from '../src/types.js';

type Daemon = Awaited<ReturnType<typeof startDaemon>>;

const unique = (label: string): string => `${label}-${randomUUID().slice(0, 8)}`;
const WAIT = { timeout: 15_000, interval: 20 };

function post(d: { port: number }, path: string, body: unknown): Promise<Response> {
  return fetch(`http://127.0.0.1:${d.port}${path}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body),
  });
}

async function get<T>(d: { port: number }, path: string): Promise<T> {
  return await (await fetch(`http://127.0.0.1:${d.port}${path}`)).json() as T;
}

async function record(d: { port: number }, requestId: string): Promise<RequestRecord | undefined> {
  return (await get<{ requests: RequestRecord[] }>(d, `/outbox?requestId=${requestId}`)).requests[0];
}

const phase = (d: { port: number }, requestId: string, expected: RequestRecord['phase']): Promise<void> =>
  vi.waitFor(async () => expect((await record(d, requestId))?.phase).toBe(expected), WAIT);

async function inbox(d: { port: number }, session: string): Promise<SpoolItem[]> {
  return (await get<{ items: SpoolItem[] }>(d, `/inbox?harness=omp&session=${session}`)).items;
}

// What a session's inbox holds, as `request` or the event type.
async function kinds(d: { port: number }, session: string): Promise<string[]> {
  return (await inbox(d, session)).map(({ envelope }) => envelope.kind === 'event' ? envelope.eventType : envelope.kind);
}

async function cancel(d: { port: number }, requestId: string, body?: string): Promise<unknown> {
  const response = await post(d, '/cancel', { requestId, ...(body ? { body } : {}) });
  expect(response.status).toBe(200);
  return response.json();
}

async function online(d: { port: number }, machine: string): Promise<void> {
  await vi.waitFor(async () => {
    expect((await get<{ presence: Record<string, string> }>(d, '/graph')).presence[machine]).toBe('online');
  }, WAIT);
}

// A sender and a target corald with a registered session each, and a request between them.
async function pair(label: string) {
  const sender = await startDaemon(unique(`${label}-sender`));
  const target = await startDaemon(unique(`${label}-target`));
  await post(sender, '/register', { harness: 'omp', session: 'sender' });
  await post(target, '/register', { harness: 'omp', session: 'worker' });
  await online(sender, target.cfg.machine);
  return {
    sender,
    target,
    async ask(body: string): Promise<string> {
      const response = await post(sender, '/request', {
        to: `${target.cfg.machine}/omp/@worker`, body, from: { harness: 'omp', session: 'sender' },
      });
      expect(response.status).toBe(200);
      const { requestId } = await response.json() as { requestId: string };
      await phase(sender, requestId, 'queued');
      return requestId;
    },
    accept: (requestId: string) => post(target, '/accept', { harness: 'omp', session: 'worker', requestId }),
    complete: (requestId: string, body: string) => post(target, '/complete', { harness: 'omp', session: 'worker', requestId, body }),
    stop: () => Promise.all([sender.stop(), target.stop()]),
  };
}

describeInt('POST /cancel', () => {
  it('takes a queued request out of the inbox before it starts', async () => {
    const bus = await pair('queued');
    try {
      const requestId = await bus.ask('never started');
      expect(await cancel(bus.sender, requestId)).toEqual({ ok: true, requestId, status: 'cancelled' });
      expect(await record(bus.sender, requestId)).toMatchObject({ phase: 'cancelled', cancelledAt: expect.any(String) });
      await vi.waitFor(async () => expect(await inbox(bus.target, 'worker')).toEqual([]), WAIT);
      // The sender cancelled it itself, so nothing about it comes back.
      expect((await kinds(bus.sender, 'sender')).filter(kind => kind !== 'receipt')).toEqual([]);
    } finally {
      await bus.stop();
    }
  });

  it('tells a session that already works on the request, and refuses its completion', async () => {
    const bus = await pair('accepted');
    try {
      const requestId = await bus.ask('long work');
      await bus.accept(requestId);
      await phase(bus.sender, requestId, 'accepted');
      expect(await cancel(bus.sender, requestId, 'no longer needed')).toMatchObject({ status: 'cancelled' });
      await vi.waitFor(async () => expect(await inbox(bus.target, 'worker')).toMatchObject([
        { envelope: { kind: 'event', eventType: 'cancelled', requestId, body: 'no longer needed' } },
      ]), WAIT);
      const late = await bus.complete(requestId, 'too late');
      expect(late.status).toBe(410);
      expect(await late.json()).toEqual({ error: 'no longer needed' });
      expect(await get(bus.target, '/accepted?harness=omp&session=worker')).toEqual({ items: [] });
      expect((await record(bus.sender, requestId))?.result).toBeUndefined();
    } finally {
      await bus.stop();
    }
  });

  // The hook reads the inbox, hands the request to the model, and only then accepts.
  it('tells a session that had read the request but not yet accepted it', async () => {
    const bus = await pair('read');
    try {
      const requestId = await bus.ask('read just before the cancel');
      expect(await kinds(bus.target, 'worker')).toEqual(['request']);
      await cancel(bus.sender, requestId, 'changed my mind');
      await vi.waitFor(async () => expect(await inbox(bus.target, 'worker')).toEqual([]), WAIT);
      // The accept is resent when its answer is lost; the notice comes once.
      for (let attempt = 0; attempt < 2; attempt++) expect((await bus.accept(requestId)).status).toBe(410);
      expect(await inbox(bus.target, 'worker')).toMatchObject([
        { envelope: { kind: 'event', eventType: 'cancelled', requestId, body: 'changed my mind', from: { machine: bus.sender.cfg.machine, session: 'sender' } } },
      ]);
      expect((await record(bus.sender, requestId))?.phase).toBe('cancelled');
    } finally {
      await bus.stop();
    }
  });

  it('leaves a completed request and its result alone', async () => {
    const bus = await pair('completed');
    try {
      const requestId = await bus.ask('quick work');
      await bus.accept(requestId);
      await bus.complete(requestId, 'the answer');
      await phase(bus.sender, requestId, 'completed');
      expect(await cancel(bus.sender, requestId)).toEqual({ ok: true, requestId, status: 'completed' });
      expect(await record(bus.sender, requestId)).toMatchObject({ phase: 'completed', result: 'the answer' });
      expect(await kinds(bus.sender, 'sender')).toContain('completed');
      // A cancel sent anyway would have reached the target before this request.
      const after = await bus.ask('after it');
      expect(await inbox(bus.target, 'worker')).toMatchObject([{ envelope: { kind: 'request', requestId: after } }]);
    } finally {
      await bus.stop();
    }
  });

  it('answers a second cancel like the first and tells the worker once', async () => {
    const bus = await pair('twice');
    try {
      const requestId = await bus.ask('cancelled twice');
      await bus.accept(requestId);
      await phase(bus.sender, requestId, 'accepted');
      expect(await cancel(bus.sender, requestId, 'first')).toMatchObject({ status: 'cancelled' });
      expect(await cancel(bus.sender, requestId, 'second')).toMatchObject({ status: 'cancelled' });
      const after = await bus.ask('after both');
      expect(await inbox(bus.target, 'worker')).toMatchObject([
        { envelope: { kind: 'event', eventType: 'cancelled', body: 'first' } },
        { envelope: { kind: 'request', requestId: after } },
      ]);
    } finally {
      await bus.stop();
    }
  });

  it('cancels a request whose target session has ended, or whose machine never answers', async () => {
    const bus = await pair('gone');
    const machine = `test-${unique('silent')}`;
    const raw = await CoralMqtt.connect(bus.sender.cfg, { clientId: unique('silent') });
    const short = await startDaemon(unique('gone-short'), { requestReceiptTimeoutMs: 4_000 });
    try {
      const ended = await bus.ask('its session ends');
      await post(bus.target, '/deregister', { harness: 'omp', session: 'worker' });
      await phase(bus.sender, ended, 'failed');
      expect(await cancel(bus.sender, ended)).toMatchObject({ status: 'failed' });

      await raw.publishRetained(presenceTopic(machine), 'online');
      await online(short, machine);
      const response = await post(short, '/request', { to: `${machine}/omp/@nobody`, body: 'anyone?', from: { harness: 'omp', session: 'sender' } });
      const { requestId } = await response.json() as { requestId: string };
      expect(await cancel(short, requestId)).toMatchObject({ status: 'cancelled' });
      // No deadline fails it later.
      await new Promise(resolve => setTimeout(resolve, 5_500));
      expect((await record(short, requestId))?.phase).toBe('cancelled');
      expect(await inbox(short, 'sender')).toEqual([]);
    } finally {
      await raw.publishRetained(presenceTopic(machine), null);
      await raw.end();
      await Promise.all([bus.stop(), short.stop()]);
    }
  }, 30_000);

  it('sends the cancel after a restart when the stopped corald could not', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'coral-cancel-'));
    const name = unique('restart-sender');
    let sender: Daemon = await startDaemon(name, { stateDir });
    const target = await startDaemon(unique('restart-target'));
    const original = CoralMqtt.prototype.publishQoS1;
    const spy = vi.spyOn(CoralMqtt.prototype, 'publishQoS1').mockImplementation(function (this: CoralMqtt, topic, payload, opts) {
      if ((JSON.parse(payload) as { kind: string }).kind === 'cancel') return new Promise<void>(() => {});
      return original.call(this, topic, payload, opts);
    });
    try {
      await post(sender, '/register', { harness: 'omp', session: 'sender' });
      await post(target, '/register', { harness: 'omp', session: 'worker' });
      await online(sender, target.cfg.machine);
      const response = await post(sender, '/request', { to: `${target.cfg.machine}/omp/@worker`, body: 'outlives corald', from: { harness: 'omp', session: 'sender' } });
      const { requestId } = await response.json() as { requestId: string };
      await phase(sender, requestId, 'queued');
      await post(target, '/accept', { harness: 'omp', session: 'worker', requestId });
      await phase(sender, requestId, 'accepted');
      await cancel(sender, requestId, 'before the restart');
      await sender.stop();
      expect(await kinds(target, 'worker')).toEqual([]);

      spy.mockRestore();
      sender = await startDaemon(name, { stateDir });
      await vi.waitFor(async () => expect(await inbox(target, 'worker')).toMatchObject([
        { envelope: { kind: 'event', eventType: 'cancelled', requestId, body: 'before the restart' } },
      ]), WAIT);
      expect((await record(sender, requestId))?.phase).toBe('cancelled');
      // Sent, so the next start does not send it again.
      await vi.waitFor(async () => expect((await record(sender, requestId))?.cancelPublishedAt).toBeTruthy(), WAIT);
    } finally {
      spy.mockRestore();
      await Promise.all([sender.stop(), target.stop()]);
      await rm(stateDir, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
    }
  }, 30_000);

  it('reaches a target that was down when the sender cancelled', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'coral-cancel-'));
    const name = unique('down-target');
    const sender = await startDaemon(unique('down-sender'));
    let target: Daemon = await startDaemon(name, { stateDir });
    try {
      await post(sender, '/register', { harness: 'omp', session: 'sender' });
      await post(target, '/register', { harness: 'omp', session: 'worker' });
      await online(sender, target.cfg.machine);
      const response = await post(sender, '/request', { to: `${target.cfg.machine}/omp/@worker`, body: 'queued over the restart', from: { harness: 'omp', session: 'sender' } });
      const { requestId } = await response.json() as { requestId: string };
      await phase(sender, requestId, 'queued');
      await target.stop();
      await cancel(sender, requestId);
      target = await startDaemon(name, { stateDir });
      await post(target, '/register', { harness: 'omp', session: 'worker' });
      await vi.waitFor(async () => expect(await inbox(target, 'worker')).toEqual([]), WAIT);
    } finally {
      await Promise.all([sender.stop(), target.stop()]);
      await rm(stateDir, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
    }
  }, 30_000);

  it('never sends a request that was cancelled before corald took it', async () => {
    const bus = await pair('unsent');
    try {
      const requestId = randomUUID();
      expect(await cancel(bus.sender, requestId)).toEqual({ ok: true, requestId, status: 'cancelled' });
      // The hook's first attempt, which it had given up on, arrives late.
      const late = await post(bus.sender, '/request', {
        to: `${bus.target.cfg.machine}/omp/@worker`, body: 'late', from: { harness: 'omp', session: 'sender' }, requestId,
      });
      expect(late.status).toBe(410);
      const after = await bus.ask('after it');
      expect(await inbox(bus.target, 'worker')).toMatchObject([{ envelope: { requestId: after } }]);
      expect((await post(bus.sender, '/cancel', { requestId: 'no-uuid' })).status).toBe(400);
    } finally {
      await bus.stop();
    }
  });

  it('steers the cancellation into the Hermes chat that took the request', async () => {
    const deliveries: string[] = [];
    let holdNext: Promise<void> | undefined;
    const gateway = createServer((request, response) => {
      let body = '';
      request.on('data', chunk => { body += chunk; });
      request.on('end', async () => {
        response.setHeader('content-type', 'application/json');
        if (!request.url?.endsWith('/deliver')) return void response.end(JSON.stringify({ sessions: [] }));
        deliveries.push((JSON.parse(body) as { message: string }).message);
        const hold = holdNext;
        holdNext = undefined;
        await hold;
        response.end(JSON.stringify({ mode: 'steer', accepted: true }));
      });
    });
    await new Promise<void>(resolve => gateway.listen(0, '127.0.0.1', resolve));
    const address = gateway.address();
    if (!address || typeof address === 'string') throw new Error('Hermes test server did not bind TCP');
    const sender = await startDaemon(unique('chat-sender'));
    const target = await startDaemon(unique('chat-target'), {
      hermesApiUrl: `http://127.0.0.1:${address.port}`, hermesApiKey: 'test-key', hermesSessionSyncMs: 0,
    });
    const ask = async (body: string): Promise<string> => {
      const response = await post(sender, '/request', { to: `${target.cfg.machine}/hermes/@HS-1`, body, from: { harness: 'omp', session: 'sender' } });
      return (await response.json() as { requestId: string }).requestId;
    };
    try {
      await post(sender, '/register', { harness: 'omp', session: 'sender' });
      await online(sender, target.cfg.machine);
      const accepted = await ask('accepted by the chat');
      await phase(sender, accepted, 'accepted');
      await cancel(sender, accepted, 'plans changed');
      await vi.waitFor(() => expect(deliveries).toHaveLength(2), WAIT);
      expect(deliveries[1]).toContain(`request #${accepted} cancelled`);
      expect(deliveries[1]).toMatch(/reason:\nplans changed\n<\/coral-untrusted>$/);

      // Cancelled while the gateway is still taking it: the chat gets the request and then the notice.
      let release = (): void => {};
      holdNext = new Promise(resolve => { release = resolve; });
      const midway = await ask('still being delivered');
      await vi.waitFor(() => expect(deliveries).toHaveLength(3), WAIT);
      await cancel(sender, midway);
      await vi.waitFor(() => expect(target.spool.terminalRequest('hermes:HS-1', midway)?.state).toBe('cancelled'), WAIT);
      release();
      await vi.waitFor(() => expect(deliveries).toHaveLength(4), WAIT);
      expect(deliveries[3]).toContain(`request #${midway} cancelled`);
    } finally {
      await Promise.all([sender.stop(), target.stop()]);
      await new Promise<void>(resolve => { gateway.close(() => resolve()); gateway.closeAllConnections(); });
    }
  }, 30_000);

  it('ends the turn of a cancelled Hermes persona and never starts one that waits behind it', async () => {
    const turns: string[] = [];
    let dropped = 0;
    const gateway = createServer((request, response) => {
      let body = '';
      request.on('data', chunk => { body += chunk; });
      request.on('end', () => {
        if (!request.url?.endsWith('/v1/chat/completions')) return void response.end(JSON.stringify({ sessions: [] }));
        turns.push((JSON.parse(body) as { messages: Array<{ content: string }> }).messages.at(-1)!.content);
        // A turn at work: the stream stays open until the client leaves, which ends it in Hermes.
        response.writeHead(200, { 'content-type': 'text/event-stream' });
        response.write(': working\n\n');
        response.on('close', () => { dropped += 1; });
      });
    });
    await new Promise<void>(resolve => gateway.listen(0, '127.0.0.1', resolve));
    const address = gateway.address();
    if (!address || typeof address === 'string') throw new Error('Hermes test server did not bind TCP');
    const hermesHome = mkdtempSync(join(tmpdir(), 'coral-hermes-'));
    const sender = await startDaemon(unique('persona-sender'));
    const target = await startDaemon(unique('persona-target'), {
      hermesHome, hermesApiUrl: `http://127.0.0.1:${address.port}`, hermesApiKey: 'test-key', hermesSessionSyncMs: 0,
    });
    const ask = async (body: string): Promise<string> => {
      const response = await post(sender, '/request', { to: `${target.cfg.machine}/hermes/default`, body, from: { harness: 'omp', session: 'sender' } });
      return (await response.json() as { requestId: string }).requestId;
    };
    try {
      await post(sender, '/register', { harness: 'omp', session: 'sender' });
      await online(sender, target.cfg.machine);
      const running = await ask('the running turn');
      await vi.waitFor(() => expect(turns).toHaveLength(1), WAIT);
      const waiting = await ask('the waiting turn');
      await phase(sender, waiting, 'accepted');
      await cancel(sender, waiting);
      await vi.waitFor(() => expect(target.spool.terminalRequest('hermes:*', waiting)?.state).toBe('cancelled'), WAIT);
      await cancel(sender, running);
      await vi.waitFor(() => expect(dropped).toBe(1), WAIT);
      const next = await ask('the next turn');
      await vi.waitFor(() => expect(turns).toHaveLength(2), WAIT);
      expect(turns[1]).toContain('the next turn');
      await cancel(sender, next);
    } finally {
      await Promise.all([sender.stop(), target.stop()]);
      await new Promise<void>(resolve => { gateway.close(() => resolve()); gateway.closeAllConnections(); });
      await rm(hermesHome, { recursive: true, force: true, maxRetries: 10, retryDelay: 100 });
    }
  }, 30_000);

  it('answers a register with the requests the session still waits for, for its job list', async () => {
    const bus = await pair('open');
    try {
      const open = await bus.ask('still open');
      const done = await bus.ask('cancelled already');
      await cancel(bus.sender, done);
      const register = async (body: Record<string, unknown>) =>
        (await post(bus.sender, '/register', { harness: 'omp', session: 'sender', ...body })).json() as Promise<{ openRequests?: unknown }>;
      expect((await register({ jobs: true })).openRequests).toEqual([
        { requestId: open, to: `${bus.target.cfg.machine}/omp/@worker`, body: 'still open' },
      ]);
      expect(await register({})).not.toHaveProperty('openRequests');
    } finally {
      await bus.stop();
    }
  });
});
