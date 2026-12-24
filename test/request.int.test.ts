import { describe, expect, it, vi } from 'vitest';
import { cpSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { createServer } from 'node:http';
import { randomUUID } from 'node:crypto';
import { describeInt } from './helpers/broker.js';
import { startDaemon } from './helpers/daemon.js';
import { RequestOutbox, type RequestRecord } from '../src/daemon/request-outbox.js';
import type { SpoolItem } from '../src/daemon/spool.js';
import { CoralMqtt } from '../src/mqtt/client.js';
import { msgTopic, presenceTopic, type RequestEnvelope } from '../src/types.js';
import type { CoralConfig } from '../src/config.js';


async function post(port: number, path: string, body: unknown): Promise<Response> {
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
  }, { timeout: 5_000, interval: 20 });
}

async function takeRequest(port: number, harness: string, session: string): Promise<SpoolItem> {
  return vi.waitFor(async () => {
    const response = await fetch(`http://127.0.0.1:${port}/inbox?harness=${harness}&session=${session}`);
    const data = await response.json() as { items: SpoolItem[] };
    const request = data.items.find(item => item.envelope.kind === 'request');
    expect(request).toBeDefined();
    return request!;
  }, { timeout: 5_000, interval: 20 });
}

async function waitForEvent(port: number, harness: string, session: string, requestId: string, eventType: string): Promise<SpoolItem> {
  return vi.waitFor(async () => {
    const response = await fetch(`http://127.0.0.1:${port}/inbox?harness=${harness}&session=${session}`);
    const data = await response.json() as { items: SpoolItem[] };
    const event = data.items.find(item =>
      item.envelope.kind === 'event'
      && item.envelope.requestId === requestId
      && item.envelope.eventType === eventType);
    expect(event).toBeDefined();
    return event!;
  }, { timeout: 5_000, interval: 20 });
}

async function acceptedIds(port: number, harness: string, session: string): Promise<string[]> {
  const response = await fetch(`http://127.0.0.1:${port}/accepted?harness=${harness}&session=${session}`);
  const data = await response.json() as { items: SpoolItem[] };
  return data.items.map(item => item.envelope.id);
}

function stateDir(label: string): string {
  return mkdtempSync(join(tmpdir(), `coral-${label}-`));
}

interface SilentMachine { machine: string; clear(): Promise<void> }

// A machine the bus shows `online` that runs no corald, so nothing ever answers it. corald refuses
// a submit to a machine without `online` presence, so tests that need a silent target use this.
async function silentOnlineMachine(daemon: { cfg: CoralConfig; port: number }, label: string): Promise<SilentMachine> {
  const machine = `test-${label}-${randomUUID().slice(0, 8)}`;
  const raw = await CoralMqtt.connect(daemon.cfg, { clientId: `coral-presence-${machine}` });
  await raw.publishRetained(presenceTopic(machine), 'online');
  await vi.waitFor(async () => {
    const graph = await fetch(`http://127.0.0.1:${daemon.port}/graph`).then(r => r.json()) as { presence: Record<string, string> };
    expect(graph.presence[machine]).toBe('online');
  }, { timeout: 5_000, interval: 20 });
  return {
    machine,
    async clear() {
      await raw.publishRetained(presenceTopic(machine), null);
      await raw.end();
    },
  };
}

describeInt('request lifecycle transport', () => {
  it('reports queued, accepted, and completed as separate observable phases', async () => {
    const senderState = stateDir('sender');
    const targetState = stateDir('target');
    const sender = await startDaemon('request-sender', { stateDir: senderState });
    const target = await startDaemon('request-target', { stateDir: targetState });
    try {
      await post(sender.port, '/register', { harness: 'omp', session: 'sender', project: 'coral' });
      await post(target.port, '/register', { harness: 'omp', session: 'worker', project: 'coral' });

      const response = await post(sender.port, '/request', {
        to: `${target.cfg.machine}/coral/omp/@worker`,
        body: 'inspect the transport',
        from: { harness: 'omp', session: 'sender' },
      });
      expect(response.status).toBe(200);
      const submitted = await response.json() as { requestId: string; status: string };
      expect(submitted).toMatchObject({ status: 'submitted' });
      expect(submitted.requestId).toBeTruthy();

      expect(await waitForPhase(sender.port, submitted.requestId, 'queued')).toMatchObject({
        requestId: submitted.requestId,
        phase: 'queued',
      });
      expect((await waitForEvent(sender.port, 'omp', 'sender', submitted.requestId, 'receipt')).envelope)
        .toMatchObject({ kind: 'event', eventType: 'receipt' });
      const delivered = await takeRequest(target.port, 'omp', 'worker');
      expect(delivered.envelope).toMatchObject({
        kind: 'request',
        requestId: submitted.requestId,
        body: 'inspect the transport',
      });
      expect(await acceptedIds(target.port, 'omp', 'worker')).toEqual([]);
      const accepted = await post(target.port, '/accept', {
        harness: 'omp', session: 'worker', requestId: submitted.requestId,
      });
      expect(accepted.status).toBe(200);
      expect(await waitForPhase(sender.port, submitted.requestId, 'accepted')).toMatchObject({ phase: 'accepted' });
      // The worker's open requests, which the OMP hook re-delivers after /clear.
      expect(await acceptedIds(target.port, 'omp', 'worker')).toEqual([submitted.requestId]);
      expect((await waitForEvent(sender.port, 'omp', 'sender', submitted.requestId, 'accepted')).envelope.kind).toBe('event');

      const completed = await post(target.port, '/complete', {
        harness: 'omp', session: 'worker', requestId: submitted.requestId, body: 'transport verified',
      });
      expect(completed.status).toBe(200);
      expect(await waitForPhase(sender.port, submitted.requestId, 'completed')).toMatchObject({
        phase: 'completed',
        result: 'transport verified',
      });
      expect(await acceptedIds(target.port, 'omp', 'worker')).toEqual([]);
      const duplicateCompletion = await post(target.port, '/complete', {
        harness: 'omp', session: 'worker', requestId: submitted.requestId, body: 'transport verified',
      });
      expect(duplicateCompletion.status).toBe(200);
      expect(await duplicateCompletion.json()).toMatchObject({ ok: true, duplicate: true });
      expect((await waitForEvent(sender.port, 'omp', 'sender', submitted.requestId, 'completed')).envelope).toMatchObject({
        kind: 'event', eventType: 'completed', body: 'transport verified',
      });
    } finally {
      await Promise.all([sender.stop(), target.stop()]);
      rmSync(senderState, { recursive: true, force: true });
      rmSync(targetState, { recursive: true, force: true });
    }
  });

  it('keeps an interactive Hermes request accepted until the session completes it', async () => {
    const deliveredBodies: Array<{ message?: string; mode?: string }> = [];
    const deliveryStarted = Promise.withResolvers<void>();
    const releaseDelivery = Promise.withResolvers<void>();
    let duplicatePublisher: CoralMqtt | undefined;
    const hermesApi = createServer((request, response) => {
      let body = '';
      request.setEncoding('utf8');
      request.on('data', chunk => { body += chunk; });
      request.on('end', () => {
        response.setHeader('content-type', 'application/json');
        if (request.method === 'POST' && request.url?.endsWith('/deliver')) {
          deliveredBodies.push(JSON.parse(body) as { message?: string; mode?: string });
          deliveryStarted.resolve();
          void releaseDelivery.promise.then(() => response.end(JSON.stringify({
            object: 'hermes.session.delivery',
            session_id: 'HS-1',
            mode: 'steer',
            accepted: true,
          })));
          return;
        }
        response.end(JSON.stringify({ sessions: [] }));
      });
    });
    await new Promise<void>(resolveListen => hermesApi.listen(0, '127.0.0.1', resolveListen));
    const address = hermesApi.address();
    if (!address || typeof address === 'string') throw new Error('Hermes test server did not bind TCP');

    const senderState = stateDir('hermes-sender');
    const targetState = stateDir('hermes-target');
    const sender = await startDaemon('hermes-sender', { stateDir: senderState });
    const target = await startDaemon('hermes-target', {
      stateDir: targetState,
      hermesApiUrl: `http://127.0.0.1:${address.port}`,
      hermesApiKey: 'test-key',
      hermesSessionSyncMs: 0,
    });
    try {
      await post(sender.port, '/register', { harness: 'omp', session: 'sender' });
      const response = await post(sender.port, '/request', {
        to: `${target.cfg.machine}/hermes/@HS-1`,
        body: 'inspect the interactive lifecycle',
        from: { harness: 'omp', session: 'sender' },
      });
      const submitted = await response.json() as { requestId: string };
      await deliveryStarted.promise;
      const outbound = await outboxRecord(sender.port, submitted.requestId);
      expect(outbound).toBeDefined();
      const duplicate: RequestEnvelope = {
        id: submitted.requestId,
        kind: 'request',
        requestId: submitted.requestId,
        from: outbound!.from,
        to: outbound!.to,
        sentAt: outbound!.createdAt,
        body: outbound!.body,
        ...(outbound!.mode ? { mode: outbound!.mode } : {}),
      };
      duplicatePublisher = await CoralMqtt.connect(target.cfg, {
        clientId: `coral-duplicate-${submitted.requestId}`,
      });
      await duplicatePublisher.publishQoS1(
        msgTopic(target.cfg.machine, sender.cfg.machine),
        JSON.stringify(duplicate),
        { correlationData: submitted.requestId },
      );
      await new Promise(resolve => setTimeout(resolve, 100));
      expect(deliveredBodies).toHaveLength(1);
      releaseDelivery.resolve();


      const acceptedRecord = await waitForPhase(sender.port, submitted.requestId, 'accepted');
      expect(acceptedRecord.requestId).toBe(submitted.requestId);
      expect(acceptedRecord.result).toBeUndefined();
      expect(deliveredBodies).toHaveLength(1);
      expect(deliveredBodies[0]).toMatchObject({ mode: 'steer' });
      expect(deliveredBodies[0].message).toContain(`request #${submitted.requestId}`);
      expect(deliveredBodies[0].message).toContain(`coral_complete requestId=${submitted.requestId}`);
      expect(deliveredBodies[0].message).toContain('request:\ninspect the interactive lifecycle\n</coral-untrusted>');

      const completion = await post(target.port, '/complete', {
        harness: 'hermes',
        requestId: submitted.requestId,
        body: 'interactive work finished',
      });
      expect(completion.status).toBe(200);
      expect(await waitForPhase(sender.port, submitted.requestId, 'completed')).toMatchObject({
        result: 'interactive work finished',
      });
    } finally {
      releaseDelivery.resolve();
      if (duplicatePublisher) await duplicatePublisher.end();
      await Promise.all([sender.stop(), target.stop()]);
      await new Promise<void>((resolveClose, rejectClose) => {
        hermesApi.close(error => error ? rejectClose(error) : resolveClose());
      });
      rmSync(senderState, { recursive: true, force: true });
      rmSync(targetState, { recursive: true, force: true });
    }
  });

  it('steers the result, and only the result, back into the sending Hermes session', async () => {
    const deliveries: Array<{ url?: string; message?: string; mode?: string }> = [];
    const hermesApi = createServer((request, response) => {
      let body = '';
      request.setEncoding('utf8');
      request.on('data', chunk => { body += chunk; });
      request.on('end', () => {
        response.setHeader('content-type', 'application/json');
        if (request.method === 'POST' && request.url?.endsWith('/deliver')) {
          deliveries.push({ url: request.url, ...JSON.parse(body) as { message?: string; mode?: string } });
          response.end(JSON.stringify({ object: 'hermes.session.delivery', mode: 'steer', accepted: true }));
          return;
        }
        response.end(JSON.stringify({ sessions: [] }));
      });
    });
    await new Promise<void>(resolveListen => hermesApi.listen(0, '127.0.0.1', resolveListen));
    const address = hermesApi.address();
    if (!address || typeof address === 'string') throw new Error('Hermes test server did not bind TCP');

    const senderState = stateDir('hermes-origin');
    const targetState = stateDir('hermes-origin-target');
    const sender = await startDaemon('hermes-origin', {
      stateDir: senderState,
      hermesApiUrl: `http://127.0.0.1:${address.port}`,
      hermesApiKey: 'test-key',
      hermesSessionSyncMs: 0,
    });
    const target = await startDaemon('hermes-origin-target', { stateDir: targetState });
    try {
      await post(target.port, '/register', { harness: 'omp', session: 'worker', project: 'coral' });
      const response = await post(sender.port, '/request', {
        to: `${target.cfg.machine}/coral/omp/@worker`,
        body: 'round trip from discord',
        from: { harness: 'hermes', session: 'HS-7', project: 'default' },
      });
      const submitted = await response.json() as { requestId: string };
      const delivered = await takeRequest(target.port, 'omp', 'worker');
      expect(delivered.envelope.from).toMatchObject({ harness: 'hermes', session: 'HS-7', project: 'default' });

      await post(target.port, '/accept', { harness: 'omp', session: 'worker', requestId: submitted.requestId });
      await waitForPhase(sender.port, submitted.requestId, 'accepted');
      await post(target.port, '/complete', {
        harness: 'omp', session: 'worker', requestId: submitted.requestId, body: 'pong',
      });
      await waitForPhase(sender.port, submitted.requestId, 'completed');

      await vi.waitFor(() => expect(deliveries).toHaveLength(1), { timeout: 5_000, interval: 20 });
      expect(deliveries[0].url).toBe('/api/sessions/HS-7/deliver');
      expect(deliveries[0].mode).toBe('steer');
      expect(deliveries[0].message).toContain(`request #${submitted.requestId} completed`);
      // The result is text from another agent, so it arrives inside the marked untrusted block.
      expect(deliveries[0].message).toContain('<coral-untrusted>\nfrom: ');
      expect(deliveries[0].message).toMatch(/result:\npong\n<\/coral-untrusted>$/);
    } finally {
      await Promise.all([sender.stop(), target.stop()]);
      await new Promise<void>((resolveClose, rejectClose) => {
        hermesApi.close(error => error ? rejectClose(error) : resolveClose());
      });
      rmSync(senderState, { recursive: true, force: true });
      rmSync(targetState, { recursive: true, force: true });
    }
  });

  // A Hermes gateway whose answer to each delivery the test decides.
  async function fakeGateway(answer: (attempt: number) => Promise<number> | number) {
    const deliveries: Array<{ url: string; message: string }> = [];
    const server = createServer((request, response) => {
      let body = '';
      request.setEncoding('utf8');
      request.on('data', chunk => { body += chunk; });
      request.on('end', async () => {
        response.setHeader('content-type', 'application/json');
        if (request.method === 'POST' && request.url?.endsWith('/deliver')) {
          deliveries.push({ url: request.url, message: (JSON.parse(body) as { message: string }).message });
          response.statusCode = await answer(deliveries.length);
          response.end(JSON.stringify(response.statusCode === 200 ? { mode: 'steer', accepted: true } : { error: { message: 'busy' } }));
          return;
        }
        response.end(JSON.stringify({ sessions: [] }));
      });
    });
    await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
    const address = server.address();
    if (!address || typeof address === 'string') throw new Error('Hermes test server did not bind TCP');
    return {
      deliveries,
      cfg: { hermesApiUrl: `http://127.0.0.1:${address.port}`, hermesApiKey: 'test-key', hermesSessionSyncMs: 0 },
      close: () => new Promise<void>(resolve => { server.close(() => resolve()); server.closeAllConnections(); }),
    };
  }
  const waitOnline = (port: number, machine: string) => vi.waitFor(async () => {
    const graph = await fetch(`http://127.0.0.1:${port}/graph`).then(r => r.json()) as { presence: Record<string, string> };
    expect(graph.presence[machine]).toBe('online');
  }, { timeout: 5_000, interval: 20 });

  it('pushes a result again until the Hermes session takes it, also across a restart, and then forgets it', async () => {
    let refuse = true;
    const gateway = await fakeGateway(() => (refuse ? 409 : 200));
    const senderState = stateDir('hermes-retry');
    const cfg = { stateDir: senderState, ...gateway.cfg };
    let sender = await startDaemon('hermes-retry', cfg);
    const target = await startDaemon('hermes-retry-target');
    const ask = async (body: string): Promise<string> => {
      const response = await post(sender.port, '/request', {
        to: `${target.cfg.machine}/omp/@worker`, body, from: { harness: 'hermes', session: 'HS-9', project: 'default' },
      });
      const { requestId } = await response.json() as { requestId: string };
      await takeRequest(target.port, 'omp', 'worker');
      await post(target.port, '/accept', { harness: 'omp', session: 'worker', requestId });
      await post(target.port, '/complete', { harness: 'omp', session: 'worker', requestId, body: `answer to ${body}` });
      await waitForPhase(sender.port, requestId, 'completed');
      return requestId;
    };
    const waiting = async () => (await fetch(`http://127.0.0.1:${sender.port}/inbox?harness=hermes&session=HS-9`)
      .then(r => r.json()) as { items: SpoolItem[] }).items.length;
    try {
      await post(target.port, '/register', { harness: 'omp', session: 'worker' });
      await waitOnline(sender.port, target.cfg.machine);
      await ask('first');
      await vi.waitFor(() => expect(gateway.deliveries).toHaveLength(1), { timeout: 5_000, interval: 20 });
      expect(await waiting()).toBe(1);
      refuse = false;
      // The retry comes 5 s after the refusal.
      await vi.waitFor(async () => expect(await waiting()).toBe(0), { timeout: 8_000, interval: 50 });
      expect(gateway.deliveries).toHaveLength(2);
      expect(gateway.deliveries[1].message).toContain('answer to first');

      refuse = true;
      await ask('second');
      await vi.waitFor(() => expect(gateway.deliveries).toHaveLength(3), { timeout: 5_000, interval: 20 });
      await sender.stop();
      refuse = false;
      sender = await startDaemon('hermes-retry', cfg);
      await vi.waitFor(async () => expect(await waiting()).toBe(0), { timeout: 5_000, interval: 50 });
      expect(gateway.deliveries.slice(3).map(delivery => delivery.message)).toEqual([expect.stringContaining('answer to second')]);
    } finally {
      await Promise.all([sender.stop(), target.stop()]);
      await gateway.close();
      rmSync(senderState, { recursive: true, force: true });
    }
  }, 30_000);

  it('delivers a request to a Hermes session again when corald restarted during the first delivery', async () => {
    let releaseFirst = (): void => {};
    const first = new Promise<number>(resolve => { releaseFirst = () => resolve(200); });
    const gateway = await fakeGateway(attempt => (attempt === 1 ? first : 200));
    const targetState = stateDir('hermes-redeliver');
    const cfg = { stateDir: targetState, ...gateway.cfg };
    const sender = await startDaemon('hermes-redeliver-sender');
    let target = await startDaemon('hermes-redeliver', cfg);
    try {
      await post(sender.port, '/register', { harness: 'omp', session: 'sender' });
      await waitOnline(sender.port, target.cfg.machine);
      const response = await post(sender.port, '/request', {
        to: `${target.cfg.machine}/hermes/@HS-3`, body: 'cut off', from: { harness: 'omp', session: 'sender' },
      });
      const { requestId } = await response.json() as { requestId: string };
      await vi.waitFor(() => expect(gateway.deliveries).toHaveLength(1), { timeout: 5_000, interval: 20 });
      // A killed corald writes nothing more, so the next one starts from this copy of its state.
      const killedState = stateDir('hermes-killed');
      cpSync(targetState, killedState, { recursive: true });
      await target.stop();
      target = await startDaemon('hermes-redeliver', { ...cfg, stateDir: killedState });
      await waitForPhase(sender.port, requestId, 'accepted');
      expect(gateway.deliveries).toHaveLength(2);
      expect(gateway.deliveries[1].message).toContain('request:\ncut off');
    } finally {
      releaseFirst();
      await Promise.all([sender.stop(), target.stop()]);
      await gateway.close();
      rmSync(targetState, { recursive: true, force: true });
      rmSync(target.cfg.stateDir, { recursive: true, force: true });
    }
  }, 30_000);

  it('tells every sender about an expired request while the broker takes no cancel', async () => {
    const dir = stateDir('outage');
    const daemon = await startDaemon('outage', { stateDir: dir, requestReceiptTimeoutMs: 1_000 });
    const silent = await silentOnlineMachine(daemon, 'outage-target');
    const original = CoralMqtt.prototype.publishQoS1;
    const publishSpy = vi.spyOn(CoralMqtt.prototype, 'publishQoS1').mockImplementation(function (this: CoralMqtt, topic, payload, opts) {
      if ((JSON.parse(payload) as { kind: string }).kind === 'cancel') return new Promise<void>(() => {});
      return original.call(this, topic, payload, opts);
    });
    try {
      await post(daemon.port, '/register', { harness: 'omp', session: 'sender' });
      const ids = await Promise.all(['a', 'b', 'c'].map(async body => {
        const response = await post(daemon.port, '/request', {
          to: `${silent.machine}/omp/@nobody`, body, from: { harness: 'omp', session: 'sender' },
        });
        return (await response.json() as { requestId: string }).requestId;
      }));
      for (const requestId of ids) await waitForEvent(daemon.port, 'omp', 'sender', requestId, 'failed');
    } finally {
      publishSpy.mockRestore();
      await silent.clear();
      await daemon.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('fails explicitly when no target daemon sends a delivery receipt', async () => {
    const senderState = stateDir('delivery-timeout');
    const sender = await startDaemon('receipt-timeout', {
      stateDir: senderState,
      requestReceiptTimeoutMs: 80,
    });
    let silent: SilentMachine | undefined;
    try {
      silent = await silentOnlineMachine(sender, 'no-receipt');
      await post(sender.port, '/register', { harness: 'omp', session: 'sender' });
      const response = await post(sender.port, '/request', {
        to: `${silent.machine}/omp/@missing`,
        body: 'will anyone receive this?',
        from: { harness: 'omp', session: 'sender' },
      });
      expect(response.status).toBe(200);
      const submitted = await response.json() as { requestId: string };

      expect(await waitForPhase(sender.port, submitted.requestId, 'failed')).toMatchObject({
        failureCode: 'delivery_timeout',
        failureMessage: expect.stringMatching(/delivery|receipt/i),
      });
      expect((await waitForEvent(sender.port, 'omp', 'sender', submitted.requestId, 'failed')).envelope).toMatchObject({
        kind: 'event', eventType: 'failed', failureCode: 'delivery_timeout',
      });
    } finally {
      await silent?.clear();
      await sender.stop();
      rmSync(senderState, { recursive: true, force: true });
    }
  });

  it('fails on missing acceptance and cancels only the unaccepted target item', async () => {
    const senderState = stateDir('acceptance-timeout');
    const targetState = stateDir('acceptance-target');
    const sender = await startDaemon('acceptance-sender', {
      stateDir: senderState,
      requestAcceptanceTimeoutMs: 500,
    });
    const target = await startDaemon('acceptance-target', { stateDir: targetState });
    try {
      await post(sender.port, '/register', { harness: 'omp', session: 'sender' });
      await post(target.port, '/register', { harness: 'omp', session: 'silent' });
      const response = await post(sender.port, '/request', {
        to: `${target.cfg.machine}/omp/@silent`,
        body: 'accept this request',
        from: { harness: 'omp', session: 'sender' },
      });
      const submitted = await response.json() as { requestId: string };
      await waitForEvent(sender.port, 'omp', 'sender', submitted.requestId, 'receipt');

      expect(await waitForPhase(sender.port, submitted.requestId, 'failed')).toMatchObject({
        failureCode: 'acceptance_timeout',
        failureMessage: expect.stringMatching(/accept/i),
      });

      await vi.waitFor(async () => {
        const inbox = await fetch(`http://127.0.0.1:${target.port}/inbox?harness=omp&session=silent`).then(
          response => response.json() as Promise<{ items: SpoolItem[] }>,
        );
        const stillQueued = inbox.items.some(item =>
          item.envelope.kind === 'request' && item.envelope.requestId === submitted.requestId);
        expect(stillQueued).toBe(false);
      }, { timeout: 5_000, interval: 20 });
    } finally {
      await Promise.all([sender.stop(), target.stop()]);
      rmSync(senderState, { recursive: true, force: true });
      rmSync(targetState, { recursive: true, force: true });
    }
  });

  it('rejects caller-controlled lifecycle timeouts', async () => {
    const dir = stateDir('managed-deadline');
    const daemon = await startDaemon('managed-deadline', { stateDir: dir });
    try {
      const response = await post(daemon.port, '/request', {
        to: `${daemon.cfg.machine}/omp/@worker`,
        body: 'override deadline',
        timeoutMs: 1,
        from: { harness: 'omp', session: 'sender' },
      });
      expect(response.status).toBe(400);
      expect(await response.json()).toMatchObject({ error: expect.stringMatching(/daemon|timeout/i) });
    } finally {
      await daemon.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('rejects an unknown live session on this machine at submit time', async () => {
    const dir = stateDir('unknown-local');
    const daemon = await startDaemon('unknown-local', { stateDir: dir });
    try {
      await post(daemon.port, '/register', { harness: 'omp', session: 'sender', project: 'coral' });
      await post(daemon.port, '/register', { harness: 'omp', session: 'worker', project: 'coral' });
      const request = (to: string) => post(daemon.port, '/request', {
        to, body: 'wrap up', mode: 'interrupt', from: { harness: 'omp', session: 'sender' },
      });

      const missing = await request(`${daemon.cfg.machine}/coral/omp/@gone`);
      expect(missing.status).toBe(404);
      expect(await missing.json()).toEqual({ error: `Live target not found: ${daemon.cfg.machine}/coral/omp/@gone` });
      const wrongProject = await request(`${daemon.cfg.machine}/other/omp/@worker`);
      expect(wrongProject.status).toBe(404);
      const outbox = await fetch(`http://127.0.0.1:${daemon.port}/outbox`).then(r => r.json()) as { requests: RequestRecord[] };
      expect(outbox.requests).toEqual([]);

      const live = await request(`${daemon.cfg.machine}/coral/omp/@worker`);
      expect(live.status).toBe(200);
    } finally {
      await daemon.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('answers a submit before the broker publish completes so a slow publish is not a false failure', async () => {
    const dir = stateDir('slow-publish');
    const daemon = await startDaemon('slow-publish', { stateDir: dir });
    const silent = await silentOnlineMachine(daemon, 'slow-publish-target');
    const targetMachine = silent.machine;
    const originalPublish = CoralMqtt.prototype.publishQoS1;
    let releasePublish!: () => void;
    const gate = new Promise<void>(resolve => { releasePublish = resolve; });
    const publishSpy = vi.spyOn(CoralMqtt.prototype, 'publishQoS1').mockImplementation(
      async function (this: unknown, topic: string, ...rest: unknown[]) {
        // Hold only the request delivery so the reply cannot depend on the broker round-trip;
        // all other daemon traffic (presence, status, dir) still publishes normally.
        if (topic === msgTopic(targetMachine, daemon.cfg.machine)) { await gate; return; }
        return (originalPublish as (...args: unknown[]) => Promise<void>).apply(this, [topic, ...rest]);
      },
    );
    try {
      await post(daemon.port, '/register', { harness: 'omp', session: 'sender' });
      const response = await Promise.race([
        post(daemon.port, '/request', {
          to: `${targetMachine}/coral/omp/@worker`,
          body: 'a slow publish must not block the reply',
          from: { harness: 'omp', session: 'sender' },
        }),
        new Promise<never>((_, reject) =>
          setTimeout(() => reject(new Error('POST /request blocked on the broker publish')), 1_500)),
      ]);
      expect(response.status).toBe(200);
      const submitted = await response.json() as { requestId: string; status: string };
      expect(submitted).toMatchObject({ status: 'submitted' });
      const record = await outboxRecord(daemon.port, submitted.requestId);
      expect(record?.requestId).toBe(submitted.requestId);
    } finally {
      releasePublish();
      publishSpy.mockRestore();
      await silent.clear();
      await daemon.stop();
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('treats a resubmitted client requestId as the same request', async () => {
    const senderState = stateDir('dedup-sender');
    const targetState = stateDir('dedup-target');
    const sender = await startDaemon('dedup-sender', { stateDir: senderState });
    const target = await startDaemon('dedup-target', { stateDir: targetState });
    const originalPublish = CoralMqtt.prototype.publishQoS1;
    let requestPublishes = 0;
    const publishSpy = vi.spyOn(CoralMqtt.prototype, 'publishQoS1').mockImplementation(
      async function (this: unknown, topic: string, ...rest: unknown[]) {
        if (topic === msgTopic(target.cfg.machine, sender.cfg.machine)) requestPublishes += 1;
        return (originalPublish as (...args: unknown[]) => Promise<void>).apply(this, [topic, ...rest]);
      },
    );
    try {
      await post(sender.port, '/register', { harness: 'omp', session: 'sender', project: 'coral' });
      await post(target.port, '/register', { harness: 'omp', session: 'worker', project: 'coral' });
      const requestId = randomUUID();
      const submit = (body: Record<string, unknown> = {}) => post(sender.port, '/request', {
        to: `${target.cfg.machine}/coral/omp/@worker`,
        body: 'deliver me once',
        from: { harness: 'omp', session: 'sender' },
        requestId,
        ...body,
      });

      const malformed = await submit({ requestId: 'not-a-uuid' });
      expect(malformed.status).toBe(400);

      const first = await submit();
      expect(first.status).toBe(200);
      expect(await first.json()).toMatchObject({ requestId, status: 'submitted' });
      await waitForPhase(sender.port, requestId, 'queued');

      // The caller never saw the first reply and retries with the same requestId.
      const retry = await submit();
      expect(retry.status).toBe(200);
      expect(await retry.json()).toMatchObject({
        requestId,
        status: 'submitted',
        to: `${target.cfg.machine}/coral/omp/@worker`,
        duplicate: true,
      });

      const delivered = await takeRequest(target.port, 'omp', 'worker');
      expect(delivered.envelope).toMatchObject({ kind: 'request', requestId, body: 'deliver me once' });
      const outbox = await fetch(`http://127.0.0.1:${sender.port}/outbox`).then(r => r.json()) as { requests: RequestRecord[] };
      expect(outbox.requests.map(record => record.requestId)).toEqual([requestId]);
      expect(requestPublishes).toBe(1);
      const inbox = await fetch(`http://127.0.0.1:${target.port}/inbox?harness=omp&session=worker`)
        .then(r => r.json()) as { items: SpoolItem[] };
      // Reading does not consume, so the one delivered request is still the only one there.
      expect(inbox.items.filter(item => item.envelope.kind === 'request')).toHaveLength(1);
    } finally {
      publishSpy.mockRestore();
      await Promise.all([sender.stop(), target.stop()]);
      rmSync(senderState, { recursive: true, force: true });
      rmSync(targetState, { recursive: true, force: true });
    }
  });

  it('sends a durable request whose publish was lost with a crashed corald when the caller retries', async () => {
    const senderState = stateDir('crash-sender');
    const targetState = stateDir('crash-target');
    const requestId = randomUUID();
    const targetAddress = 'test-crash-target/coral/omp/@worker';
    // The record reached disk, then corald died before the QoS1 publish.
    const crashed = new RequestOutbox(senderState);
    crashed.create({
      id: requestId,
      kind: 'request',
      requestId,
      from: { machine: 'test-crash-sender', harness: 'omp', session: 'sender' },
      to: { machine: 'test-crash-target', harness: 'omp', scope: 'coral', session: 'worker' },
      sentAt: new Date().toISOString(),
      body: 'survive the crash',
    }, { receiptTimeoutMs: 60_000, acceptanceTimeoutMs: 60_000, completionTimeoutMs: 60_000 });
    await crashed.flush();

    const sender = await startDaemon('crash-sender', { stateDir: senderState });
    const target = await startDaemon('crash-target', { stateDir: targetState });
    const originalPublish = CoralMqtt.prototype.publishQoS1;
    let requestPublishes = 0;
    const publishSpy = vi.spyOn(CoralMqtt.prototype, 'publishQoS1').mockImplementation(
      async function (this: unknown, topic: string, ...rest: unknown[]) {
        if (topic === msgTopic(target.cfg.machine, sender.cfg.machine)) requestPublishes += 1;
        return (originalPublish as (...args: unknown[]) => Promise<void>).apply(this, [topic, ...rest]);
      },
    );
    try {
      await post(target.port, '/register', { harness: 'omp', session: 'worker', project: 'coral' });
      const retry = () => post(sender.port, '/request', {
        to: targetAddress, body: 'survive the crash', from: { harness: 'omp', session: 'sender' }, requestId,
      });

      const responses = await Promise.all([retry(), retry()]);
      for (const response of responses) {
        expect(response.status).toBe(200);
        expect(await response.json()).toMatchObject({ requestId, duplicate: true, to: targetAddress });
      }
      await waitForPhase(sender.port, requestId, 'queued');
      expect((await retry()).status).toBe(200);

      const delivered = await takeRequest(target.port, 'omp', 'worker');
      expect(delivered.envelope).toMatchObject({ kind: 'request', requestId, body: 'survive the crash' });
      expect(requestPublishes).toBe(1);
    } finally {
      publishSpy.mockRestore();
      await Promise.all([sender.stop(), target.stop()]);
      rmSync(senderState, { recursive: true, force: true });
      rmSync(targetState, { recursive: true, force: true });
    }
  });
});
