import { expect, it, vi } from 'vitest';
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import { format } from 'node:util';
import mqtt from 'mqtt';
import { describeInt } from './helpers/broker.js';
import { startDaemon } from './helpers/daemon.js';
import { PROTOCOL_TOPIC_PREFIX, msgTopic } from '../src/types.js';

interface BusNode { port: number; cfg: { machine: string }; mq: { connected: boolean } }

const post = (port: number, path: string, body: unknown) => fetch(`http://127.0.0.1:${port}${path}`, {
  method: 'POST',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify(body),
});

const unique = () => Math.random().toString(36).slice(2, 8);

// The audit's R7 symptom: a machine that published a wildcard topic is dropped by the broker, its
// presence goes offline, and later sessions never reach the bus. Prove the opposite: the victim is
// still connected and a session it registers now shows up on an independent observer.
async function expectStillOnTheBus(victim: BusNode, observer: BusNode, session: string): Promise<void> {
  expect(victim.mq.connected).toBe(true);
  expect((await post(victim.port, '/register', { harness: 'omp', session, project: 'guard' })).status).toBe(200);
  await vi.waitFor(async () => {
    const graph = await fetch(`http://127.0.0.1:${observer.port}/graph`).then(r => r.json()) as {
      presence: Record<string, string>;
      status: Array<{ machine: string; session: string }>;
    };
    expect(graph.presence[victim.cfg.machine]).toBe('online');
    expect(graph.status.some(s => s.machine === victim.cfg.machine && s.session === session)).toBe(true);
  }, { timeout: 5_000, interval: 50 });
}

describeInt('topic segments chosen by callers and peers', () => {
  it('R7a: /register rejects a project or session that cannot be a topic level; a cwd-derived one is dropped', async () => {
    const root = mkdtempSync(join(tmpdir(), 'coral-guard-root-'));
    mkdirSync(join(root, 'c++'));
    const victim = await startDaemon(`guard-reg-${unique()}`, { roots: [root] });
    const observer = await startDaemon(`guard-obs-${unique()}`);
    try {
      const explicit = await post(victim.port, '/register', { harness: 'omp', session: 'cpp1', project: 'c++' });
      expect(explicit.status).toBe(400);
      expect(await explicit.json()).toMatchObject({ error: expect.stringMatching(/invalid project "c\+\+"/) });
      expect((await post(victim.port, '/register', { harness: 'omp', session: 'a/b' })).status).toBe(400);
      expect((await post(victim.port, '/register', { harness: 'omp', session: '' })).status).toBe(400);
      expect(victim.registry.list()).toEqual([]);
      // A session whose cwd resolves to such a folder (`<root>/c++`) joins without a project, and
      // the folder is not advertised in the directory.
      const derived = await post(victim.port, '/register', { harness: 'omp', session: 'cpp2', cwd: join(root, 'c++') });
      expect(derived.status).toBe(200);
      expect(await derived.json()).toMatchObject({ address: `${victim.cfg.machine}/omp/@cpp2` });
      expect(victim.registry.list().map(e => [e.session, e.project])).toEqual([['cpp2', undefined]]);

      await expectStillOnTheBus(victim, observer, 'after-r7a');
      expect((await post(victim.port, '/rescan', {})).status).toBe(200);
      const graph = await fetch(`http://127.0.0.1:${victim.port}/graph`).then(r => r.json()) as { dir: Array<{ machine: string; name: string }> };
      expect(graph.dir.filter(d => d.machine === victim.cfg.machine)).toEqual([]);
    } finally {
      await Promise.all([victim.stop(), observer.stop()]);
      rmSync(root, { recursive: true, force: true });
    }
  });

  it('R7b: /request rejects a target that cannot be a topic level', async () => {
    const victim = await startDaemon(`guard-req-${unique()}`);
    const observer = await startDaemon(`guard-obs-${unique()}`);
    try {
      const request = (to: unknown) => post(victim.port, '/request', {
        to, body: 'hello', from: { harness: 'omp', session: 'sender' },
      });
      const wildcard = await request('team#1/coral/omp/@x');
      expect(wildcard.status).toBe(400);
      expect(await wildcard.json()).toMatchObject({ error: expect.stringMatching(/invalid target machine "team#1"/) });
      expect((await request({ machine: observer.cfg.machine, harness: 'omp', scope: 'c++' })).status).toBe(400);
      expect((await request({ machine: observer.cfg.machine, harness: 'omp', scope: 'coral', session: 'a+b' })).status).toBe(400);
      expect((await request({ machine: 'x'.repeat(129), harness: 'omp' })).status).toBe(400);
      const outbox = await fetch(`http://127.0.0.1:${victim.port}/outbox`).then(r => r.json()) as { requests: unknown[] };
      expect(outbox.requests).toEqual([]);

      await expectStillOnTheBus(victim, observer, 'after-r7b');
    } finally {
      await Promise.all([victim.stop(), observer.stop()]);
    }
  });

  it('R7c: drops an envelope whose sender is not the topic publisher or cannot be a topic level', async () => {
    const victim = await startDaemon(`guard-in-${unique()}`);
    const observer = await startDaemon(`guard-obs-${unique()}`);
    const publisher = `test-guard-pub-${unique()}`;
    const lines: string[] = [];
    const errors = vi.spyOn(console, 'error').mockImplementation((...args: unknown[]) => { lines.push(format(...args)); });
    const raw = await mqtt.connectAsync(victim.cfg.brokerUrl, {
      username: victim.cfg.brokerUser, password: victim.cfg.brokerPass, protocolVersion: 5, clean: true,
      clientId: `coral-guard-raw-${unique()}`,
    });
    const answered: string[] = [];
    raw.on('message', (topic, payload) => {
      const event = JSON.parse(payload.toString()) as { requestId?: string; eventType?: string };
      answered.push(`${topic} ${event.eventType} ${event.requestId}`);
    });
    try {
      // Every lifecycle event the victim publishes, to anyone.
      await raw.subscribeAsync(`${PROTOCOL_TOPIC_PREFIX}/event/+/+/${victim.cfg.machine}`, { qos: 1 });
      expect((await post(victim.port, '/register', { harness: 'omp', session: 'worker', project: 'guard' })).status).toBe(200);
      const request = (requestId: string, fromMachine: string) => JSON.stringify({
        id: requestId,
        kind: 'request',
        requestId,
        from: { machine: fromMachine, harness: 'omp', session: 'sender' },
        to: { machine: victim.cfg.machine, harness: 'omp', scope: 'guard', session: 'worker' },
        sentAt: new Date().toISOString(),
        body: 'forged?',
      });
      const forgedIds = [randomUUID(), randomUUID(), randomUUID()];
      const target = msgTopic(victim.cfg.machine, publisher);
      // The old daemon answered these on `event/evil/#/...` or `event/<pub>/r#1`, and the broker
      // disconnected it for publishing a wildcard topic.
      await raw.publishAsync(target, request(forgedIds[0], 'evil/#'), { qos: 1 });
      await raw.publishAsync(target, request(forgedIds[1], observer.cfg.machine), { qos: 1 });
      await raw.publishAsync(target, request('r#1', publisher), { qos: 1 });
      // A forged lifecycle event for a request the victim never sent, claiming another publisher.
      await raw.publishAsync(`${PROTOCOL_TOPIC_PREFIX}/event/${victim.cfg.machine}/${forgedIds[2]}/${publisher}`, JSON.stringify({
        id: randomUUID(), kind: 'event', eventType: 'completed', requestId: forgedIds[2],
        from: { machine: observer.cfg.machine, harness: 'omp', session: 'x' },
        to: { machine: victim.cfg.machine, harness: 'omp', session: 'sender' },
        sentAt: new Date().toISOString(), body: 'forged result',
      }), { qos: 1 });
      // Control: the same publisher, honest about itself, is delivered and answered.
      const honestId = randomUUID();
      await raw.publishAsync(target, request(honestId, publisher), { qos: 1 });

      await vi.waitFor(() => {
        expect(answered).toContain(
          `${PROTOCOL_TOPIC_PREFIX}/event/${publisher}/${honestId}/${victim.cfg.machine} receipt ${honestId}`);
      }, { timeout: 5_000, interval: 20 });
      const dropped = await vi.waitFor(() => {
        const found = lines.filter(line => line.startsWith('dropped '));
        expect(found).toHaveLength(4);
        return found;
      }, { timeout: 5_000, interval: 20 });
      expect(dropped.filter(line => line.includes('is not the publisher'))).toHaveLength(3);
      expect(dropped.filter(line => line.includes('invalid requestId'))).toHaveLength(1);
      for (const id of [...forgedIds, 'r#1']) expect(answered.some(line => line.includes(id))).toBe(false);
      const inbox = await fetch(`http://127.0.0.1:${victim.port}/inbox?harness=omp&session=worker&peek=1`)
        .then(r => r.json()) as { items: Array<{ envelope: { requestId?: string } }> };
      expect(inbox.items.map(item => item.envelope.requestId)).toEqual([honestId]);
      expect(lines.some(line => line.includes('broker connection closed'))).toBe(false);

      await expectStillOnTheBus(victim, observer, 'after-r7c');
    } finally {
      errors.mockRestore();
      await raw.endAsync();
      await Promise.all([victim.stop(), observer.stop()]);
    }
  });

  it('T-1: drops a request whose requestId the broker would reject as malformed UTF-8, and stays connected', async () => {
    const victim = await startDaemon(`guard-utf-${unique()}`);
    const observer = await startDaemon(`guard-obs-${unique()}`);
    const publisher = `test-guard-pub-${unique()}`;
    const lines: string[] = [];
    const errors = vi.spyOn(console, 'error').mockImplementation((...args: unknown[]) => { lines.push(format(...args)); });
    const raw = await mqtt.connectAsync(victim.cfg.brokerUrl, {
      username: victim.cfg.brokerUser, password: victim.cfg.brokerPass, protocolVersion: 5, clean: true,
      clientId: `coral-guard-raw-${unique()}`,
    });
    const answered: string[] = [];
    raw.on('message', (_topic, payload) => {
      const event = JSON.parse(payload.toString()) as { requestId?: string };
      answered.push(event.requestId ?? '');
    });
    try {
      await raw.subscribeAsync(`${PROTOCOL_TOPIC_PREFIX}/event/+/+/${victim.cfg.machine}`, { qos: 1 });
      // The same names are refused at the HTTP boundary.
      expect((await post(victim.port, '/register', { harness: 'omp', session: 'w\uFFFF' })).status).toBe(400);
      expect((await post(victim.port, '/register', { harness: 'omp', session: 'worker', project: 'g\uFDD0' })).status).toBe(400);
      expect((await post(victim.port, '/register', { harness: 'omp', session: 'worker', project: 'guard' })).status).toBe(200);
      const request = (requestId: string) => JSON.stringify({
        id: requestId,
        kind: 'request',
        requestId,
        from: { machine: publisher, harness: 'omp', session: 'sender' },
        to: { machine: victim.cfg.machine, harness: 'omp', scope: 'guard', session: 'worker' },
        sentAt: new Date().toISOString(),
        body: 'poisoned id',
      });
      // An honest publisher, but answering this one would publish on a topic mosquitto refuses.
      await raw.publishAsync(msgTopic(victim.cfg.machine, publisher), request('r\uFFFF'), { qos: 1 });
      const honestId = randomUUID();
      await raw.publishAsync(msgTopic(victim.cfg.machine, publisher), request(honestId), { qos: 1 });

      await vi.waitFor(() => expect(answered).toContain(honestId), { timeout: 5_000, interval: 20 });
      expect(lines.filter(line => line.startsWith('dropped ') && line.includes('invalid requestId'))).toHaveLength(1);
      expect(answered).not.toContain('r\uFFFF');
      const inbox = await fetch(`http://127.0.0.1:${victim.port}/inbox?harness=omp&session=worker`)
        .then(r => r.json()) as { items: Array<{ envelope: { requestId?: string } }> };
      expect(inbox.items.map(item => item.envelope.requestId)).toEqual([honestId]);
      expect(lines.some(line => line.includes('broker connection closed') || line.includes('broker sent DISCONNECT'))).toBe(false);

      await expectStillOnTheBus(victim, observer, 'after-t1');
    } finally {
      errors.mockRestore();
      await raw.endAsync();
      await Promise.all([victim.stop(), observer.stop()]);
    }
  });
});
