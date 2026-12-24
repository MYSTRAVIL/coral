import { describe, it, expect } from 'vitest';
import { describeInt } from './helpers/broker.js';
import { startDaemon } from './helpers/daemon.js';
import { mkdtempSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { CoralMqtt } from '../src/mqtt/client.js';
import { msgTopic } from '../src/types.js';
import mqtt from 'mqtt';

const post = (port: number, path: string, body: unknown) =>
  fetch(`http://127.0.0.1:${port}${path}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) }).then(r => r.json());
const get = (port: number, path: string) =>
  fetch(`http://127.0.0.1:${port}${path}`).then(r => r.json());

describeInt('mail offline queue', () => {
  it('offline queue: request arrives after restart with same machine name', async () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'coral-'));
    const machineName = `test-offq-${Math.random().toString(36).slice(2, 8)}`;

    const d1 = await startDaemon(machineName, { stateDir });
    const machine = d1.cfg.machine;
    const cfg = d1.cfg;
    await new Promise(r => setTimeout(r, 300));
    await d1.stop();
    await new Promise(r => setTimeout(r, 300));

    const mqttClient = await mqtt.connectAsync(cfg.brokerUrl, {
      username: cfg.brokerUser,
      password: cfg.brokerPass,
      protocolVersion: 5,
      clean: true,
      clientId: `test-offq-pub-${Date.now()}`,
    });
    const envelope = {
      id: 'offline-test-msg',
      kind: 'request',
      requestId: 'offline-test-msg',
      from: { machine: 'test-client', harness: 'omp', session: 'sender' },
      to: { machine, harness: 'omp', session: 'target' },
      sentAt: new Date().toISOString(),
      body: 'offline request',
    };
    await mqttClient.publishAsync(msgTopic(machine, 'test-client'), JSON.stringify(envelope), { qos: 1 });
    await mqttClient.endAsync();
    await new Promise(r => setTimeout(r, 300));

    const d2 = await startDaemon(machineName, { stateDir });
    // The target session re-registers after the restart; the held request waits for it.
    await post(d2.port, '/register', { harness: 'omp', session: 'target' });

    let inbox: any;
    for (let i = 0; i < 20; i++) {
      inbox = await get(d2.port, '/inbox?harness=omp&session=target');
      if (inbox.items.length > 0) break;
      await new Promise(r => setTimeout(r, 100));
    }
    expect(inbox.items).toHaveLength(1);
    expect(inbox.items[0].envelope.id).toBe('offline-test-msg');

    await d2.stop();
  });
});
