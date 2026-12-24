import { expect, it, vi } from 'vitest';
import { mkdirSync, mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { randomUUID } from 'node:crypto';
import mqtt from 'mqtt';
import { describeInt } from './helpers/broker.js';
import { startDaemon } from './helpers/daemon.js';
import { loadConfig } from '../src/config.js';
import { PROTOCOL_TOPIC_PREFIX, msgTopic, presenceTopic, type RequestEnvelope } from '../src/types.js';

const unique = (label: string): string => `${label}-${randomUUID().slice(0, 8)}`;

describeInt('a corald whose startup fails', () => {
  it('U-1: ends its broker client, never shows the machine online, and leaves queued requests for the next start', async () => {
    const suffix = unique('startup-fail');
    const machine = `test-${suffix}`;
    const origin = `test-${unique('startup-origin')}`;
    const stateDir = mkdtempSync(join(tmpdir(), 'coral-startup-fail-'));
    // saveDirLast cannot write its snapshot over a directory, so startup fails after the msg and
    // event subscriptions are in place.
    mkdirSync(join(stateDir, 'dir-last.json'));
    const cfg = loadConfig();
    const raw = await mqtt.connectAsync(cfg.brokerUrl, {
      username: cfg.brokerUser, password: cfg.brokerPass, protocolVersion: 5, clean: true, clientId: unique('startup-raw'),
    });
    const presence: string[] = [];
    const receipts: string[] = [];
    raw.on('message', (topic, payload) => {
      if (topic === presenceTopic(machine)) presence.push(payload.toString());
      else receipts.push(topic);
    });
    try {
      await raw.subscribeAsync(presenceTopic(machine), { qos: 1 });
      await raw.subscribeAsync(`${PROTOCOL_TOPIC_PREFIX}/event/${origin}/#`, { qos: 1 });
      await expect(startDaemon(suffix, { stateDir })).rejects.toThrow(/EISDIR|EPERM/);

      // The client was ended without DISCONNECT, so the broker published the will.
      await vi.waitFor(() => expect(presence.at(-1)).toBe('offline'), { timeout: 5_000, interval: 20 });
      expect(presence).not.toContain('online');

      // Nothing holds the failed corald's broker session now, so a request sent meanwhile waits in
      // the broker's queue and reaches the next corald for this machine.
      const requestId = randomUUID();
      const request: RequestEnvelope = {
        id: requestId,
        kind: 'request',
        requestId,
        from: { machine: origin, harness: 'omp', session: 'sender' },
        to: { machine, harness: 'omp', session: 'worker' },
        sentAt: new Date().toISOString(),
        body: 'queued while down',
      };
      await raw.publishAsync(msgTopic(machine, origin), JSON.stringify(request), { qos: 1 });
      const healthy = await startDaemon(suffix);
      try {
        await fetch(`http://127.0.0.1:${healthy.port}/register`, {
          method: 'POST',
          headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ harness: 'omp', session: 'worker' }),
        });
        await vi.waitFor(() => expect(receipts).toContain(`${PROTOCOL_TOPIC_PREFIX}/event/${origin}/${requestId}/${machine}`),
          { timeout: 5_000, interval: 20 });
        expect(presence.at(-1)).toBe('online');
      } finally {
        await healthy.stop();
      }
    } finally {
      // A failed start leaves its will retained; clear it like a test daemon's stop does.
      await raw.publishAsync(presenceTopic(machine), '', { qos: 1, retain: true });
      await raw.endAsync();
      rmSync(stateDir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
    }
  });
});
