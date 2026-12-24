import { expect, it } from 'vitest';
import mqtt from 'mqtt';
import { describeInt } from './helpers/broker.js';
import { loadConfig } from '../src/config.js';
import { CoralMqtt } from '../src/mqtt/client.js';

// R16b (audit 2026-11-13, finding 1): the broker flushes the QoS1 messages it queued for an
// offline persistent session right behind CONNACK. A client whose `message` listener is not in
// place yet loses them (mqtt.js acknowledges them to no listener).
async function resumeRound(n: number, round: number): Promise<string[]> {
  const cfg = loadConfig();
  const tag = `${Date.now().toString(36)}-${Math.random().toString(36).slice(2, 8)}`;
  const clientId = `coral-test-resume-${tag}`;
  const topic = `coral/test/resume/${tag}`;

  const first = await CoralMqtt.connect(cfg, { clientId });
  await first.subscribe(topic, () => {});
  await first.end();

  const publisher = await mqtt.connectAsync(cfg.brokerUrl, {
    username: cfg.brokerUser, password: cfg.brokerPass, protocolVersion: 5, clean: true,
    clientId: `coral-test-resume-pub-${tag}`,
  });
  for (let i = 0; i < n; i++) await publisher.publishAsync(topic, `${round}:${i}`, { qos: 1 });
  await publisher.endAsync();

  const got: string[] = [];
  const all = Promise.withResolvers<void>();
  const resumed = await CoralMqtt.connect(cfg, { clientId });
  // Subscribe at once, as corald does; no I/O between the resolved connect and the handler.
  const subscribed = resumed.subscribe(topic, (_t, payload) => {
    got.push(payload.toString());
    if (got.length === n) all.resolve();
  });
  await subscribed;
  // A lost message never arrives, so the wait for it is bounded instead of awaited forever.
  const deadline = Promise.withResolvers<void>();
  const timer = setTimeout(deadline.resolve, 1_000);
  await Promise.race([all.promise, deadline.promise]);
  clearTimeout(timer);
  // Leave nothing behind on the shared broker: end the persistent session for good.
  await resumed.end();
  const cleanup = await mqtt.connectAsync(cfg.brokerUrl, {
    username: cfg.brokerUser, password: cfg.brokerPass, protocolVersion: 5, clean: true, clientId,
  });
  await cleanup.endAsync();
  return got;
}

describeInt('CoralMqtt resume of a persistent session', () => {
  for (const n of [1, 3]) {
    it(`delivers all ${n} queued QoS1 message(s) on reconnect, in order, over 12 rounds`, async () => {
      for (let round = 0; round < 12; round++) {
        const expected = Array.from({ length: n }, (_, i) => `${round}:${i}`);
        expect(await resumeRound(n, round)).toEqual(expected);
      }
    }, 60_000);
  }
});
