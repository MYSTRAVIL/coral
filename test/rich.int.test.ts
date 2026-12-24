import { it, expect, vi } from 'vitest';
import { describeInt } from './helpers/broker.js';
import { startDaemon } from './helpers/daemon.js';
import { CoralMqtt } from '../src/mqtt/client.js';
import { richTopic } from '../src/types.js';
import type { RichInstance } from '../src/rich.js';

const post = (port: number, path: string, body: unknown) =>
  fetch(`http://127.0.0.1:${port}${path}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });

// A minimal but well-formed RichInstance — enough to prove corald passes it through verbatim.
const sampleInstance: RichInstance = {
  id: 'inst1', pid: 4242, project: 'coral', cwd: 'C:\\work\\coral',
  status: 'busy', action: { kind: 'EXEC', label: 'running tests' },
  heartbeatAgeMs: 120, accesses: [], bgTasks: [], children: [],
};

// Subscribe a raw client to a machine's rich topic and record the latest payload.
async function observeRich(cfg: any, machine: string) {
  const raw = await CoralMqtt.connect(cfg, { clientId: `rich-obs-${Math.random().toString(36).slice(2)}` });
  let last: string | undefined;
  await raw.subscribe(richTopic(machine), (_t, p) => { last = p.toString(); });
  return { raw, get: () => last, reset: () => { last = undefined; } };
}

describeInt('rich telemetry', () => {
  it('POST /rich wraps and publishes retained; null clears', async () => {
    const d = await startDaemon();
    const obs = await observeRich(d.cfg, d.cfg.machine);

    await post(d.port, '/rich', { instances: [sampleInstance] });
    await new Promise(r => setTimeout(r, 300));
    const payload = JSON.parse(obs.get()!);
    expect(payload.v).toBe(1);
    expect(typeof payload.publishedAt).toBe('string');
    expect(payload.instances).toHaveLength(1);
    expect(payload.instances[0].id).toBe('inst1');
    expect(payload.instances[0].action.label).toBe('running tests');

    await post(d.port, '/rich', { instances: null });
    await new Promise(r => setTimeout(r, 300));
    expect(obs.get()).toBe(''); // empty retained payload = cleared

    await obs.raw.end();
    await d.stop();
  });

  it('answers POST /rich while the broker is slow, then publishes only the newest payload', async () => {
    const d = await startDaemon();
    const original = CoralMqtt.prototype.publishRetained;
    let release = (): void => {};
    const gate = new Promise<void>(resolve => { release = resolve; });
    const published: string[] = [];
    const spy = vi.spyOn(CoralMqtt.prototype, 'publishRetained').mockImplementation(async function (this: CoralMqtt, topic, payload) {
      if (topic === richTopic(d.cfg.machine) && payload) {
        published.push(JSON.parse(payload).instances[0].id);
        await gate;
      }
      return original.call(this, topic, payload);
    });
    try {
      for (const id of ['first', 'second', 'third']) {
        const response = await fetch(`http://127.0.0.1:${d.port}/rich`, {
          method: 'POST', headers: { 'content-type': 'application/json' },
          body: JSON.stringify({ instances: [{ ...sampleInstance, id }] }), signal: AbortSignal.timeout(2_000),
        });
        expect(response.status).toBe(200);
      }
      expect(published).toEqual(['first']);
      release();
      await vi.waitFor(() => expect(published).toEqual(['first', 'third']), { timeout: 2_000, interval: 10 });
    } finally {
      release();
      spy.mockRestore();
      await d.stop();
    }
  });

  it('re-publishes the last rich payload after a broker reconnect', async () => {
    const d = await startDaemon();
    const obs = await observeRich(d.cfg, d.cfg.machine);

    await post(d.port, '/rich', { instances: [sampleInstance] });
    await new Promise(r => setTimeout(r, 300));
    expect(obs.get()).toBeTruthy();

    // Simulate a broker blip that dropped our retained rich blob: stomp it empty.
    const stomper = await CoralMqtt.connect(d.cfg, { clientId: `rich-stomp-${d.cfg.machine}` });
    await stomper.publishRetained(richTopic(d.cfg.machine), null);
    await new Promise(r => setTimeout(r, 300));
    expect(obs.get()).toBe('');

    // Force a reconnect; corald must re-assert the last rich payload.
    d.mq.reconnect();
    await new Promise(r => setTimeout(r, 900));
    const payload = JSON.parse(obs.get()!);
    expect(payload.instances[0].id).toBe('inst1');

    await stomper.end();
    await obs.raw.end();
    await d.stop();
  });

  it('clears the rich topic on clean shutdown', async () => {
    const d = await startDaemon();
    const obs = await observeRich(d.cfg, d.cfg.machine);

    await post(d.port, '/rich', { instances: [sampleInstance] });
    await new Promise(r => setTimeout(r, 300));
    expect(obs.get()).toBeTruthy();

    // corald shutting down means the enricher can no longer publish through it,
    // so its retained telemetry must not outlive the daemon.
    await d.stop();
    await new Promise(r => setTimeout(r, 300));
    expect(obs.get()).toBe('');

    await obs.raw.end();
  });
});
