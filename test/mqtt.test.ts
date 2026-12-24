import { describe, it, expect, vi } from 'vitest';
import net from 'node:net';
import { describeInt } from './helpers/broker.js';
import { loadConfig } from '../src/config.js';
import { CoralMqtt } from '../src/mqtt/client.js';


describeInt('CoralMqtt', () => {
  it('round-trips QoS1 with responseTopic + correlationData', async () => {
    const cfg = loadConfig();
    // Unique ids: a second client with the same id takes the session over, and CoralMqtt stops.
    const a = await CoralMqtt.connect(cfg, { clientId: `coral-test-a-${Date.now()}` });
    const b = await CoralMqtt.connect(cfg, { clientId: `coral-test-b-${Date.now()}` });
    const got = new Promise<{ payload: string; rt?: string; cd?: string }>(res => {
      b.subscribe('coral/test/rt', (_t, p, pkt) =>
        res({ payload: p.toString(), rt: pkt.responseTopic, cd: pkt.correlationData }));
    });
    await new Promise(r => setTimeout(r, 200));
    await a.publishQoS1('coral/test/rt', 'hello', { responseTopic: 'coral/test/replies', correlationData: 'ask-1' });
    const m = await got;
    expect(m).toEqual({ payload: 'hello', rt: 'coral/test/replies', cd: 'ask-1' });
    await a.end(); await b.end();
  });

  it('retained publish and clear', async () => {
    const cfg = loadConfig();
    // Use different topics for each test run to avoid session state issues with clean: false
    const testTopic = `coral/test/ret-${Date.now()}`;
    const a = await CoralMqtt.connect(cfg, { clientId: `coral-test-c-${Date.now()}` });
    await a.publishRetained(testTopic, 'v1');
    const b1 = await CoralMqtt.connect(cfg, { clientId: `coral-test-d-${Date.now()}` });
    const first = new Promise<string>(res => b1.subscribe(testTopic, (_t, p) => res(p.toString())));
    expect(await first).toBe('v1');
    await b1.end();
    await a.publishRetained(testTopic, null);
    await a.end();
    await new Promise(r => setTimeout(r, 300));
    const b2 = await CoralMqtt.connect(cfg, { clientId: `coral-test-e-${Date.now()}` });
    let seen = false;
    await b2.subscribe(testTopic, () => { seen = true; });
    await new Promise(r => setTimeout(r, 500));
    expect(seen).toBe(false);
    await b2.end();
  });

  it('retryInitial waits for a broker that is unreachable at startup', async () => {
    const cfg = loadConfig();
    const broker = new URL(cfg.brokerUrl);
    // Reserve a port with nothing listening, so the first connects fail like a laptop logging on
    // before its Wi-Fi is up. A TCP proxy to the real test broker opens on it later.
    const probe = net.createServer();
    await new Promise<void>(res => probe.listen(0, '127.0.0.1', () => res()));
    const port = (probe.address() as net.AddressInfo).port;
    await new Promise<void>(res => probe.close(() => res()));
    const proxy = net.createServer(sock => {
      const upstream = net.connect(Number(broker.port), broker.hostname);
      sock.pipe(upstream).pipe(sock);
      sock.on('error', () => upstream.destroy());
      upstream.on('error', () => sock.destroy());
    });
    const late = { ...cfg, brokerUrl: `mqtt://127.0.0.1:${port}` };

    await expect(CoralMqtt.connect(late, { clientId: `coral-test-noretry-${Date.now()}` })).rejects.toThrow();

    // The retry path logs its first failure; wait for that instead of a guessed delay.
    const failed = Promise.withResolvers<void>();
    const logged = vi.spyOn(console, 'error').mockImplementation((...args: unknown[]) => {
      if (String(args[0]).includes('unreachable')) failed.resolve();
    });
    let settled = false;
    const connecting = CoralMqtt.connect(late, { clientId: `coral-test-late-${Date.now()}`, retryInitial: true });
    void connecting.then(() => { settled = true; }, () => { settled = true; });
    await failed.promise;
    expect(settled).toBe(false);
    const listening = Promise.withResolvers<void>();
    proxy.listen(port, '127.0.0.1', () => listening.resolve());
    await listening.promise;
    const client = await connecting;
    logged.mockRestore();
    const topic = `coral/test/late-${Date.now()}`;
    const got = Promise.withResolvers<string>();
    await client.subscribe(topic, (_t, p) => got.resolve(p.toString()));
    await client.publishQoS1(topic, 'up');
    expect(await got.promise).toBe('up');
    await client.end();
    await new Promise<void>(res => proxy.close(() => res()));
  });
});
