import { expect, it, vi } from 'vitest';
import net from 'node:net';
import { describeInt } from './helpers/broker.js';
import { startDaemon } from './helpers/daemon.js';
import { loadConfig } from '../src/config.js';
import { CoralMqtt } from '../src/mqtt/client.js';
import { presenceTopic } from '../src/types.js';

const post = (port: number, path: string, body: unknown) => fetch(`http://127.0.0.1:${port}${path}`, {
  method: 'POST',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify(body),
});

const unique = () => Math.random().toString(36).slice(2, 8);

// A TCP relay to the test broker that can cut every connection and refuse new ones, like a broker
// outage or a dropped Wi-Fi link, without touching the shared broker itself.
async function brokerRelay() {
  const broker = new URL(loadConfig().brokerUrl);
  const sockets = new Set<net.Socket>();
  const server = net.createServer(sock => {
    const upstream = net.connect(Number(broker.port), broker.hostname);
    sockets.add(sock).add(upstream);
    sock.pipe(upstream).pipe(sock);
    const drop = () => { sock.destroy(); upstream.destroy(); sockets.delete(sock); sockets.delete(upstream); };
    sock.on('error', drop).on('close', drop);
    upstream.on('error', drop).on('close', drop);
  });
  const listen = (port: number) => {
    const listening = Promise.withResolvers<void>();
    server.listen(port, '127.0.0.1', () => listening.resolve());
    return listening.promise;
  };
  await listen(0);
  const port = (server.address() as net.AddressInfo).port;
  return {
    url: `mqtt://127.0.0.1:${port}`,
    cut() {
      const closed = Promise.withResolvers<void>();
      server.close(() => closed.resolve());
      for (const s of sockets) s.destroy();
      return closed.promise;
    },
    restore: () => listen(port),
  };
}

describeInt('POST /request submit errors', () => {
  it('answers 503 retryable while the broker link is down, and submits again once it is back', async () => {
    const relay = await brokerRelay();
    const daemon = await startDaemon(`submit-down-${unique()}`, { brokerUrl: relay.url });
    // A service persona on this machine: always a valid, online target.
    const submit = () => post(daemon.port, '/request', {
      to: `${daemon.cfg.machine}/wallpaper/service`, body: 'hello', from: { harness: 'omp', session: 'sender' },
    });
    try {
      expect((await submit()).status).toBe(200);
      await relay.cut();
      await vi.waitFor(() => expect(daemon.mq.connected).toBe(false), { timeout: 5_000, interval: 20 });

      const down = await submit();
      expect(down.status).toBe(503);
      expect(await down.json()).toEqual({ retryable: true, error: expect.stringMatching(/not connected to the broker/) });
      const outbox = await fetch(`http://127.0.0.1:${daemon.port}/outbox`).then(r => r.json()) as { requests: unknown[] };
      expect(outbox.requests).toHaveLength(1);

      await relay.restore();
      await vi.waitFor(() => expect(daemon.mq.connected).toBe(true), { timeout: 10_000, interval: 50 });
      expect((await submit()).status).toBe(200);
    } finally {
      await daemon.stop();
      await relay.cut();
    }
  }, 30_000);

  it('answers 404 for a remote machine the bus does not show online', async () => {
    const daemon = await startDaemon(`submit-offline-${unique()}`);
    const offline = `test-gone-${unique()}`;
    const raw = await CoralMqtt.connect(daemon.cfg, { clientId: `coral-presence-${offline}` });
    const request = (machine: string) => post(daemon.port, '/request', {
      to: `${machine}/coral/omp/@worker`, body: 'anyone there?', from: { harness: 'omp', session: 'sender' },
    });
    try {
      const unknown = await request(`test-never-${unique()}`);
      expect(unknown.status).toBe(404);
      expect(await unknown.json()).toEqual({ error: expect.stringMatching(/^Machine test-never-\w+ is offline or unknown; check coral_graph$/) });

      // Known to the bus, but its corald went away (its will or a clean stop set `offline`).
      await raw.publishRetained(presenceTopic(offline), 'offline');
      await vi.waitFor(async () => {
        const graph = await fetch(`http://127.0.0.1:${daemon.port}/graph`).then(r => r.json()) as { presence: Record<string, string> };
        expect(graph.presence[offline]).toBe('offline');
      }, { timeout: 5_000, interval: 20 });
      const gone = await request(offline);
      expect(gone.status).toBe(404);
      expect(await gone.json()).toEqual({ error: `Machine ${offline} is offline or unknown; check coral_graph` });

      const outbox = await fetch(`http://127.0.0.1:${daemon.port}/outbox`).then(r => r.json()) as { requests: unknown[] };
      expect(outbox.requests).toEqual([]);
    } finally {
      await raw.publishRetained(presenceTopic(offline), null);
      await raw.end();
      await daemon.stop();
    }
  });
});
