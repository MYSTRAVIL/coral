import { expect, it, vi } from 'vitest';
import { connect, createServer, type Socket } from 'node:net';
import { format } from 'node:util';
import { describeInt } from './helpers/broker.js';
import { startDaemon } from './helpers/daemon.js';
import { loadConfig } from '../src/config.js';

// The part of a started test daemon the race test uses.
interface Started { port: number; mq: { connected: boolean; haltReason?: string }; stop(): Promise<void> }

function freePort(): Promise<number> {
  return new Promise((resolve, reject) => {
    const probe = createServer();
    probe.once('error', reject);
    probe.listen(0, '127.0.0.1', () => {
      const address = probe.address();
      probe.close(() => (address && typeof address === 'object' ? resolve(address.port) : reject(new Error('no port'))));
    });
  });
}

// A TCP relay to the broker that holds every connection until `open()`, so a corald behind it
// waits for the broker as long as the test wants.
async function heldRelay(broker: URL): Promise<{ url: string; held: () => number; open: () => void; close: () => Promise<void> }> {
  let opened = false;
  const waiting: Socket[] = [];
  const sockets = new Set<Socket>();
  const forward = (client: Socket): void => {
    const upstream = connect(Number(broker.port), broker.hostname);
    sockets.add(upstream);
    client.on('error', () => upstream.destroy());
    upstream.on('error', () => client.destroy());
    client.on('close', () => upstream.destroy());
    upstream.on('close', () => client.destroy());
    client.pipe(upstream);
    upstream.pipe(client);
  };
  const server = createServer(client => {
    sockets.add(client);
    if (opened) {
      forward(client);
      return;
    }
    client.pause();
    waiting.push(client);
  });
  await new Promise<void>(resolve => server.listen(0, '127.0.0.1', resolve));
  const address = server.address();
  if (!address || typeof address === 'string') throw new Error('the relay did not bind a TCP port');
  return {
    url: `mqtt://127.0.0.1:${address.port}`,
    held: () => waiting.length,
    open() {
      opened = true;
      for (const client of waiting.splice(0)) forward(client);
    },
    async close() {
      for (const socket of sockets) socket.destroy();
      await new Promise<void>(resolve => server.close(() => resolve()));
    },
  };
}

const post = (port: number, path: string, body: unknown) => fetch(`http://127.0.0.1:${port}${path}`, {
  method: 'POST',
  headers: { 'content-type': 'application/json' },
  body: JSON.stringify(body),
});

describeInt('two coralds with one machine name', () => {
  it('the corald whose session is taken over stops, reports unhealthy, and does not flap', async () => {
    const suffix = `takeover-${Math.random().toString(36).slice(2, 8)}`;
    const lines: string[] = [];
    const errors = vi.spyOn(console, 'error').mockImplementation((...args: unknown[]) => { lines.push(format(...args)); });
    const first = await startDaemon(suffix);
    try {
      // Same CORAL_MACHINE, so the same client id `corald-<machine>`: the broker hands the session
      // to the newcomer and disconnects the first with reason 0x8E.
      const second = await startDaemon(suffix);
      try {
        expect(second.cfg.machine).toBe(first.cfg.machine);

        const health = await vi.waitFor(async () => {
          const body = await fetch(`http://127.0.0.1:${first.port}/healthz`).then(r => r.json()) as { ok: boolean; reason?: string };
          expect(body.ok).toBe(false);
          return body;
        }, { timeout: 5_000, interval: 50 });
        expect(health).toMatchObject({ machine: first.cfg.machine, protocolVersion: 2 });
        expect(health.reason).toMatch(/taken over/);
        expect(health.reason).toContain(`"${first.cfg.machine}"`);

        // Flapping would show within a few of mqtt.js's 1 s reconnect periods. Absence of an event
        // has no signal to await, so this waits real time on purpose.
        await new Promise(resolve => setTimeout(resolve, 3_000));
        expect(first.mq.connected).toBe(false);
        expect(second.mq.connected).toBe(true);
        expect(lines.filter(line => line.startsWith('broker sent DISCONNECT (reason 0x8E'))).toHaveLength(1);
        expect(lines.filter(line => line.startsWith('broker connection closed (DISCONNECT reason 0x8E)'))).toHaveLength(1);
        expect(lines.filter(line => line.startsWith('broker connection closed'))).toHaveLength(1);
        expect(lines.some(line => line.includes(`another corald is running as machine "${first.cfg.machine}"`))).toBe(true);
        expect(lines.some(line => line.startsWith('reconnecting to the broker'))).toBe(false);
        expect(await fetch(`http://127.0.0.1:${first.port}/healthz`).then(r => r.json())).toMatchObject({ ok: false });
        expect(await fetch(`http://127.0.0.1:${second.port}/healthz`).then(r => r.json())).toMatchObject({ ok: true });

        // The stopped corald takes no submits; the caller sees why.
        const submit = await post(first.port, '/request', {
          to: `${first.cfg.machine}/coral/service`, body: 'hello', from: { harness: 'omp', session: 'sender' },
        });
        expect(submit.status).toBe(503);
        expect(await submit.json()).toMatchObject({ retryable: true, error: expect.stringMatching(/taken over/) });
      } finally {
        await second.stop();
      }
    } finally {
      errors.mockRestore();
      await first.stop();
    }
  });

  it('T-2: a same-host duplicate exits on the busy HTTP port before it touches the broker', async () => {
    const suffix = `dup-${Math.random().toString(36).slice(2, 8)}`;
    const lines: string[] = [];
    const errors = vi.spyOn(console, 'error').mockImplementation((...args: unknown[]) => { lines.push(format(...args)); });
    const port = await freePort();
    const running = await startDaemon(suffix, undefined, port);
    try {
      // A foreground debug run or a stale restart: same machine name, same port.
      await expect(startDaemon(suffix, undefined, port)).rejects.toThrow(/already in use/);
      // A takeover would arrive as a DISCONNECT 0x8E within a broker round trip; absence of an
      // event has nothing to await, so this waits real time on purpose.
      await new Promise(resolve => setTimeout(resolve, 1_000));
      expect(running.mq.haltReason).toBeUndefined();
      expect(running.mq.connected).toBe(true);
      expect(lines.some(line => line.includes('0x8E'))).toBe(false);
      expect(await fetch(`http://127.0.0.1:${port}/healthz`).then(r => r.json())).toMatchObject({ ok: true });
    } finally {
      errors.mockRestore();
      await running.stop();
    }
  });

  it('T-2: of two same-host coralds starting at once, exactly one comes up and stays healthy', async () => {
    const suffix = `race-${Math.random().toString(36).slice(2, 8)}`;
    const lines: string[] = [];
    const errors = vi.spyOn(console, 'error').mockImplementation((...args: unknown[]) => { lines.push(format(...args)); });
    const port = await freePort();
    const relay = await heldRelay(new URL(loadConfig().brokerUrl));
    const daemons: Started[] = [];
    const track = (starting: Promise<Started>): Promise<Started> => starting.then(daemon => {
      daemons.push(daemon);
      return daemon;
    });
    try {
      // The first corald has its port and waits for the broker behind the held relay...
      const first = track(startDaemon(suffix, { brokerUrl: relay.url }, port));
      first.catch(() => { /* settled below */ });
      await vi.waitFor(() => expect(relay.held()).toBe(1), { timeout: 5_000, interval: 20 });
      // ...when a second one for the same machine and port starts with a direct line to the broker.
      const [second] = await Promise.allSettled([track(startDaemon(suffix, undefined, port))]);
      relay.open();
      const [firstStarted] = await Promise.allSettled([first]);

      expect(second).toMatchObject({ status: 'rejected', reason: expect.objectContaining({ message: expect.stringMatching(/already in use/) }) });
      expect(firstStarted.status).toBe('fulfilled');
      // A takeover would arrive as a DISCONNECT 0x8E within a broker round trip; absence of an
      // event has nothing to await, so this waits real time on purpose.
      await new Promise(resolve => setTimeout(resolve, 1_000));
      expect(daemons.filter(daemon => daemon.mq.connected && !daemon.mq.haltReason)).toHaveLength(1);
      expect(lines.some(line => line.includes('0x8E'))).toBe(false);
      expect(await fetch(`http://127.0.0.1:${port}/healthz`).then(r => r.json())).toMatchObject({ ok: true });
    } finally {
      errors.mockRestore();
      await Promise.all(daemons.map(daemon => daemon.stop()));
      await relay.close();
    }
  });
});
