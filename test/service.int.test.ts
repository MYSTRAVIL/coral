import { describe, expect, it } from 'vitest';
import { describeInt } from './helpers/broker.js';
import { startDaemon } from './helpers/daemon.js';

const post = (port: number, path: string, body: unknown) =>
  fetch(`http://127.0.0.1:${port}${path}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  });

describeInt('service harness', () => {
  it('registers a service session and renders it in the graph', async () => {
    const daemon = await startDaemon();
    try {
      const registration = await post(daemon.port, '/register', {
        harness: 'service', session: 'fleet-viewer', activity: 'collecting',
      }).then(response => response.json()) as { address: string };
      expect(registration.address).toBe(`${daemon.cfg.machine}/service/@fleet-viewer`);
      await new Promise(resolveWait => setTimeout(resolveWait, 300));
      const graph = await fetch(`http://127.0.0.1:${daemon.port}/graph`).then(response => response.json()) as {
        status: Array<{ machine: string; harness: string; session: string; activity?: string }>;
      };
      const ownStatus = graph.status.find(status =>
        status.machine === daemon.cfg.machine && status.session === 'fleet-viewer');
      expect(ownStatus?.harness).toBe('service');
      expect(ownStatus?.activity).toBe('collecting');
    } finally {
      await daemon.stop();
    }
  });

  it('delivers an explicit failure event when a service persona cannot be spawned', async () => {
    const daemon = await startDaemon();
    try {
      await post(daemon.port, '/register', { harness: 'omp', session: 'sender' });
      const submission = await post(daemon.port, '/request', {
        to: `${daemon.cfg.machine}/fleet-viewer/service`,
        body: 'anyone home?',
        from: { harness: 'omp', session: 'sender' },
      }).then(response => response.json()) as { requestId: string; status: string };
      expect(submission.status).toBe('submitted');

      await expect.poll(async () => {
        const inbox = await fetch(
          `http://127.0.0.1:${daemon.port}/inbox?harness=omp&session=sender`,
        ).then(response => response.json()) as {
          items: Array<{ envelope: { kind: string; eventType?: string; requestId?: string; body: string } }>;
        };
        return inbox.items.find(item =>
          item.envelope.kind === 'event'
          && item.envelope.eventType === 'failed'
          && item.envelope.requestId === submission.requestId,
        )?.envelope.body;
      }).toMatch(/service personas cannot be spawned/i);
    } finally {
      await daemon.stop();
    }
  });
});
