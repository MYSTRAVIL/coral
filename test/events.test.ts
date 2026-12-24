import { afterEach, describe, expect, it } from 'vitest';
import { once } from 'node:events';
import type { AddressInfo } from 'node:net';
import type { Server } from 'node:http';
import { EventStreamHub } from '../src/daemon/events.js';
import { makeServer } from '../src/daemon/http.js';

let server: Server | undefined;

afterEach(async () => {
  if (!server) return;
  server.close();
  await once(server, 'close');
  server = undefined;
});

describe('EventStreamHub', () => {
  it('signals a session immediately and whenever new spool data arrives', async () => {
    const hub = new EventStreamHub();
    server = makeServer({}, {
      'GET /events': (_request, response) => hub.subscribe('omp:session', response),
    });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const port = (server.address() as AddressInfo).port;
    const controller = new AbortController();
    const response = await fetch(`http://127.0.0.1:${port}/events`, { signal: controller.signal });
    expect(response.status).toBe(200);
    expect(response.headers.get('content-type')).toContain('text/event-stream');
    const reader = response.body!.getReader();
    const decoder = new TextDecoder();

    expect(decoder.decode((await reader.read()).value)).toContain('event: inbox');
    hub.notify('omp:session');
    expect(decoder.decode((await reader.read()).value)).toContain('event: inbox');

    controller.abort();
    hub.close();
  });

  it('writes a keepalive comment on an idle stream so clients do not time it out', async () => {
    const hub = new EventStreamHub(20);
    server = makeServer({}, {
      'GET /events': (_request, response) => hub.subscribe('omp:session', response),
    });
    server.listen(0, '127.0.0.1');
    await once(server, 'listening');
    const port = (server.address() as AddressInfo).port;
    const controller = new AbortController();
    const response = await fetch(`http://127.0.0.1:${port}/events`, { signal: controller.signal });
    const reader = response.body!.getReader();
    const decoder = new TextDecoder();

    let received = '';
    while (!received.includes(': keepalive\n\n')) received += decoder.decode((await reader.read()).value);
    expect(received.startsWith('event: inbox')).toBe(true);

    controller.abort();
    hub.close();
  });
});
