import { afterEach, describe, it, expect, vi } from 'vitest';
import { request, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';
import { makeServer } from '../src/daemon/http.js';

const JSON_HEADERS = { 'content-type': 'application/json' };
let server: Server | undefined;

afterEach(async () => {
  if (!server) return;
  server.closeAllConnections();
  await new Promise<void>(done => server!.close(() => done()));
  server = undefined;
});

async function start(routes: Parameters<typeof makeServer>[0] = {
  'POST /test': (body) => ({ received: body.value }),
  'GET /test': () => ({ ok: true }),
}, streamRoutes: Parameters<typeof makeServer>[1] = {}): Promise<number> {
  server = makeServer(routes, streamRoutes);
  await new Promise<void>(res => server!.listen(0, '127.0.0.1', res));
  return (server.address() as AddressInfo).port;
}

type Reply = { status: number; json: Record<string, unknown> };

// node:http, not fetch: fetch controls Host and cannot stream an oversize body the way a hostile client can.
function send(
  port: number,
  method: string,
  headers: Record<string, string>,
  body?: Buffer | string,
): Promise<Reply> {
  const { promise, resolve, reject } = Promise.withResolvers<Reply>();
  const req = request({ host: '127.0.0.1', port, path: '/test', method, headers }, res => {
    const chunks: Buffer[] = [];
    res.on('data', (c: Buffer) => chunks.push(c));
    res.on('end', () => {
      const text = Buffer.concat(chunks).toString();
      resolve({ status: res.statusCode!, json: text ? JSON.parse(text) : {} });
    });
  });
  req.on('error', reject);
  req.end(body);
  return promise;
}

describe('HTTP error handling', () => {
  it('returns 400 for malformed JSON and serves next request', async () => {
    const port = await start();

    const badRes = await fetch(`http://127.0.0.1:${port}/test`, {
      method: 'POST',
      headers: JSON_HEADERS,
      body: '{bad json}',
    });
    expect(badRes.status).toBe(400);
    const badJson = await badRes.json();
    expect(badJson.error).toBe('bad json');

    // Server should still work for next request
    const goodRes = await fetch(`http://127.0.0.1:${port}/test`, {
      method: 'POST',
      headers: JSON_HEADERS,
      body: JSON.stringify({ value: 'ok' }),
    });
    expect(goodRes.status).toBe(200);
    const goodJson = await goodRes.json();
    expect(goodJson.received).toBe('ok');
  });
});

describe('HTTP request log', () => {
  it('logs a failed and a slow request, and no fast one', async () => {
    const log = vi.spyOn(console, 'error').mockImplementation(() => {});
    try {
      const port = await start({
        'GET /test': () => ({ ok: true }),
        'POST /test': async body => {
          if (body.fail) throw Object.assign(new Error('no such thing'), { statusCode: 404 });
          await new Promise(resolve => setTimeout(resolve, 1_050));
        },
      });
      await send(port, 'GET', {});
      expect(log).not.toHaveBeenCalled();
      await send(port, 'POST', JSON_HEADERS, '{"fail":true}');
      await send(port, 'POST', JSON_HEADERS, '{}');
      const lines = log.mock.calls.map(([line]) => String(line));
      expect(lines).toEqual([
        expect.stringMatching(/^POST \/test answered 404 after \d+ ms: no such thing$/),
        expect.stringMatching(/^POST \/test took \d+ ms$/),
      ]);
    } finally {
      log.mockRestore();
    }
  });
});

describe('HTTP request hardening (audit F5)', () => {
  it('still serves normal JSON requests, with or without a charset parameter', async () => {
    const port = await start();
    const plain = await send(port, 'POST', JSON_HEADERS, JSON.stringify({ value: 'a' }));
    expect(plain).toMatchObject({ status: 200, json: { received: 'a' } });
    const charset = await send(port, 'POST', { 'content-type': 'application/json; charset=utf-8' }, JSON.stringify({ value: 'b' }));
    expect(charset).toMatchObject({ status: 200, json: { received: 'b' } });
    const get = await send(port, 'GET', {});
    expect(get).toMatchObject({ status: 200, json: { ok: true } });
    const localhost = await send(port, 'GET', { host: `localhost:${port}` });
    expect(localhost.status).toBe(200);
  });

  it('rejects a text/plain POST with 415 before running the route', async () => {
    let ran = false;
    const port = await start({ 'POST /test': () => { ran = true; return {}; } });
    const res = await send(port, 'POST', { 'content-type': 'text/plain' }, JSON.stringify({ value: 'x' }));
    expect(res.status).toBe(415);
    const noType = await send(port, 'POST', {}, '{}');
    expect(noType.status).toBe(415);
    expect(ran).toBe(false);
  });

  it('rejects any request carrying an Origin header with 403', async () => {
    let ran = false;
    const port = await start({
      'POST /test': () => { ran = true; return {}; },
      'GET /test': () => { ran = true; return {}; },
    });
    const post = await send(port, 'POST', { ...JSON_HEADERS, origin: 'https://evil.example' }, '{}');
    expect(post.status).toBe(403);
    const get = await send(port, 'GET', { origin: 'https://evil.example' });
    expect(get.status).toBe(403);
    expect(ran).toBe(false);
  });

  it('rejects a Host that is not the bound loopback address and port with 421', async () => {
    let ran = false;
    const port = await start({ 'GET /test': () => { ran = true; return {}; } });
    for (const host of ['evil.example', `evil.example:${port}`, '127.0.0.1', `127.0.0.1:${port + 1}`, `localhost.evil.example:${port}`]) {
      expect((await send(port, 'GET', { host })).status, host).toBe(421);
    }
    expect(ran).toBe(false);
  });

  it('applies the Origin and Host checks to stream routes', async () => {
    let ran = false;
    const port = await start({}, { 'GET /test': (_req, res) => { ran = true; res.end('x'); } });
    expect((await send(port, 'GET', { origin: 'https://evil.example' })).status).toBe(403);
    expect((await send(port, 'GET', { host: 'evil.example' })).status).toBe(421);
    expect(ran).toBe(false);
  });

  it('rejects a 20 MB body with 413 and keeps serving', async () => {
    let ran = false;
    const port = await start({ 'POST /test': () => { ran = true; return {}; }, 'GET /test': () => ({ ok: true }) });
    const big = Buffer.alloc(20 * 1024 * 1024, 'a');
    // Content-Length known up front.
    const declared = await send(port, 'POST', { ...JSON_HEADERS, 'content-length': String(big.length) }, big);
    expect(declared.status).toBe(413);
    // Chunked: no declared length, so the server must stop reading at the limit.
    const chunked = await send(port, 'POST', { ...JSON_HEADERS, 'transfer-encoding': 'chunked' }, big);
    expect(chunked.status).toBe(413);
    // The same shape through fetch, as the audit's R1 sent it.
    const viaFetch = await fetch(`http://127.0.0.1:${port}/test`, { method: 'POST', headers: JSON_HEADERS, body: big });
    expect(viaFetch.status).toBe(413);
    expect(ran).toBe(false);
    expect((await send(port, 'GET', {})).status).toBe(200);
  });

  it('accepts a body just under the limit', async () => {
    const port = await start();
    const value = 'a'.repeat(1024 * 1024 - 64);
    const res = await send(port, 'POST', JSON_HEADERS, JSON.stringify({ value }));
    expect(res.status).toBe(200);
    expect(res.json.received as string).toHaveLength(value.length);
  });
});
