import { describe, it, expect } from 'vitest';
import { HermesApiDriver, HermesInteractiveClient, parseSessionSummary } from '../src/daemon/hermes-driver.js';
import type { FetchLike, FetchResponseLike } from '../src/daemon/hermes-driver.js';
import type { FromAddress } from '../src/types.js';

const FROM: FromAddress = { machine: 'desktop', harness: 'omp', session: 'abc12345' };

function okStream(...fragments: string[]): FetchResponseLike {
  const enc = new TextEncoder();
  const frames = [
    `data: ${JSON.stringify({ choices: [{ delta: { role: 'assistant' } }] })}\n\n`,
    ...fragments.map(c => `data: ${JSON.stringify({ choices: [{ delta: { content: c } }] })}\n\n`),
    `data: ${JSON.stringify({ choices: [{ delta: {}, finish_reason: 'stop' }] })}\n\n`,
    'data: [DONE]\n\n',
  ];
  return {
    ok: true, status: 200,
    text: async () => '',
    json: async () => ({}),
    body: (async function* () { for (const f of frames) yield enc.encode(f); })(),
  };
}

describe('HermesApiDriver', () => {
  it('POSTs to /v1/chat/completions with auth + session + profile headers and returns the message', async () => {
    const calls: { url: string; init: Parameters<FetchLike>[1] }[] = [];
    const fetchImpl: FetchLike = async (url, init) => {
      calls.push({ url, init });
      return okStream('  the ', 'answer  '); // split across deltas to prove reassembly + trim
    };
    const d = new HermesApiDriver({ apiUrl: 'http://pi:8080/', apiKey: 'SECRET', model: 'hermes-3', fetchImpl });

    const out = await d.turn({ question: 'weather?', profile: 'wayfinder', from: FROM, sessionId: 'SID-1', timeoutMs: 5000, fresh: false });

    expect(out).toBe('the answer');
    expect(calls[0].url).toBe('http://pi:8080/v1/chat/completions'); // trailing slash trimmed
    const h = calls[0].init.headers;
    expect(h.Authorization).toBe('Bearer SECRET');
    expect(h['X-Hermes-Session-Id']).toBe('SID-1');
    expect(h['X-Hermes-Profile']).toBe('wayfinder');
    const body = JSON.parse(calls[0].init.body);
    expect(body.model).toBe('hermes-3');
    expect(body.stream).toBe(true);
    expect(body.messages).toHaveLength(1);
    expect(body.messages[0].role).toBe('user');
    expect(body.messages[0].content).toContain('weather?');
  });

  it('prepends a system handoff message on a fresh recycled session', async () => {
    const calls: { init: Parameters<FetchLike>[1] }[] = [];
    const fetchImpl: FetchLike = async (_url, init) => {
      calls.push({ init });
      return okStream('ok');
    };
    const d = new HermesApiDriver({ apiUrl: 'http://pi:8080', apiKey: 'K', model: 'm', fetchImpl });

    await d.turn({ question: 'next', profile: 'cook', from: FROM, sessionId: 'SID-2', timeoutMs: 5000, fresh: true, seed: 'prior facts' });

    const body = JSON.parse(calls[0].init.body);
    expect(body.messages).toHaveLength(2);
    expect(body.messages[0].role).toBe('system');
    expect(body.messages[0].content).toContain('prior facts');
    expect(body.messages[1].role).toBe('user');
  });

  it('one-shot omits the session header (stateless, no continuity)', async () => {
    const calls: { init: Parameters<FetchLike>[1] }[] = [];
    const fetchImpl: FetchLike = async (_url, init) => {
      calls.push({ init });
      return okStream('x');
    };
    const d = new HermesApiDriver({ apiUrl: 'http://pi:8080', apiKey: 'K', model: 'm', fetchImpl });

    await d.oneShot({ question: 'q', profile: 'default', from: FROM, timeoutMs: 5000 });

    expect(calls[0].init.headers['X-Hermes-Session-Id']).toBeUndefined();
    expect(calls[0].init.headers['X-Hermes-Profile']).toBe('default');
  });

  it('throws with a status + detail snippet on a non-ok response', async () => {
    const fetchImpl: FetchLike = async () => ({ ok: false, status: 401, text: async () => 'unauthorized', json: async () => ({}) });
    const d = new HermesApiDriver({ apiUrl: 'http://pi:8080', apiKey: 'bad', model: 'm', fetchImpl });
    await expect(d.turn({ question: 'q', profile: 'p', from: FROM, sessionId: 'S', timeoutMs: 1000, fresh: false }))
      .rejects.toThrow(/hermes api 401.*unauthorized/);
  });

  it('retries a transient transport failure, then succeeds', async () => {
    let calls = 0;
    const fetchImpl: FetchLike = async () => {
      calls++;
      if (calls === 1) throw Object.assign(new TypeError('fetch failed'), { cause: { code: 'ECONNREFUSED' } });
      return okStream('recovered');
    };
    const d = new HermesApiDriver({ apiUrl: 'http://pi:8080', apiKey: 'K', model: 'm', fetchImpl, retryBaseMs: 1 });
    const out = await d.turn({ question: 'q', profile: 'p', from: FROM, sessionId: 'S', timeoutMs: 5000, fresh: false });
    expect(out).toBe('recovered');
    expect(calls).toBe(2);
  });

  it('does not retry an HTTP error status', async () => {
    let calls = 0;
    const fetchImpl: FetchLike = async () => {
      calls++;
      return { ok: false, status: 500, text: async () => 'boom', json: async () => ({}) };
    };
    const d = new HermesApiDriver({ apiUrl: 'http://pi:8080', apiKey: 'K', model: 'm', fetchImpl, retryBaseMs: 1 });
    await expect(d.oneShot({ question: 'q', profile: 'p', from: FROM, timeoutMs: 5000 }))
      .rejects.toThrow(/hermes api 500.*boom/);
    expect(calls).toBe(1);
  });

  it('reassembles an SSE frame split across byte chunks', async () => {
    const enc = new TextEncoder();
    const frame = `data: ${JSON.stringify({ choices: [{ delta: { content: 'spanned' } }] })}\n\n`;
    const mid = Math.floor(frame.length / 2);
    const fetchImpl: FetchLike = async () => ({
      ok: true, status: 200, text: async () => '', json: async () => ({}),
      body: (async function* () {
        yield enc.encode(frame.slice(0, mid));
        yield enc.encode(frame.slice(mid));
        yield enc.encode('data: [DONE]\n\n');
      })(),
    });
    const d = new HermesApiDriver({ apiUrl: 'http://pi:8080', apiKey: 'K', model: 'm', fetchImpl });
    const out = await d.oneShot({ question: 'q', profile: 'p', from: FROM, timeoutMs: 5000 });
    expect(out).toBe('spanned');
  });
});

function jsonRes(status: number, body: unknown): FetchResponseLike {
  return { ok: status >= 200 && status < 300, status, text: async () => JSON.stringify(body), json: async () => body };
}

describe('HermesInteractiveClient', () => {
  it('POSTs a steer to /api/sessions/{id}/deliver with auth and returns the ack', async () => {
    const calls: { url: string; init: Parameters<FetchLike>[1] }[] = [];
    const fetchImpl: FetchLike = async (url, init) => {
      calls.push({ url, init });
      return jsonRes(200, { object: 'hermes.session.delivery', session_id: 'HS-1', mode: 'steer', accepted: true });
    };
    const c = new HermesInteractiveClient({ apiUrl: 'http://127.0.0.1:8642/', apiKey: 'K', fetchImpl });

    const res = await c.deliver('HS-1', 'stop and switch tasks', 'steer', 5000);

    expect(res).toEqual({ sessionId: 'HS-1', mode: 'steer', accepted: true });
    expect(calls[0].url).toBe('http://127.0.0.1:8642/api/sessions/HS-1/deliver');
    expect(calls[0].init.method).toBe('POST');
    expect(calls[0].init.headers.Authorization).toBe('Bearer K');
    const body = JSON.parse(calls[0].init.body ?? '{}');
    expect(body).toEqual({ message: 'stop and switch tasks', mode: 'steer' });
  });

  it('passes interrupt mode through', async () => {
    const calls: Parameters<FetchLike>[1][] = [];
    const fetchImpl: FetchLike = async (_url, init) => {
      calls.push(init);
      return jsonRes(200, { session_id: 'HS-2', mode: 'interrupt', accepted: true });
    };
    const c = new HermesInteractiveClient({ apiUrl: 'http://h:1', apiKey: 'K', fetchImpl });
    await c.deliver('HS-2', 'halt', 'interrupt', 5000);
    expect(JSON.parse(calls[0].body ?? '{}').mode).toBe('interrupt');
  });

  it('surfaces a non-interactive target (409) as a coded error, never a redirect', async () => {
    const fetchImpl: FetchLike = async () => jsonRes(409, {
      error: { message: 'Session is not an interactive human session', type: 'invalid_request_error', code: 'session_not_interactive' },
    });
    const c = new HermesInteractiveClient({ apiUrl: 'http://h:1', apiKey: 'K', fetchImpl });
    await expect(c.deliver('HS-3', 'x', 'steer', 5000))
      .rejects.toThrow(/hermes deliver 409 \(session_not_interactive\): Session is not an interactive human session/);
  });

  it('surfaces an idle/not-accepting session (409) with its code', async () => {
    const fetchImpl: FetchLike = async () => jsonRes(409, {
      error: { message: 'Interactive session is not currently accepting delivery', code: 'session_not_accepting_delivery' },
    });
    const c = new HermesInteractiveClient({ apiUrl: 'http://h:1', apiKey: 'K', fetchImpl });
    await expect(c.deliver('HS-4', 'x', 'steer', 5000)).rejects.toThrow(/session_not_accepting_delivery/);
  });

  it('surfaces auth failure (401)', async () => {
    const fetchImpl: FetchLike = async () => jsonRes(401, {
      error: { message: 'Invalid gateway API key (API_SERVER_KEY)', code: 'gateway_auth_failed' },
    });
    const c = new HermesInteractiveClient({ apiUrl: 'http://h:1', apiKey: 'bad', fetchImpl });
    await expect(c.deliver('HS-5', 'x', 'steer', 5000)).rejects.toThrow(/hermes deliver 401 \(gateway_auth_failed\)/);
  });

  it('lists sessions for discovery, unwrapping the {object:"list", data:[…]} envelope', async () => {
    const fetchImpl: FetchLike = async (url) => {
      expect(url).toBe('http://h:1/api/sessions?limit=50');
      return jsonRes(200, { object: 'list', data: [{ id: 'HS-1', session_type: 'human-interactive' }] });
    };
    const c = new HermesInteractiveClient({ apiUrl: 'http://h:1', apiKey: 'K', fetchImpl });
    const list = await c.list(50, 5000);
    expect(list).toHaveLength(1);
  });

  it('also accepts a legacy {sessions:[…]} envelope', async () => {
    const fetchImpl: FetchLike = async () => jsonRes(200, { sessions: [{ id: 'HS-2' }] });
    const c = new HermesInteractiveClient({ apiUrl: 'http://h:1', apiKey: 'K', fetchImpl });
    expect(await c.list(50, 5000)).toHaveLength(1);
  });

  it('metadata() parses the {session:{…}} envelope to a summary', async () => {
    const fetchImpl: FetchLike = async (url) => {
      expect(url).toBe('http://h:1/api/sessions/HS-9/metadata');
      return jsonRes(200, { object: 'hermes.session.metadata', session: { id: 'HS-9', profile_name: 'cook', session_type: 'human-interactive', ended_at: null, busy: false, supported_delivery_modes: ['steer'] } });
    };
    const c = new HermesInteractiveClient({ apiUrl: 'http://h:1', apiKey: 'K', fetchImpl });
    const s = await c.metadata('HS-9', 5000);
    expect(s?.profile).toBe('cook');
    expect(s?.deliveryModes).toEqual(['steer']);
  });

  it('metadata() returns null on 404', async () => {
    const fetchImpl: FetchLike = async () => jsonRes(404, { error: { code: 'session_not_found' } });
    const c = new HermesInteractiveClient({ apiUrl: 'http://h:1', apiKey: 'K', fetchImpl });
    expect(await c.metadata('gone', 5000)).toBeNull();
  });
});

describe('parseSessionSummary', () => {
  it('parses a live human-interactive session with delivery modes', () => {
    const s = parseSessionSummary({
      id: 'HS-1', profile_name: 'wayfinder', session_type: 'human-interactive',
      ended_at: null, busy: true, supported_delivery_modes: ['steer', 'interrupt'],
      title: 'trip planning', started_at: 1788790000, last_active: 1788790500,
    });
    expect(s).toEqual({
      id: 'HS-1', profile: 'wayfinder', sessionType: 'human-interactive',
      ended: false, busy: true, deliveryModes: ['steer', 'interrupt'],
      title: 'trip planning', startedAt: 1788790000, lastActive: 1788790500,
    });
  });
  it('marks ended sessions ended and defaults busy false + empty delivery modes', () => {
    const s = parseSessionSummary({ id: 'HS-2', session_type: 'human-interactive', ended_at: 1788790000, end_reason: 'cli_close' });
    expect(s?.ended).toBe(true);
    expect(s?.busy).toBe(false);
    expect(s?.deliveryModes).toEqual([]);
  });
  it('returns null without an id or for non-objects', () => {
    expect(parseSessionSummary({ profile_name: 'x' })).toBeNull();
    expect(parseSessionSummary(null)).toBeNull();
    expect(parseSessionSummary('nope')).toBeNull();
  });
});
