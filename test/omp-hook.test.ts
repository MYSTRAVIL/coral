import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { mkdtemp, readFile, readdir, rm, stat, utimes, writeFile } from 'node:fs/promises';
import { spawnSync } from 'node:child_process';
import { randomUUID } from 'node:crypto';
import { join } from 'node:path';
import { tmpdir } from 'node:os';
import { z } from 'zod';
// The vitest alias maps this to test/stubs/pi-tui-host.ts.
import { setNativeRenderingForTest } from '@oh-my-pi/pi-tui/host';
import coralOmpHook, {
  deliveryDisposition,
  formatDelivery,
  formatReoffer,
  originalSessionTitle,
} from '../hooks/coral-omp-hook.js';

const originalFetch = globalThis.fetch;
// Every case gets its own submit queue so nothing touches ~/.coral or leaks between cases.
let queueDir = '';
beforeEach(async () => {
  queueDir = await mkdtemp(join(tmpdir(), 'coral-omp-queue-'));
  process.env.CORAL_HOOK_QUEUE_DIR = queueDir;
});
afterEach(async () => {
  vi.restoreAllMocks();
  globalThis.fetch = originalFetch;
  delete process.env.CORAL_HOOK_QUEUE_DIR;
  delete process.env.CORAL_HOOK_ATTEMPT_TIMEOUT_MS;
  delete process.env.CORAL_HOOK_RETRY_BASE_MS;
  delete process.env.CORAL_HOOK_RESTART_GRACE_MS;
  delete process.env.CORAL_HOOK_FLUSH_BUDGET_MS;
  delete process.env.CORAL_HOOK_SHUTDOWN_BUDGET_MS;
  await rm(queueDir, { recursive: true, force: true });
});

type OmpHandler = (event: unknown, ctx: unknown) => unknown;

// omp's extension API for one session's event bus, as the hook uses it. omp calls an event's
// handlers in the order they were registered, awaits each, and passes all of them the same event
// object. The hook starts omp-session-core before it registers its own handlers, so the core has
// handled each event when the hook's handler runs. `events` is the bus the core publishes on.
// `run` returns the last value a handler returned: only the hook's before_agent_start returns one.
function fakeOmp<Api extends object>(api: Api): {
  pi: Api & { on: (event: string, handler: OmpHandler) => void; events: { on: (channel: string, listener: (data: unknown) => void) => () => void; emit: (channel: string, data: unknown) => void } };
  run: (event: string, payload: unknown, ctx: unknown) => Promise<unknown>;
} {
  const handlers = new Map<string, OmpHandler[]>();
  const listeners = new Map<string, Set<(data: unknown) => void>>();
  return {
    pi: {
      ...api,
      on(event, handler) { handlers.set(event, [...(handlers.get(event) ?? []), handler]); },
      events: {
        on(channel, listener) {
          const set = listeners.get(channel) ?? new Set();
          listeners.set(channel, set.add(listener));
          return () => { set.delete(listener); };
        },
        emit(channel, data) { for (const listener of listeners.get(channel) ?? []) listener(data); },
      },
    },
    async run(event, payload, ctx) {
      let result: unknown;
      for (const handler of handlers.get(event) ?? []) {
        const value = await handler(payload, ctx);
        if (value !== undefined) result = value;
      }
      return result;
    },
  };
}

describe('originalSessionTitle', () => {
  async function titleOf(records: object[]): Promise<string | undefined> {
    const dir = await mkdtemp(join(tmpdir(), 'coral-omp-sessions-'));
    const file = join(dir, '2026-11-04T00-00-00-000Z_01234567-89ab-cdef-0123-456789abcdef.jsonl');
    await writeFile(file, records.map(record => JSON.stringify(record)).join('\n'));
    try {
      return originalSessionTitle(file);
    } finally {
      await rm(dir, { recursive: true, force: true });
    }
  }

  it('uses the initial session record instead of later retitles', async () => {
    expect(await titleOf([
      { type: 'title', title: 'Resumed title', source: 'auto' },
      { type: 'session', title: 'Original task title', titleSource: 'auto' },
    ])).toBe('Original task title');
  });

  it('takes the first title_change when the session record has no title', async () => {
    expect(await titleOf([
      { type: 'title', v: 1, title: 'Renamed later', source: 'user' },
      { type: 'session', version: 3 },
      { type: 'message', id: 'm1' },
      { type: 'title_change', id: 't1', title: 'First auto title', source: 'auto' },
      { type: 'title_change', id: 't2', title: 'Renamed later', source: 'user' },
    ])).toBe('First auto title');
  });

  it('returns no title for a session file omp has not written yet', () => {
    expect(originalSessionTitle(join(tmpdir(), 'coral-missing-session.jsonl'))).toBeUndefined();
  });
});

describe('OMP request delivery', () => {
  it('distinguishes request acceptance from event acknowledgement', () => {
    const items = [
      {
        envelope: {
          id: 'request-1', kind: 'request', requestId: 'request-1', body: 'do work', sentAt: '',
          from: { machine: 'remote', harness: 'omp', session: 'sender' },
        },
      },
      {
        envelope: {
          id: 'event-1', kind: 'event', eventType: 'completed', requestId: 'sent-1', body: 'done', sentAt: '',
          from: { machine: 'remote', harness: 'omp', session: 'worker' },
        },
      },
    ];

    expect(deliveryDisposition(items)).toEqual({ ackIds: ['event-1'], acceptRequestIds: ['request-1'] });
    expect(formatDelivery(items)).toContain('Complete it with coral_complete, requestId=request-1');
  });

  it('tells the worker its accepted request was cancelled and that completing it will be refused', () => {
    const text = formatDelivery([{
      envelope: {
        id: 'event-9', kind: 'event', eventType: 'cancelled', requestId: 'req-9', body: 'Request deadline expired.', sentAt: '',
        from: { machine: 'remote', harness: 'omp', session: 'sender' },
      },
    }]);
    expect(text).toContain('REQUEST #req-9 was cancelled by its requester: Request deadline expired.');
    expect(text).toContain('coral_complete for requestId=req-9 will be refused');
  });

  it('uses SSE to wake an idle session and accepts automatically', async () => {
    type ToolDefinition = { name: string; parameters: unknown };
    interface MockContext {
      cwd: string;
      sessionManager: { getSessionId: () => string };
    }
    const tools: ToolDefinition[] = [];
    const messages: Array<{ content: string; deliverAs?: string }> = [];
    const calls: string[] = [];
    let delivered = false;
    let registeredSession: string | undefined;
    const RegisterBody = z.object({ session: z.string() });
    const encoder = new TextEncoder();
    globalThis.fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      const url = String(input);
      calls.push(`${init?.method ?? 'GET'} ${url}`);
      if (url.endsWith('/register')) {
        registeredSession = RegisterBody.parse(JSON.parse(String(init?.body ?? '{}'))).session;
        return Response.json({ brief: '' });
      }
      if (url.includes('/events?')) {
        const stream = new ReadableStream<Uint8Array>({
          start(controller) {
            controller.enqueue(encoder.encode('event: inbox\ndata: {}\n\n'));
            init?.signal?.addEventListener('abort', () => controller.close(), { once: true });
          },
        });
        return new Response(stream, { headers: { 'content-type': 'text/event-stream' } });
      }
      if (url.includes('/inbox?')) {
        if (delivered) return Response.json({ items: [] });
        delivered = true;
        return Response.json({ items: [{
          envelope: {
            id: 'request-1', kind: 'request', requestId: 'request-1', body: 'inspect SSE', sentAt: '',
            from: { machine: 'remote', harness: 'omp', session: 'sender', project: 'coral' },
          },
        }] });
      }
      return Response.json({ ok: true });
    }) as typeof fetch;
    const omp = fakeOmp({
      sendMessage(message: { content: string }, options?: { deliverAs?: string }) { messages.push({ content: message.content, deliverAs: options?.deliverAs }); },
      zod: z,
      registerTool(definition: ToolDefinition) { tools.push(definition); },
    });
    coralOmpHook(omp.pi);
    const context: MockContext = {
      cwd: 'C:\\repo',
      sessionManager: { getSessionId: () => '01234567-89ab-cdef-0123-456789abcdef' },
    };
    await omp.run('session_start', {}, context);
    expect(calls.filter(call => call.includes('POST') && call.endsWith('/register'))).toHaveLength(1);
    expect(registeredSession).toBe('01234567-89ab-cdef-0123-456789abcdef');
    expect(calls.some(call =>
      call.includes('/events?harness=omp&session=01234567-89ab-cdef-0123-456789abcdef')
    )).toBe(true);
    expect(tools.map(tool => tool.name).sort()).toEqual(['coral_complete', 'coral_request']);
    const requestTool = tools.find(tool => tool.name === 'coral_request');
    if (!(requestTool?.parameters instanceof z.ZodObject)) throw new Error('coral_request parameters missing');
    expect(Object.keys(requestTool.parameters.shape).sort()).toEqual(['body', 'mode', 'to']);
    await vi.waitFor(() => {
      expect(calls.some(call => call.includes('POST') && call.endsWith('/accept'))).toBe(true);
      expect(messages[0]).toMatchObject({ deliverAs: 'aside' });
      expect(messages[0]?.content).toContain('inspect SSE');
    });
    await omp.run('session_shutdown', {}, context);
  });

  it('moves the registration to a switched id with previousSession, retrying a failed move', async () => {
    const posts: Array<{ path: string; session?: string; previousSession?: string }> = [];
    const Body = z.object({ session: z.string().optional(), previousSession: z.string().optional() });
    let failedMove = false;
    const inboxReads: string[] = [];
    globalThis.fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      const url = new URL(String(input));
      if (init?.method === 'POST') {
        const body = Body.parse(JSON.parse(String(init.body ?? '{}')));
        posts.push({ path: url.pathname, session: body.session, previousSession: body.previousSession });
        // The first move fails; the hook still holds `old` and must not forget to move it.
        if (url.pathname === '/register' && body.previousSession && !failedMove) {
          failedMove = true;
          return Response.json({ error: 'corald is busy' }, { status: 500 });
        }
        if (url.pathname === '/register' && body.previousSession) return Response.json({ moved: true });
      }
      if (url.pathname === '/events') {
        // corald signals once on subscribe; the hook reads the inbox only after its connect-time register.
        return new Response(new ReadableStream({
          start(c) {
            c.enqueue(new TextEncoder().encode('event: inbox\ndata: {}\n\n'));
            init?.signal?.addEventListener('abort', () => c.close(), { once: true });
          },
        }));
      }
      if (url.pathname === '/inbox') inboxReads.push(url.searchParams.get('session') ?? '');
      return Response.json({ ok: true });
    }) as typeof fetch;
    // With sendMessage the hook reads its inbox on each inbox event; nothing is delivered here.
    const omp = fakeOmp({ sendMessage() { /* empty inbox */ } });
    coralOmpHook(omp.pi);
    const ctx = (id: string) => ({ cwd: 'C:\\repo', sessionManager: { getSessionId: () => id } });
    const registers = () => posts.filter(p => p.path === '/register' || p.path === '/deregister');

    await omp.run('session_start', {}, ctx('old'));
    await omp.run('session_switch', { previousSessionFile: 'C:\\s\\2026_old.jsonl' }, ctx('new'));
    // corald never confirmed the move, so the new event stream's connect registers it again.
    await vi.waitFor(() => expect(inboxReads).toContain('new'), { timeout: 3_000, interval: 20 });
    await omp.run('session_shutdown', {}, ctx('new'));

    // corald moves `old` (registration, inbox, outbox records) to `new`; nothing deregisters it.
    expect(registers()).toEqual([
      { path: '/register', session: 'old' },
      { path: '/register', session: 'new', previousSession: 'old' },
      { path: '/register', session: 'new', previousSession: 'old' },
      { path: '/deregister', session: 'new' },
    ]);
  });

  it('follows the silent session-file moves the core reports, and session_branch', async () => {
    const posts: Array<[string, string | undefined, string | undefined, string | undefined]> = [];
    const streams: string[] = [];
    const Body = z.object({ session: z.string().optional(), activity: z.string().optional(), previousSession: z.string().optional() });
    globalThis.fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      const url = new URL(String(input));
      if (init?.method === 'POST') {
        const body = Body.parse(JSON.parse(String(init.body ?? '{}')));
        posts.push([url.pathname, body.session, body.activity, body.previousSession]);
        if (url.pathname === '/register' && body.previousSession) return Response.json({ moved: true });
      }
      if (url.pathname === '/events') {
        streams.push(url.searchParams.get('session') ?? '');
        return new Response(new ReadableStream({ start(c) { init?.signal?.addEventListener('abort', () => c.close(), { once: true }); } }));
      }
      if (url.pathname === '/inbox') {
        if (url.searchParams.get('session') !== 'm2') return Response.json({ items: [] });
        return Response.json({ items: [{ envelope: {
          id: 'm-1', kind: 'event', eventType: 'completed', requestId: 'req-1', body: 'after the move', sentAt: '',
          from: { machine: 'remote', harness: 'omp', session: 'sender' },
        } }] });
      }
      return Response.json({ ok: true });
    }) as typeof fetch;
    const omp = fakeOmp({});
    coralOmpHook(omp.pi);
    const ctx = (id: string, header: Record<string, unknown> = {}) => ({
      cwd: 'C:\\repo',
      sessionManager: { getSessionId: () => id, getHeader: () => ({ type: 'session', id, ...header }) },
      agent: { kind: 'main', id: 'Main', name: 'main', depth: 0 },
    });
    // omp moves a session off a contested file at a write, with no event: a new id whose header
    // names the id it left, and keeps the first id of the chain as the prompt cache key.
    const movedTo = (id: string, from: string) => ctx(id, { parentSession: from, continuationOf: from, providerPromptCacheKey: 'orig' });
    const { run } = omp;

    await run('session_start', {}, ctx('orig'));
    await run('before_agent_start', {}, ctx('orig'));
    // Two moves in one turn. The core follows each as a message starts; the hook follows once, when
    // the turn ends, from the joined id past both moves through the cache key.
    await run('message_start', {}, movedTo('m1', 'orig'));
    await run('message_start', {}, movedTo('m2', 'm1'));
    await run('agent_end', {}, movedTo('m2', 'm1'));
    expect(await run('before_agent_start', {}, movedTo('m2', 'm1'))).toMatchObject({ message: { content: expect.stringContaining('after the move') } });
    await run('agent_end', {}, movedTo('m2', 'm1'));
    // One more move, which the core reports as moved from the joined id.
    await run('agent_end', {}, movedTo('m3', 'm2'));
    // An id that descends from no joined id is not followed.
    await run('agent_end', {}, ctx('stranger'));
    // /branch, fork-at-entry, and /btw change the id through session_branch.
    await run('session_branch', { reason: 'fork', previousSessionFile: 'C:\\s\\2026_m3.jsonl' }, ctx('forked'));
    // A move right before exit, which the core has not seen, deregisters the joined id without rejoining.
    await run('session_shutdown', {}, movedTo('last', 'forked'));

    // Each register carries the current activity and names the id this process held before.
    expect(posts.filter(([path]) => path !== '/ack')).toEqual([
      ['/register', 'orig', 'idle', undefined],
      ['/status', 'orig', 'working', undefined],
      ['/register', 'm2', 'working', 'orig'],
      ['/status', 'm2', 'idle', undefined],
      ['/status', 'm2', 'working', undefined],
      ['/status', 'm2', 'idle', undefined],
      ['/register', 'm3', 'idle', 'm2'],
      ['/status', 'm3', 'idle', undefined],
      ['/register', 'forked', 'idle', 'm3'],
      ['/deregister', 'forked', undefined, undefined],
    ]);
    expect(posts).toContainEqual(['/ack', 'm2', undefined, undefined]);
    await vi.waitFor(() => expect(streams).toEqual(['orig', 'm2', 'm3', 'forked']));
  });

  it('registers again under the new directory when /move or omp mv moves the session', async () => {
    const posts: Array<[string, string | undefined, string | undefined]> = [];
    const Body = z.object({ session: z.string().optional(), cwd: z.string().optional() });
    globalThis.fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      const url = new URL(String(input));
      if (init?.method === 'POST') {
        const body = Body.parse(JSON.parse(String(init.body ?? '{}')));
        posts.push([url.pathname, body.session, body.cwd]);
      }
      if (url.pathname === '/events') {
        return new Response(new ReadableStream({ start(c) { init?.signal?.addEventListener('abort', () => c.close(), { once: true }); } }));
      }
      if (url.pathname === '/inbox') return Response.json({ items: [] });
      return Response.json({ ok: true });
    }) as typeof fetch;
    const omp = fakeOmp({});
    coralOmpHook(omp.pi);
    // omp keeps the id, tells only its location listeners, and builds each later event's ctx with
    // the new directory.
    let cwd = 'C:\\Projects\\alpha';
    let locationChanged: (() => void) | undefined;
    const sessionManager = {
      getSessionId: () => 's1',
      getCwd: () => cwd,
      getSessionFile: () => `${cwd}\\.omp\\s1.jsonl`,
      onLocationChanged: (listener: () => void) => {
        locationChanged = listener;
        return () => { locationChanged = undefined; };
      },
    };
    const ctx = () => ({ cwd, sessionManager, agent: { kind: 'main', id: 'Main', name: 'main', depth: 0 } });

    await omp.run('session_start', {}, ctx());
    cwd = 'C:\\Projects\\beta';
    locationChanged?.();
    // No turn runs: the move alone puts the session under the new directory.
    await vi.waitFor(() => expect(posts).toContainEqual(['/register', 's1', 'C:\\Projects\\beta']));
    // Let the hook take corald's answer before the turn starts.
    await new Promise(resolve => setTimeout(resolve, 20));
    await omp.run('before_agent_start', {}, ctx());
    await omp.run('agent_end', {}, ctx());
    await omp.run('session_shutdown', {}, ctx());

    expect(posts).toEqual([
      ['/register', 's1', 'C:\\Projects\\alpha'],
      ['/register', 's1', 'C:\\Projects\\beta'],
      ['/status', 's1', 'C:\\Projects\\beta'],
      ['/status', 's1', 'C:\\Projects\\beta'],
      ['/deregister', 's1', undefined],
    ]);
  });

  describe('across a session move', () => {
    interface ToolDef { name: string; execute: (id: string, params: unknown) => Promise<{ isError?: boolean; details?: unknown }> }
    const MovePost = z.object({
      session: z.string().optional(),
      activity: z.string().optional(),
      previousSession: z.string().optional(),
      previousSessionEnded: z.boolean().optional(),
    });
    type MovePost = z.infer<typeof MovePost> & { path: string };

    // Fake corald that records every POST. `answer` may answer one instead of the healthy default;
    // event streams stay open and the inbox is empty.
    function movingCorald(answer: (post: MovePost) => Response | undefined): MovePost[] {
      const posts: MovePost[] = [];
      globalThis.fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
        const url = new URL(String(input));
        if (url.pathname === '/events') {
          return new Response(new ReadableStream({ start(c) { init?.signal?.addEventListener('abort', () => c.close(), { once: true }); } }));
        }
        if (url.pathname === '/inbox') return Response.json({ items: [] });
        const post = { path: url.pathname, ...MovePost.parse(JSON.parse(String(init?.body ?? '{}'))) };
        posts.push(post);
        return answer(post) ?? Response.json(url.pathname === '/register' ? { brief: '' } : { ok: true });
      }) as typeof fetch;
      return posts;
    }

    function loadHook(): { run: (event: string, payload: unknown, context: unknown) => Promise<unknown>; tool: (name: string) => ToolDef } {
      const tools: ToolDef[] = [];
      const omp = fakeOmp({
        zod: z,
        registerTool(def: ToolDef) { tools.push(def); },
      });
      coralOmpHook(omp.pi);
      return {
        run: omp.run,
        tool(name) {
          const found = tools.find(tool => tool.name === name);
          if (!found) throw new Error(`${name} tool missing`);
          return found;
        },
      };
    }

    const ctx = (id: string, header: Record<string, unknown> = {}) => ({
      cwd: 'C:\\repo',
      sessionManager: { getSessionId: () => id, getHeader: () => ({ type: 'session', id, ...header }) },
      agent: { kind: 'main', id: 'Main' },
    });

    it.each([
      {
        corald: 'an older corald that ignores previousSession',
        answer: { brief: '' },
        lifecycle: [['/register', 'old'], ['/register', 'new'], ['/deregister', 'old'], ['/deregister', 'new']],
        completesAs: 'old',
      },
      {
        corald: 'a corald that declines the move',
        answer: { brief: '', moved: false },
        lifecycle: [['/register', 'old'], ['/register', 'new'], ['/deregister', 'new']],
        completesAs: 'old',
      },
      {
        corald: 'a corald that moved the old id',
        answer: { brief: '', moved: true },
        lifecycle: [['/register', 'old'], ['/register', 'new'], ['/deregister', 'new']],
        completesAs: 'new',
      },
    ])('moves queued submits and deregisters the old id as told by $corald', async ({ answer, lifecycle, completesAs }) => {
      let completeUp = false;
      const posts = movingCorald(post => {
        if (post.path === '/register' && post.previousSession) return Response.json(answer);
        if (post.path === '/complete' && !completeUp) return Response.json({ error: 'corald is busy' }, { status: 503 });
        return undefined;
      });
      const hook = loadHook();
      await hook.run('session_start', {}, ctx('old'));
      const result = await hook.tool('coral_complete').execute('call-1', { requestId: 'req-old', body: 'finished before the branch' });
      expect(result.details).toMatchObject({ status: 'pending' });

      await hook.run('session_branch', { reason: 'branch', previousSessionFile: 'C:\\s\\2026_old.jsonl' }, ctx('new'));
      // Only a completion whose request corald moved follows it to the new id.
      const entry: unknown = JSON.parse(await readFile(join(queueDir, 'complete-req-old.json'), 'utf8'));
      expect(entry).toMatchObject({ session: completesAs, payload: { session: completesAs } });
      completeUp = true;
      await hook.run('session_shutdown', {}, ctx('new'));

      expect(posts.filter(p => p.path === '/register' || p.path === '/deregister').map(p => [p.path, p.session])).toEqual(lifecycle);
      expect(await readdir(queueDir)).toEqual([]);
    });

    it('registers an unconfirmed move again at the next turn boundary instead of posting /status', async () => {
      let failures = 0;
      const posts = movingCorald(post => {
        if (post.path !== '/register' || !post.previousSession) return undefined;
        if (failures === 0) return Response.json({ brief: '', moved: true });
        failures -= 1;
        return Response.json({ error: 'corald is busy' }, { status: 500 });
      });
      const hook = loadHook();
      const registersOf = (id: string) => posts.filter(p => p.path === '/register' && p.session === id).length;

      await hook.run('session_start', {}, ctx('old'));
      // The switch's register and the new event stream's connect-time register both fail; the
      // stream then stays up, so it would not register again until it reconnects.
      failures = 2;
      await hook.run('session_switch', { reason: 'new', previousSessionFile: 'C:\\s\\2026_old.jsonl' }, ctx('new'));
      await vi.waitFor(() => expect(registersOf('new')).toBe(2), { timeout: 3_000, interval: 20 });
      await hook.run('before_agent_start', {}, ctx('new'));
      await hook.run('agent_end', {}, ctx('new'));
      // A branch whose two registers fail is confirmed by the idle post.
      failures = 2;
      await hook.run('session_branch', { reason: 'branch', previousSessionFile: 'C:\\s\\2026_new.jsonl' }, ctx('branched'));
      await vi.waitFor(() => expect(registersOf('branched')).toBe(2), { timeout: 3_000, interval: 20 });
      await hook.run('agent_end', {}, ctx('branched'));
      await hook.run('before_agent_start', {}, ctx('branched'));
      await hook.run('session_shutdown', {}, ctx('branched'));

      expect(posts.map(p => [p.path, p.session, p.activity, p.previousSession, p.previousSessionEnded])).toEqual([
        ['/register', 'old', 'idle', undefined, undefined],
        ['/register', 'new', 'idle', 'old', true],
        ['/register', 'new', 'idle', 'old', true],
        ['/register', 'new', 'working', 'old', true],
        ['/status', 'new', 'idle', undefined, undefined],
        ['/register', 'branched', 'idle', 'new', undefined],
        ['/register', 'branched', 'idle', 'new', undefined],
        ['/register', 'branched', 'idle', 'new', undefined],
        ['/status', 'branched', 'working', undefined, undefined],
        ['/deregister', 'branched', undefined, undefined, undefined],
      ]);
    });

    it('tells corald a /new or /resume ended the old conversation, but not a /fork, a branch, or a silent move', async () => {
      const posts = movingCorald(post => (post.path === '/register' && post.previousSession ? Response.json({ brief: '', moved: true }) : undefined));
      const hook = loadHook();
      const switchTo = (reason: string, from: string, to: string) =>
        hook.run('session_switch', { reason, previousSessionFile: `C:\\s\\2026_${from}.jsonl` }, ctx(to));

      await hook.run('session_start', {}, ctx('a'));
      await switchTo('new', 'a', 'b');
      await switchTo('fork', 'b', 'c');
      await hook.run('session_branch', { reason: 'branch', previousSessionFile: 'C:\\s\\2026_c.jsonl' }, ctx('d'));
      // A silent move, which the core reports as moved from d.
      await hook.run('agent_end', {}, ctx('e', { parentSession: 'd', continuationOf: 'd' }));
      await switchTo('resume', 'e', 'f');
      await hook.run('session_shutdown', {}, ctx('f'));

      expect(posts.filter(p => p.path === '/register').map(p => [p.session, p.previousSession, p.previousSessionEnded])).toEqual([
        ['a', undefined, undefined],
        ['b', 'a', true],
        ['c', 'b', undefined],
        ['d', 'c', undefined],
        ['e', 'd', undefined],
        ['f', 'e', true],
      ]);
    });

    it('moves the requests back when /resume returns to the session the last fork or branch left', async () => {
      const posts = movingCorald(post => (post.path === '/register' && post.previousSession ? Response.json({ brief: '', moved: true }) : undefined));
      const hook = loadHook();
      const resume = (from: string, to: string) =>
        hook.run('session_switch', { reason: 'resume', previousSessionFile: `C:\\s\\2026_${from}.jsonl` }, ctx(to));

      await hook.run('session_start', {}, ctx('a'));
      // An RPC branch, then /resume of the session it left.
      await hook.run('session_branch', { reason: 'branch', previousSessionFile: 'C:\\s\\2026_a.jsonl' }, ctx('b'));
      await resume('b', 'a');
      // A /fork, then /resume of the session it left.
      await hook.run('session_switch', { reason: 'fork', previousSessionFile: 'C:\\s\\2026_a.jsonl' }, ctx('c'));
      await resume('c', 'a');
      // Only the session the last branch or fork left still holds its requests: the abandoned
      // branch, or the branch source after a resume elsewhere, is another conversation.
      await resume('a', 'b');
      await hook.run('session_branch', { reason: 'branch', previousSessionFile: 'C:\\s\\2026_b.jsonl' }, ctx('d'));
      await resume('d', 'x');
      await resume('x', 'b');
      await hook.run('session_shutdown', {}, ctx('b'));

      expect(posts.filter(p => p.path === '/register').map(p => [p.session, p.previousSession, p.previousSessionEnded])).toEqual([
        ['a', undefined, undefined],
        ['b', 'a', undefined],
        ['a', 'b', undefined],
        ['c', 'a', undefined],
        ['a', 'c', undefined],
        ['b', 'a', true],
        ['d', 'b', undefined],
        ['x', 'd', true],
        ['b', 'x', true],
      ]);
    });

    it('sends a completion the old conversation finished before the register that ends it', async () => {
      let switched = false;
      const order: string[] = [];
      movingCorald(post => {
        if (post.path === '/complete') {
          if (!switched) return Response.json({ error: 'corald is busy' }, { status: 503 });
          order.push('complete');
        }
        if (post.path === '/register' && post.previousSession) {
          order.push(post.previousSessionEnded ? 'move ending the conversation' : 'move');
          return Response.json({ brief: '', moved: true });
        }
        return undefined;
      });
      const hook = loadHook();
      await hook.run('session_start', {}, ctx('old'));
      const result = await hook.tool('coral_complete').execute('call-1', { requestId: 'req-old', body: 'finished before /new' });
      expect(result.details).toMatchObject({ status: 'pending' });

      switched = true;
      await hook.run('session_switch', { reason: 'new', previousSessionFile: 'C:\\s\\2026_old.jsonl' }, ctx('new'));
      // corald fails the old id's accepted requests on that register, so the completion goes first.
      expect(order.at(-1)).toBe('move ending the conversation');
      expect(order.slice(0, -1)).toContain('complete');
      expect(await readdir(queueDir)).toEqual([]);
      await hook.run('session_shutdown', {}, ctx('new'));
    });
  });

  it('stays off a session another live process holds until it moves or the owner exits', async () => {
    const posts: Array<[string, string | undefined, string | undefined, string | undefined]> = [];
    const streams: string[] = [];
    const inboxReads: string[] = [];
    const pids: Array<number | undefined> = [];
    let ownerAlive = true;
    const Body = z.object({ session: z.string().optional(), activity: z.string().optional(), previousSession: z.string().optional(), pid: z.number().optional() });
    globalThis.fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      const url = new URL(String(input));
      if (init?.method === 'POST') {
        const body = Body.parse(JSON.parse(String(init.body ?? '{}')));
        pids.push(body.pid);
        posts.push([url.pathname, body.session, body.activity, body.previousSession]);
        if (url.pathname === '/register' && body.session === 'owned' && ownerAlive) {
          return Response.json({ error: 'session held by a live process', heldBy: 4242 }, { status: 409 });
        }
        if (url.pathname === '/register') return Response.json({ brief: `brief for ${body.session}` });
      }
      if (url.pathname === '/events') {
        streams.push(url.searchParams.get('session') ?? '');
        return new Response(new ReadableStream({ start(c) { init?.signal?.addEventListener('abort', () => c.close(), { once: true }); } }));
      }
      if (url.pathname === '/inbox') {
        inboxReads.push(url.searchParams.get('session') ?? '');
        return Response.json({ items: [] });
      }
      return Response.json({ ok: true });
    }) as typeof fetch;
    const load = () => {
      const omp = fakeOmp({});
      coralOmpHook(omp.pi);
      return omp.run;
    };
    const ctx = (id: string, header: Record<string, unknown> = {}) => ({
      cwd: 'C:\\repo',
      sessionManager: { getSessionId: () => id, getHeader: () => ({ type: 'session', id, ...header }) },
      agent: { kind: 'main', id: 'Main' },
    });

    // A second terminal resumed a session that another live process still owns.
    const copy = load();
    await copy('session_start', {}, ctx('owned'));
    expect(await copy('before_agent_start', {}, ctx('owned'))).toBeUndefined();
    // omp moves the copy to a new id at its first write in the turn. The core follows as the next
    // message starts, and the copy joins under that id when the turn ends.
    const moved = ctx('copy-id', { parentSession: 'owned', continuationOf: 'owned' });
    await copy('message_start', {}, moved);
    await copy('agent_end', {}, moved);
    expect(await copy('before_agent_start', {}, moved)).toMatchObject({ message: { content: 'brief for copy-id' } });
    await copy('session_shutdown', {}, moved);

    // The copy never held `owned`, so its move names no previousSession: the owner keeps its inbox.
    expect(posts).toEqual([
      ['/register', 'owned', 'idle', undefined],
      ['/register', 'owned', 'idle', undefined], // standby retries at each turn start
      ['/register', 'copy-id', 'idle', undefined],
      ['/status', 'copy-id', 'idle', undefined],
      ['/status', 'copy-id', 'working', undefined],
      ['/deregister', 'copy-id', undefined, undefined],
    ]);
    expect(streams).toEqual(['copy-id']);
    expect(inboxReads).toEqual(['copy-id']);

    // A copy that never moves takes the session over at its first turn after the owner exits.
    posts.length = 0;
    const late = load();
    await late('session_start', {}, ctx('owned'));
    ownerAlive = false;
    expect(await late('before_agent_start', {}, ctx('owned'))).toMatchObject({ message: { content: 'brief for owned' } });
    await late('session_shutdown', {}, ctx('owned'));
    expect(posts).toEqual([
      ['/register', 'owned', 'idle', undefined],
      ['/register', 'owned', 'idle', undefined],
      ['/status', 'owned', 'working', undefined],
      ['/deregister', 'owned', undefined, undefined],
    ]);
    await vi.waitFor(() => expect(streams).toEqual(['copy-id', 'owned']));
    // Every register, status, and deregister names this process so corald can tell owners apart.
    expect(new Set(pids)).toEqual(new Set([process.pid]));
  });

  it('stays working across a scheduled continuation but posts idle for a background-job wait', async () => {
    const statuses: Array<string | undefined> = [];
    const Body = z.object({ activity: z.string().optional() });
    globalThis.fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      const url = new URL(String(input));
      if (init?.method === 'POST' && url.pathname === '/status') {
        statuses.push(Body.parse(JSON.parse(String(init.body ?? '{}'))).activity);
      }
      if (url.pathname === '/events') return new Response(new ReadableStream({ start(c) { init?.signal?.addEventListener('abort', () => c.close(), { once: true }); } }));
      if (url.pathname === '/inbox') return Response.json({ items: [] });
      return Response.json({ ok: true });
    }) as typeof fetch;
    const omp = fakeOmp({});
    coralOmpHook(omp.pi);
    const ctx = { cwd: 'C:\\repo', sessionManager: { getSessionId: () => 's1' }, agent: { kind: 'main', id: 'Main' } };
    const run = (event: string, payload: unknown) => omp.run(event, payload, ctx);

    await run('session_start', {});
    await run('agent_end', { willContinue: true }); // auto-retry scheduled: stays working
    expect(statuses).toEqual([]);
    await run('agent_end', { willContinue: true, awaitingAsyncWork: true }); // background-job wait
    // A cancelled or exhausted auto-retry ends the run with a plain agent_end (omp >= 18.21.0).
    await run('agent_end', {});

    expect(statuses).toEqual(['idle', 'idle']);
  });

  // omp starts the turn of a Coral delivery or a background job's result without before_agent_start.
  it('shows a woken turn as working, a typed turn only once, and never a subagent turn', async () => {
    const statuses: Array<string | undefined> = [];
    const Body = z.object({ activity: z.string().optional() });
    globalThis.fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      const url = new URL(String(input));
      if (init?.method === 'POST' && url.pathname === '/status') {
        const { activity } = Body.parse(JSON.parse(String(init.body ?? '{}')));
        // `working` is the slower post; the `idle` of a turn that ends meanwhile must still land last.
        if (activity === 'working') await new Promise(resolve => setTimeout(resolve, 50));
        statuses.push(activity);
      }
      if (url.pathname === '/events') return new Response(new ReadableStream({ start(c) { init?.signal?.addEventListener('abort', () => c.close(), { once: true }); } }));
      if (url.pathname === '/inbox') return Response.json({ items: [] });
      return Response.json({ ok: true });
    }) as typeof fetch;
    const omp = fakeOmp({});
    coralOmpHook(omp.pi);
    const ctx = { cwd: 'C:\\repo', sessionManager: { getSessionId: () => 's1' }, agent: { kind: 'main', id: 'Main' } };
    const run = (event: string, payload: unknown = {}) => omp.run(event, payload, ctx);

    await run('session_start');
    // Woken, and the turn ends before the first post landed.
    const started = run('agent_start');
    await new Promise(resolve => setTimeout(resolve, 10));
    await Promise.all([started, run('agent_end')]);
    expect(statuses).toEqual(['working', 'idle']);
    await run('before_agent_start');
    await run('agent_start');
    await run('agent_end');
    expect(statuses).toEqual(['working', 'idle', 'working', 'idle']);

    const child = fakeOmp({});
    coralOmpHook(child.pi);
    const childCtx = { ...ctx, sessionManager: { getSessionId: () => 'child' }, agent: { kind: 'sub', id: 'Sub', name: 'task', depth: 1 } };
    await child.run('session_start', {}, childCtx);
    await child.run('agent_start', {}, childCtx);
    expect(statuses).toHaveLength(4);
  });

  // omp names the session in memory and calls the name listener, but writes the `title_change`
  // only into a session file that exists, and creates the file at the first assistant message. A
  // session named while its first reply still streams has its name in memory only, so the hook
  // must not wait for the file: a coral_request in that turn would go out untitled.
  it('publishes a title omp names before it writes the session file', async () => {
    const posts: Array<{ path: string; title?: string; activity?: string }> = [];
    const Body = z.object({ title: z.string().optional(), activity: z.string().optional() });
    globalThis.fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      const url = new URL(String(input));
      if (init?.method === 'POST' && (url.pathname === '/register' || url.pathname === '/status')) {
        posts.push({ path: url.pathname, ...Body.parse(JSON.parse(String(init.body ?? '{}'))) });
      }
      if (url.pathname === '/events') return new Response(new ReadableStream({ start(c) { init?.signal?.addEventListener('abort', () => c.close(), { once: true }); } }));
      if (url.pathname === '/inbox') return Response.json({ items: [] });
      return Response.json({ ok: true });
    }) as typeof fetch;
    // omp holds an empty name until it names the session.
    let name = '';
    const nameListeners = new Set<() => void>();
    const ctx = {
      cwd: 'C:\\repo',
      agent: { kind: 'main', id: 'Main' },
      sessionManager: {
        getSessionId: () => 's1',
        getSessionFile: () => join(queueDir, 'not-written-yet.jsonl'),
        getHeader: () => ({ type: 'session', id: 's1', title: '' }),
        getSessionName: () => name,
        onSessionNameChanged: (listener: () => void) => {
          nameListeners.add(listener);
          return () => { nameListeners.delete(listener); };
        },
      },
    };
    const omp = fakeOmp({});
    coralOmpHook(omp.pi);
    await omp.run('session_start', {}, ctx);
    await omp.run('before_agent_start', {}, ctx);
    expect(posts).toEqual([{ path: '/register', activity: 'idle' }, { path: '/status', activity: 'working' }]);

    name = 'Explain TCP congestion control';
    for (const listener of nameListeners) listener();
    await vi.waitFor(() => expect(posts.at(-1)).toEqual({ path: '/status', title: name, activity: 'working' }), { timeout: 3_000, interval: 20 });
    await omp.run('session_shutdown', {}, ctx);
    expect(nameListeners.size).toBe(0);
  });

  describe('after /clear or a rewind (session_clear, session_tree)', () => {
    interface ToolDef { name: string; execute: (id: string, params: unknown) => Promise<{ details?: unknown }> }
    interface Sent { content: string; deliverAs?: string; details?: unknown }
    // The entries omp's getBranch returns: the root to the current leaf.
    let branch: unknown[] = [];
    beforeEach(() => { branch = []; });
    const ctx = { cwd: 'C:\\repo', sessionManager: { getSessionId: () => 'worker', getBranch: () => branch }, agent: { kind: 'main', id: 'Main' } };
    // An accepted request as corald's /accepted lists it.
    const accepted = (requestId: string) => ({
      envelope: {
        id: requestId, kind: 'request' as const, requestId, body: `work for ${requestId}`, sentAt: '',
        from: { machine: 'remote', harness: 'omp', session: 'sender', project: 'coral' },
      },
      acceptedAt: '2026-11-20T00:00:00.000Z',
    });

    // Fake corald: the brief comes with every register, `answer` answers /accepted, and every other
    // POST that corald takes is logged by path. `complete` may refuse a /complete first.
    function clearCorald(answer: () => Response, complete: (requestId: string) => Response | undefined = () => undefined): string[] {
      const log: string[] = [];
      globalThis.fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
        const url = new URL(String(input));
        if (url.pathname === '/events') {
          return new Response(new ReadableStream({ start(c) { init?.signal?.addEventListener('abort', () => c.close(), { once: true }); } }));
        }
        if (url.pathname === '/inbox') return Response.json({ items: [] });
        if (url.pathname === '/accepted') {
          log.push(`GET /accepted ${url.searchParams.get('session')}`);
          return answer();
        }
        if (url.pathname === '/complete') {
          const refused = complete(z.object({ requestId: z.string() }).parse(JSON.parse(String(init?.body ?? '{}'))).requestId);
          if (refused) return refused;
        }
        log.push(`POST ${url.pathname}`);
        return Response.json(url.pathname === '/register' ? { brief: 'spawn brief' } : { ok: true });
      }) as typeof fetch;
      return log;
    }

    // Without `aside` (no sendMessage), only a turn start reads /accepted.
    function load(aside = true): { run: (event: string) => Promise<unknown>; tool: (name: string) => ToolDef; messages: Sent[] } {
      const tools: ToolDef[] = [];
      const messages: Sent[] = [];
      const omp = fakeOmp({
        sendMessage: aside
          ? (message: { content: string; details?: unknown }, options?: { deliverAs?: string }) => {
            messages.push({ content: message.content, deliverAs: options?.deliverAs, details: message.details });
          }
          : undefined,
        zod: z,
        registerTool(def: ToolDef) { tools.push(def); },
      });
      coralOmpHook(omp.pi);
      return {
        run: event => omp.run(event, {}, ctx),
        tool(name) {
          const found = tools.find(tool => tool.name === name);
          if (!found) throw new Error(`${name} tool missing`);
          return found;
        },
        messages,
      };
    }

    it('re-delivers the requests it accepted, with the brief, as an aside', async () => {
      const open = new Set(['req-a', 'req-b']);
      let completeUp = false;
      const log = clearCorald(() => Response.json({ items: [...open].map(accepted) }), requestId => {
        if (!completeUp) return Response.json({ error: 'corald is busy' }, { status: 503 });
        open.delete(requestId);
        return undefined;
      });
      const hook = load();
      await hook.run('session_start');
      expect(await hook.run('before_agent_start')).toMatchObject({ message: { content: 'spawn brief' } });
      // The old conversation finished req-b, but corald has not taken the completion yet.
      const done = await hook.tool('coral_complete').execute('call-1', { requestId: 'req-b', body: 'done' });
      expect(done.details).toMatchObject({ status: 'pending' });
      await hook.run('agent_end');

      completeUp = true;
      await hook.run('session_clear');
      await vi.waitFor(() => expect(hook.messages).toHaveLength(1), { timeout: 3_000, interval: 20 });
      // omp runs an aside's turn without before_agent_start, so the brief comes with the requests.
      expect(hook.messages[0]).toMatchObject({ deliverAs: 'aside', content: `spawn brief\n\n${formatReoffer([accepted('req-a')])}` });
      expect(hook.messages[0]?.details).toMatchObject({ items: [{ kind: 'request', requestId: 'req-a' }] });
      // The queued completion went out before corald listed the open requests, and nothing was
      // accepted again: corald already has these accepted.
      expect(log.indexOf('POST /complete')).toBeGreaterThanOrEqual(0);
      expect(log.indexOf('POST /complete')).toBeLessThan(log.indexOf('GET /accepted worker'));
      expect(log).not.toContain('POST /accept');

      // The brief and the requests came back once.
      expect(await hook.run('before_agent_start')).toBeUndefined();
      expect(log.filter(entry => entry.startsWith('GET /accepted'))).toHaveLength(1);

      // With nothing open, nothing wakes the session, and the brief waits for the next turn.
      open.clear();
      await hook.run('session_clear');
      await vi.waitFor(() => expect(log.filter(entry => entry.startsWith('GET /accepted'))).toHaveLength(2), { timeout: 3_000, interval: 20 });
      expect(await hook.run('before_agent_start')).toMatchObject({ message: { content: 'spawn brief', display: false } });
      expect(hook.messages).toHaveLength(1);
      await hook.run('session_shutdown');
    });

    it('reads a failed /accepted again at the next turn start, and stops at an older corald', async () => {
      let answer = (): Response => Response.json({ error: 'corald is busy' }, { status: 503 });
      const log = clearCorald(() => answer());
      const reads = () => log.filter(entry => entry.startsWith('GET /accepted')).length;
      const hook = load(false);
      await hook.run('session_start');
      await hook.run('before_agent_start');

      await hook.run('session_clear');
      expect(await hook.run('before_agent_start')).toMatchObject({ message: { content: 'spawn brief', display: false } });
      expect(reads()).toBe(1);
      answer = () => Response.json({ items: [accepted('req-a')] });
      expect(await hook.run('before_agent_start')).toMatchObject({
        message: {
          content: formatReoffer([accepted('req-a')]),
          display: true,
          details: { items: [{ kind: 'request', requestId: 'req-a' }] },
        },
      });
      expect(reads()).toBe(2);

      // A corald without /accepted answers 404: the brief comes back, and the hook reads no more.
      answer = () => Response.json({ error: 'not found' }, { status: 404 });
      await hook.run('session_clear');
      expect(await hook.run('before_agent_start')).toMatchObject({ message: { content: 'spawn brief', display: false } });
      expect(await hook.run('before_agent_start')).toBeUndefined();
      expect(reads()).toBe(3);
      await hook.run('session_shutdown');
    });

    it('after a rewind, brings back at the next turn start only what the conversation no longer holds', async () => {
      const log = clearCorald(() => Response.json({ items: [accepted('req-kept'), accepted('req-dropped')] }));
      const reads = () => log.filter(entry => entry.startsWith('GET /accepted')).length;
      const hook = load();
      // A `coral.delivery` entry as omp's session file records it.
      const delivery = (content: string, requestIds: string[] = []) => ({
        type: 'custom_message', customType: 'coral.delivery', content, display: true,
        details: { items: requestIds.map(requestId => ({ kind: 'request', requestId })) },
      });
      const full = [{ type: 'message' }, delivery('spawn brief'), delivery('req-kept', ['req-kept']), { type: 'message' }, delivery('req-dropped', ['req-dropped'])];
      await hook.run('session_start');
      expect(await hook.run('before_agent_start')).toMatchObject({ message: { content: 'spawn brief' } });

      // A rewind past req-dropped's delivery sends nothing, and a /tree move back before the next
      // turn leaves nothing to bring back.
      branch = full.slice(0, 4);
      await hook.run('session_tree');
      branch = full;
      await hook.run('session_tree');
      expect(await hook.run('before_agent_start')).toBeUndefined();
      expect(reads()).toBe(1);

      branch = full.slice(0, 4);
      await hook.run('session_tree');
      expect(await hook.run('before_agent_start')).toMatchObject({
        message: { content: formatReoffer([accepted('req-dropped')]), display: true, details: { items: [{ kind: 'request', requestId: 'req-dropped' }] } },
      });
      // A rewind past the first prompt drops the brief too, and so does one to a leaf after /clear.
      for (const rewound of [[], [...full, { type: 'reset_boundary' }, { type: 'message' }]]) {
        branch = rewound;
        await hook.run('session_tree');
        expect(await hook.run('before_agent_start')).toMatchObject({
          message: { content: `spawn brief\n\n${formatReoffer([accepted('req-kept'), accepted('req-dropped')])}` },
        });
      }
      expect(hook.messages).toEqual([]);
      expect(log.filter(entry => entry.startsWith('POST /register'))).toHaveLength(1);
      await hook.run('session_shutdown');
    });

    it('after a compaction, brings back what it dropped: at once in a running turn, else with the next turn', async () => {
      clearCorald(() => Response.json({ items: [accepted('req-kept'), accepted('req-dropped')] }));
      const hook = load();
      const delivery = (id: string, content: string, requestIds: string[] = []) => ({
        id, type: 'custom_message', customType: 'coral.delivery', content, display: true,
        details: { items: requestIds.map(requestId => ({ kind: 'request', requestId })) },
      });
      const before = [delivery('e1', 'spawn brief'), delivery('e2', 'req-dropped', ['req-dropped']), delivery('e3', 'req-kept', ['req-kept'])];
      const compacted = [...before, { type: 'compaction', id: 'c1', summary: 'req-dropped is open', firstKeptEntryId: 'e3' }];
      await hook.run('session_start');
      await hook.run('before_agent_start');
      branch = before;

      // An automatic compaction in a running turn, which gets no before_agent_start any more.
      await hook.run('agent_start');
      branch = compacted;
      await hook.run('session_compact');
      await vi.waitFor(() => expect(hook.messages).toHaveLength(1), { timeout: 3_000, interval: 20 });
      expect(hook.messages[0]).toMatchObject({ content: `spawn brief\n\n${formatReoffer([accepted('req-dropped')])}` });
      await hook.run('agent_end');

      // A manual /compact of an idle session starts no turn. A typed turn carries the requests...
      await hook.run('session_compact');
      await new Promise(resolve => setTimeout(resolve, 50));
      expect(hook.messages).toHaveLength(1);
      expect(await hook.run('before_agent_start')).toMatchObject({
        message: { content: `spawn brief\n\n${formatReoffer([accepted('req-dropped')])}` },
      });
      await hook.run('agent_start');
      await hook.run('agent_end');

      // ...and so does a turn that something else woke.
      await hook.run('session_compact');
      await hook.run('agent_start');
      await vi.waitFor(() => expect(hook.messages).toHaveLength(2), { timeout: 3_000, interval: 20 });
      await hook.run('session_shutdown');
    });
  });

  it('keeps a subagent off the bus when omp rebinds the extension per session (ctx.agent)', async () => {
    interface ToolDef { name: string; execute: (id: string, params: unknown) => Promise<{ isError?: boolean }> }
    const posts: Array<{ path: string; body: Record<string, unknown> }> = [];
    globalThis.fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      const url = new URL(String(input));
      if (init?.method === 'POST') posts.push({ path: url.pathname, body: z.record(z.string(), z.unknown()).parse(JSON.parse(String(init.body ?? '{}'))) });
      if (url.pathname === '/register') return Response.json({ brief: 'spawn brief' });
      if (url.pathname === '/events') return new Response(new ReadableStream({ start(c) { init?.signal?.addEventListener('abort', () => c.close(), { once: true }); } }));
      if (url.pathname === '/inbox') return Response.json({ items: [] });
      return Response.json({ requestId: 'req-1', status: 'submitted' });
    }) as typeof fetch;
    // omp >= 18.3.2 calls the factory once per session, so each gets its own closure and the
    // subagent's session_start is the first one its closure sees.
    const load = () => {
      const tools: ToolDef[] = [];
      const omp = fakeOmp({
        zod: z,
        registerTool(def: ToolDef) { tools.push(def); },
      });
      coralOmpHook(omp.pi);
      return { run: omp.run, tools };
    };
    const main = load();
    const sub = load();
    const mainCtx = { cwd: 'C:\\repo', sessionManager: { getSessionId: () => 'main-id' }, agent: { kind: 'main', id: 'Main', name: 'main', depth: 0 } };
    const subCtx = (id: string) => ({ cwd: 'C:\\repo', sessionManager: { getSessionId: () => id }, agent: { kind: 'sub', id: 'Worker', name: 'task', depth: 1, parentId: 'Main' } });

    await sub.run('session_start', {}, subCtx('sub-id'));
    await main.run('session_start', {}, mainCtx);
    expect(await sub.run('before_agent_start', {}, subCtx('sub-id'))).toBeUndefined();
    // A subagent's own session switch must not move anything onto the bus either.
    await sub.run('session_switch', { previousSessionFile: 'C:\\s\\2026_sub-id.jsonl' }, subCtx('sub-id-2'));
    const briefed = await main.run('before_agent_start', {}, mainCtx);
    expect(briefed).toMatchObject({ message: { content: 'spawn brief' } });
    const subRequest = sub.tools.find(tool => tool.name === 'coral_request');
    if (!subRequest) throw new Error('coral_request tool missing');
    expect((await subRequest.execute('call-1', { to: 'remote/coral/omp/@worker', body: 'from child' })).isError).toBeFalsy();
    await sub.run('session_shutdown', {}, subCtx('sub-id-2'));
    await main.run('session_shutdown', {}, mainCtx);

    expect(posts.filter(p => p.path !== '/request').map(p => [p.path, p.body.session])).toEqual([
      ['/register', 'main-id'],
      ['/status', 'main-id'],
      ['/deregister', 'main-id'],
    ]);
    // The child's outbound request carries no session of its own; ppid lets corald attribute it
    // to this process's top-level registration.
    expect(posts.find(p => p.path === '/request')?.body).toMatchObject({ from: { session: '' }, ppid: process.pid });
  });

  it('re-registers the session after corald restarts and the event stream reconnects', async () => {
    const registers: Array<string | undefined> = [];
    const Body = z.object({ session: z.string().optional() });
    let streams = 0;
    globalThis.fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      const url = new URL(String(input));
      if (url.pathname === '/register') registers.push(Body.parse(JSON.parse(String(init?.body ?? '{}'))).session);
      if (url.pathname === '/events') {
        streams += 1;
        // The first stream ends at once, as it does when corald restarts and forgets the
        // registry. The reconnected stream stays open.
        const first = streams === 1;
        return new Response(new ReadableStream({
          start(c) {
            if (first) c.close();
            else init?.signal?.addEventListener('abort', () => c.close(), { once: true });
          },
        }));
      }
      return Response.json({ ok: true });
    }) as typeof fetch;
    const omp = fakeOmp({});
    coralOmpHook(omp.pi);
    const ctx = { cwd: 'C:\\repo', sessionManager: { getSessionId: () => 'headless' } };

    await omp.run('session_start', {}, ctx);
    await vi.waitFor(() => {
      expect(streams).toBe(2);
      expect(registers).toEqual(['headless', 'headless']);
    }, { timeout: 3_000, interval: 20 });
    await omp.run('session_shutdown', {}, ctx);
  });

  it('reports a slow but successful submit as success instead of a false timeout failure', async () => {
    interface ToolDef { name: string; execute: (id: string, params: unknown) => Promise<{ isError?: boolean; content?: Array<{ text: string }> }> }
    const tools: ToolDef[] = [];
    globalThis.fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      const url = new URL(String(input));
      if (url.pathname === '/register') return Response.json({ brief: '' });
      if (url.pathname === '/events') {
        return new Response(new ReadableStream({ start(c) { init?.signal?.addEventListener('abort', () => c.close(), { once: true }); } }));
      }
      if (url.pathname === '/request') {
        // A busy corald answers after the short housekeeping deadline but well within the submit
        // deadline. The old fixed 2500 ms client abort turned this successful submit into a false
        // "corald unreachable ... timed out" failure the agent could not tell from a real drop.
        await new Promise(resolve => setTimeout(resolve, 3_000));
        return Response.json({ requestId: 'req-slow', status: 'submitted' });
      }
      return Response.json({ ok: true });
    }) as typeof fetch;
    const omp = fakeOmp({
      zod: z,
      registerTool(def: ToolDef) { tools.push(def); },
    });
    coralOmpHook(omp.pi);
    const ctx = { cwd: 'C:\\repo', sessionManager: { getSessionId: () => 'headless' } };
    await omp.run('session_start', {}, ctx);
    const requestTool = tools.find(tool => tool.name === 'coral_request');
    if (!requestTool) throw new Error('coral_request tool missing');
    const result = await requestTool.execute('call-1', { to: 'remote/coral/omp/@worker', body: 'slow submit' });
    expect(result.isError).toBeFalsy();
    expect(result.content?.[0]?.text).toContain('req-slow');
    await omp.run('session_shutdown', {}, ctx);
  }, 10_000);
});

describe('OMP durable submits', () => {
  interface ToolResult { isError?: boolean; content?: Array<{ text: string }>; details?: unknown }
  interface ToolDef { name: string; execute: (id: string, params: unknown) => Promise<ToolResult> }
  interface SentMessage { customType: string; content: string; details?: unknown }
  const Payload = z.object({ requestId: z.string() }).passthrough();
  const ctx = { cwd: 'C:\\repo', sessionManager: { getSessionId: () => 'main-id' }, agent: { kind: 'main', id: 'Main' } };

  // Fake corald: `submit` answers /request and /complete; every other route behaves like a
  // healthy idle daemon unless `down()` says corald is not reachable at all.
  function fakeCorald(
    submit: (path: string, body: z.infer<typeof Payload>, signal?: AbortSignal | null) => Promise<Response> | Response,
    down: () => boolean = () => false,
  ): void {
    globalThis.fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      if (down()) throw new TypeError('fetch failed');
      const url = new URL(String(input));
      if (url.pathname === '/request' || url.pathname === '/complete') {
        return submit(url.pathname, Payload.parse(JSON.parse(String(init?.body ?? '{}'))), init?.signal);
      }
      if (url.pathname === '/register') return Response.json({ brief: '' });
      if (url.pathname === '/events') {
        return new Response(new ReadableStream({ start(c) { init?.signal?.addEventListener('abort', () => c.close(), { once: true }); } }));
      }
      if (url.pathname === '/inbox') return Response.json({ items: [] });
      return Response.json({ ok: true });
    }) as typeof fetch;
  }

  async function startHook(): Promise<{
    tool: (name: string) => ToolDef;
    messages: Array<{ message: SentMessage; deliverAs?: string }>;
    turn: () => unknown;
    stop: () => Promise<void>;
  }> {
    const tools: ToolDef[] = [];
    const messages: Array<{ message: SentMessage; deliverAs?: string }> = [];
    const omp = fakeOmp({
      sendMessage(message: SentMessage, options?: { deliverAs?: string }) { messages.push({ message, deliverAs: options?.deliverAs }); },
      zod: z,
      registerTool(def: ToolDef) { tools.push(def); },
    });
    coralOmpHook(omp.pi);
    await omp.run('session_start', {}, ctx);
    return {
      tool(name) {
        const found = tools.find(tool => tool.name === name);
        if (!found) throw new Error(`${name} tool missing`);
        return found;
      },
      messages,
      turn: () => omp.run('before_agent_start', {}, ctx),
      async stop() { await omp.run('session_shutdown', {}, ctx); },
    };
  }

  function reportedRequestId(result: ToolResult): string {
    return z.object({ requestId: z.string() }).parse(JSON.parse(result.content?.[0]?.text ?? '{}')).requestId;
  }

  async function expectQueueEmpty(): Promise<void> {
    await vi.waitFor(async () => expect(await readdir(queueDir)).toEqual([]), { timeout: 3_000, interval: 20 });
  }

  it('saves a timed-out submit and resends it with the same requestId once corald answers', async () => {
    process.env.CORAL_HOOK_ATTEMPT_TIMEOUT_MS = '200';
    process.env.CORAL_HOOK_RETRY_BASE_MS = '20';
    const received: string[] = [];
    fakeCorald((_path, body, signal) => {
      received.push(body.requestId);
      // A load-starved corald: the first submit gets no answer before the client gives up.
      if (received.length === 1) {
        return new Promise<Response>((_resolve, reject) => {
          signal?.addEventListener('abort', () => reject(signal.reason), { once: true });
        });
      }
      return Response.json({ requestId: body.requestId, status: 'submitted', to: 'remote/coral/omp/@worker' });
    });
    const hook = await startHook();

    const result = await hook.tool('coral_request').execute('call-1', { to: 'remote/coral/omp/@worker', body: 'survive load' });
    expect(result.isError).toBeFalsy();
    expect(result.details).toMatchObject({ kind: 'request', status: 'pending' });
    const requestId = reportedRequestId(result);
    expect(result.details).toMatchObject({ requestId });

    await vi.waitFor(() => expect(received).toEqual([requestId, requestId]), { timeout: 3_000, interval: 20 });
    await expectQueueEmpty();
    expect(hook.messages).toEqual([]);
    await hook.stop();
  });

  it('delivers a request and a completion submitted while corald is down once it comes up', async () => {
    process.env.CORAL_HOOK_RETRY_BASE_MS = '20';
    let up = false;
    const received: Array<[string, string]> = [];
    fakeCorald((path, body) => {
      received.push([path, body.requestId]);
      return Response.json(path === '/complete' ? { ok: true, requestId: body.requestId } : { requestId: body.requestId, status: 'submitted' });
    }, () => !up);
    const hook = await startHook();

    const request = await hook.tool('coral_request').execute('call-1', { to: 'remote/coral/omp/@worker', body: 'while down' });
    const complete = await hook.tool('coral_complete').execute('call-2', { requestId: 'inbound-1', body: 'done while down' });
    expect(request.isError).toBeFalsy();
    expect(complete.isError).toBeFalsy();
    expect(complete.details).toMatchObject({ kind: 'complete', requestId: 'inbound-1', status: 'pending' });
    expect(await readdir(queueDir)).toHaveLength(2);
    expect(received).toEqual([]);

    up = true;
    await vi.waitFor(() => expect(received.sort()).toEqual([['/complete', 'inbound-1'], ['/request', reportedRequestId(request)]]), { timeout: 3_000, interval: 20 });
    await expectQueueEmpty();
    await hook.stop();
  });

  it('drops a resent submit corald rejects and reports it to the session as a Coral failure', async () => {
    process.env.CORAL_HOOK_RETRY_BASE_MS = '20';
    let attempts = 0;
    fakeCorald(() => {
      attempts += 1;
      // 503 (corald's MQTT link is down) is retried; 400 is final.
      return attempts === 1
        ? Response.json({ error: 'broker link down', retryable: true }, { status: 503 })
        : Response.json({ error: 'invalid target machine: a+b' }, { status: 400 });
    });
    const hook = await startHook();

    const result = await hook.tool('coral_request').execute('call-1', { to: 'a+b/coral/omp/@gone', body: 'anyone there?' });
    expect(result.isError).toBeFalsy();
    const requestId = reportedRequestId(result);

    await vi.waitFor(() => expect(hook.messages).toHaveLength(1), { timeout: 3_000, interval: 20 });
    const [{ message, deliverAs }] = hook.messages;
    expect(deliverAs).toBe('aside');
    expect(message.customType).toBe('coral.delivery');
    expect(message.content).toContain(`REQUEST #${requestId} failed`);
    expect(message.content).toContain('target_rejected');
    expect(message.content).toContain('invalid target machine');
    expect(message.details).toMatchObject({ items: [{ kind: 'event', eventType: 'failed', requestId }] });
    await expectQueueEmpty();
    expect(attempts).toBe(2);
    await hook.stop();
  });

  it('resends a first-attempt 404, which a corald that just restarted answers, instead of failing it', async () => {
    process.env.CORAL_HOOK_RETRY_BASE_MS = '20';
    const received: string[] = [];
    fakeCorald((_path, body) => {
      received.push(body.requestId);
      if (received.length === 1) return Response.json({ error: 'Live target not found: remote/coral/omp/@worker' }, { status: 404 });
      return Response.json({ requestId: body.requestId, status: 'submitted' });
    });
    const hook = await startHook();

    const result = await hook.tool('coral_request').execute('call-1', { to: 'remote/coral/omp/@worker', body: 'right after a restart' });
    expect(result.isError).toBeFalsy();
    expect(result.details).toMatchObject({ status: 'pending' });
    // The model sees corald's answer at once, so a mistyped address is not a silent minute.
    expect(result.content?.[0]?.text).toContain('Live target not found');
    const requestId = reportedRequestId(result);

    await vi.waitFor(() => expect(received).toEqual([requestId, requestId]), { timeout: 3_000, interval: 20 });
    await expectQueueEmpty();
    expect(hook.messages).toEqual([]);
    await hook.stop();
  });

  it('reports a 404 as final once the restart grace since the submit has passed', async () => {
    process.env.CORAL_HOOK_RETRY_BASE_MS = '20';
    process.env.CORAL_HOOK_RESTART_GRACE_MS = '300';
    const answeredAt: number[] = [];
    fakeCorald(() => {
      answeredAt.push(Date.now());
      return Response.json({ error: 'Machine nowhere is offline or unknown; check coral_graph' }, { status: 404 });
    });
    const hook = await startHook();
    const submittedAt = Date.now();

    const result = await hook.tool('coral_request').execute('call-1', { to: 'nowhere/coral/omp/@worker', body: 'hello?' });
    expect(result.details).toMatchObject({ status: 'pending' });
    const requestId = reportedRequestId(result);

    await vi.waitFor(() => expect(hook.messages).toHaveLength(1), { timeout: 3_000, interval: 20 });
    expect(hook.messages[0]?.message.content).toContain(`REQUEST #${requestId} failed`);
    expect(hook.messages[0]?.message.content).toContain('target_not_found');
    expect(answeredAt.length).toBeGreaterThan(2);
    expect((answeredAt.at(-1) ?? 0) - submittedAt).toBeGreaterThan(300);
    await expectQueueEmpty();
    await hook.stop();
  });

  it('treats a 410 completion as final and names the requester\'s cancellation', async () => {
    process.env.CORAL_HOOK_RETRY_BASE_MS = '20';
    const attempts = new Map<string, number>();
    fakeCorald((_path, body) => {
      const nth = (attempts.get(body.requestId) ?? 0) + 1;
      attempts.set(body.requestId, nth);
      // inbound-2's first attempt finds corald busy; its resend finds the request cancelled.
      if (body.requestId === 'inbound-2' && nth === 1) return Response.json({ error: 'corald is busy' }, { status: 503 });
      return Response.json({ error: 'Request deadline expired.' }, { status: 410 });
    });
    const hook = await startHook();

    const refused = await hook.tool('coral_complete').execute('call-1', { requestId: 'inbound-1', body: 'too late' });
    expect(refused.isError).toBe(true);
    expect(refused.content?.[0]?.text).toContain('the requester cancelled request inbound-1 (Request deadline expired.)');
    expect(await readdir(queueDir)).toEqual([]);

    const pending = await hook.tool('coral_complete').execute('call-2', { requestId: 'inbound-2', body: 'also too late' });
    expect(pending.details).toMatchObject({ status: 'pending' });
    await vi.waitFor(() => expect(hook.messages).toHaveLength(1), { timeout: 3_000, interval: 20 });
    expect(hook.messages[0]?.message.content).toContain('REQUEST #inbound-2 failed');
    expect(hook.messages[0]?.message.content).toContain('the requester cancelled this request (Request deadline expired.)');
    await expectQueueEmpty();
    expect(Object.fromEntries(attempts)).toEqual({ 'inbound-1': 1, 'inbound-2': 2 });
    await hook.stop();
  });

  it('removes corrupt entries and temp files a dead writer left, but not a write in progress', async () => {
    const deadPid = spawnSync(process.execPath, ['-e', '']).pid;
    const liveTmp = `ack-${randomUUID()}.json.tmp-${process.pid}`;
    // Cut off mid-write, and well-formed JSON that is no queue entry.
    await writeFile(join(queueDir, `request-${randomUUID()}.json`), '{"kind":"request","path":');
    await writeFile(join(queueDir, `complete-${randomUUID()}.json`), JSON.stringify({ kind: 'complete', path: '/request' }));
    await writeFile(join(queueDir, `request-${randomUUID()}.json.tmp-${deadPid}`), '{');
    await writeFile(join(queueDir, liveTmp), '{');
    const received = acceptingCorald();
    const hook = await startHook();

    // The start-up sweep is synchronous.
    expect(await readdir(queueDir)).toEqual([liveTmp]);
    expect(received).toEqual([]);
    expect(hook.messages).toEqual([]);
    await hook.stop();
  });

  // Another hook process's queue entry, as that process would have written it.
  async function writeForeignEntry(owner: { pid: number; token?: string; createdAt?: Date; heartbeat?: Date }): Promise<Record<string, unknown>> {
    const requestId = randomUUID();
    const payload = { requestId, to: 'remote/coral/omp/@worker', body: 'orphaned', from: { harness: 'omp', session: 'gone-session' }, ppid: owner.pid };
    const file = join(queueDir, `request-${requestId}.json`);
    await writeFile(file, JSON.stringify({
      kind: 'request',
      path: '/request',
      payload,
      requestId,
      session: 'gone-session',
      ownerPid: owner.pid,
      ownerToken: owner.token ?? randomUUID(),
      createdAt: (owner.createdAt ?? new Date()).toISOString(),
    }));
    if (owner.heartbeat) await utimes(file, owner.heartbeat, owner.heartbeat);
    return payload;
  }

  function acceptingCorald(): Array<Record<string, unknown>> {
    const received: Array<Record<string, unknown>> = [];
    fakeCorald((_path, body) => {
      received.push(body);
      return Response.json({ requestId: body.requestId, status: 'submitted' });
    });
    return received;
  }

  it('resends a submit left behind by a dead omp process', async () => {
    process.env.CORAL_HOOK_RETRY_BASE_MS = '20';
    const payload = await writeForeignEntry({ pid: spawnSync(process.execPath, ['-e', '']).pid });
    const received = acceptingCorald();
    const hook = await startHook();

    await vi.waitFor(() => expect(received).toEqual([payload]), { timeout: 3_000, interval: 20 });
    await expectQueueEmpty();
    expect(hook.messages).toEqual([]);
    await hook.stop();
  });

  it('resends a submit whose dead owner\'s pid was recycled by a live process', async () => {
    process.env.CORAL_HOOK_RETRY_BASE_MS = '20';
    // The owner pid is alive (Windows reused it), but the owner stopped refreshing its heartbeat.
    const payload = await writeForeignEntry({ pid: process.pid, heartbeat: new Date(Date.now() - 10 * 60_000) });
    const received = acceptingCorald();
    const hook = await startHook();

    await vi.waitFor(() => expect(received).toEqual([payload]), { timeout: 3_000, interval: 20 });
    await expectQueueEmpty();
    expect(hook.messages).toEqual([]);
    await hook.stop();
  });

  it('leaves a live process\'s fresh entry alone but expires any entry older than 24 hours', async () => {
    process.env.CORAL_HOOK_RETRY_BASE_MS = '20';
    const liveToken = randomUUID();
    const live = await writeForeignEntry({ pid: process.pid, token: liveToken });
    await writeForeignEntry({ pid: process.pid, createdAt: new Date(Date.now() - 25 * 60 * 60_000) });
    const received = acceptingCorald();
    const hook = await startHook();

    // The start-up sweep is synchronous: the expired entry is gone, and the live owner's entry
    // was not claimed (a claim rewrites it under the new hook's token).
    const liveFile = `request-${String(live.requestId)}.json`;
    expect(await readdir(queueDir)).toEqual([liveFile]);
    expect(JSON.parse(await readFile(join(queueDir, liveFile), 'utf8'))).toMatchObject({ ownerToken: liveToken });
    expect(received).toEqual([]);
    expect(hook.messages).toEqual([]);
    await hook.stop();
  });

  it('keeps resending through the 404s of a corald that just restarted with an empty registry', async () => {
    process.env.CORAL_HOOK_RETRY_BASE_MS = '20';
    let up = false;
    let answered = 0;
    const accepted: string[] = [];
    fakeCorald((_path, body) => {
      answered += 1;
      // The target's hook has not re-registered with the restarted corald yet.
      if (answered === 1) return Response.json({ error: 'Live target not found: remote/coral/omp/@worker' }, { status: 404 });
      accepted.push(body.requestId);
      return Response.json({ requestId: body.requestId, status: 'submitted' });
    }, () => !up);
    const hook = await startHook();

    const result = await hook.tool('coral_request').execute('call-1', { to: 'remote/coral/omp/@worker', body: 'across a restart' });
    expect(result.details).toMatchObject({ status: 'pending' });
    up = true;

    await vi.waitFor(() => expect(accepted).toEqual([reportedRequestId(result)]), { timeout: 3_000, interval: 20 });
    await expectQueueEmpty();
    expect(hook.messages).toEqual([]);
    await hook.stop();
  });

  // omp stops waiting for a session_shutdown handler after 2 s (SESSION_SHUTDOWN_HANDLER_TIMEOUT_MS).
  it('ends the shutdown inside omp\'s 2 s handler budget when corald does not answer', async () => {
    process.env.CORAL_HOOK_RETRY_BASE_MS = '20';
    const release = Promise.withResolvers<void>();
    let attempts = 0;
    fakeCorald(async (_path, body, signal) => {
      attempts += 1;
      if (attempts === 1) return Response.json({ error: 'corald is busy' }, { status: 503 });
      // Every later attempt hangs, far past the budget, until the client gives up or the case ends.
      const hung = Promise.withResolvers<void>();
      signal?.addEventListener('abort', () => hung.reject(signal.reason), { once: true });
      void release.promise.then(hung.resolve);
      await hung.promise;
      return Response.json({ ok: true, requestId: body.requestId });
    });
    const hook = await startHook();
    const result = await hook.tool('coral_complete').execute('call-1', { requestId: 'inbound-1', body: 'done' });
    expect(result.details).toMatchObject({ status: 'pending' });

    const started = Date.now();
    await hook.stop();
    expect(Date.now() - started).toBeLessThan(2_000);
    expect(attempts).toBeGreaterThan(1);
    // The flush took the whole budget, so the deregister is left to corald's pid reaper.
    expect(vi.mocked(globalThis.fetch).mock.calls.some(([input]) => String(input).endsWith('/deregister'))).toBe(false);
    // The completion stays queued; the retry loop lands it once corald answers.
    release.resolve();
    await expectQueueEmpty();
  });

  it('gives the deregister the time the flush left of the shutdown budget', async () => {
    process.env.CORAL_HOOK_RETRY_BASE_MS = '20';
    process.env.CORAL_HOOK_SHUTDOWN_BUDGET_MS = '600';
    let leaving = false;
    const order: string[] = []; // a completion once corald answers it, a deregister once it is sent
    globalThis.fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
      const { pathname } = new URL(String(input));
      const signal = init?.signal;
      if (pathname === '/register') return Response.json({ brief: '' });
      if (pathname === '/events') {
        return new Response(new ReadableStream({ start(c) { signal?.addEventListener('abort', () => c.close(), { once: true }); } }));
      }
      if (pathname === '/inbox') return Response.json({ items: [] });
      if (pathname === '/complete') {
        if (!leaving) return Response.json({ error: 'corald is busy' }, { status: 503 });
        await new Promise(resolve => setTimeout(resolve, 200));
        order.push(pathname);
        return Response.json({ ok: true });
      }
      if (pathname === '/deregister') {
        order.push(pathname);
        // corald never answers; only the client's timeout ends the call.
        await new Promise((_resolve, reject) => signal?.addEventListener('abort', () => reject(signal.reason), { once: true }));
      }
      return Response.json({ ok: true });
    }) as typeof fetch;
    const hook = await startHook();
    const result = await hook.tool('coral_complete').execute('call-1', { requestId: 'inbound-1', body: 'done' });
    expect(result.details).toMatchObject({ status: 'pending' });

    leaving = true;
    const started = Date.now();
    await hook.stop();
    const elapsed = Date.now() - started;
    expect(order).toEqual(['/complete', '/deregister']);
    // The deregister ran until the 600 ms budget ended: not skipped, and not given its usual 2.5 s.
    expect(elapsed).toBeGreaterThanOrEqual(550);
    expect(elapsed).toBeLessThan(900);
    await expectQueueEmpty();
  });

  describe('in standby on a session another live process owns', () => {
    interface CtxTool { name: string; execute: (id: string, params: unknown, signal?: unknown, onUpdate?: unknown, ctx?: unknown) => Promise<ToolResult> }
    const standbyCtx = (id: string, header: Record<string, unknown> = {}) => ({
      cwd: 'C:\\repo',
      sessionManager: { getSessionId: () => id, getHeader: () => ({ type: 'session', id, ...header }) },
      agent: { kind: 'main', id: 'Main' },
    });

    // Fake corald: `owned` is held by a live process; every submit is recorded and accepted.
    function holdingCorald(): { submits: Array<[string, Record<string, unknown>]>; registers: string[] } {
      const submits: Array<[string, Record<string, unknown>]> = [];
      const registers: string[] = [];
      const Body = z.record(z.string(), z.unknown());
      globalThis.fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
        const url = new URL(String(input));
        const body = init?.method === 'POST' ? Body.parse(JSON.parse(String(init.body ?? '{}'))) : {};
        if (url.pathname === '/register') {
          registers.push(String(body.session));
          if (body.session === 'owned') return Response.json({ error: 'session held by a live process', heldBy: 4242 }, { status: 409 });
          return Response.json({ brief: '' });
        }
        if (url.pathname === '/request' || url.pathname === '/complete') {
          submits.push([url.pathname, body]);
          return Response.json({ requestId: body.requestId, status: 'submitted' });
        }
        if (url.pathname === '/events') {
          return new Response(new ReadableStream({ start(c) { init?.signal?.addEventListener('abort', () => c.close(), { once: true }); } }));
        }
        if (url.pathname === '/inbox') return Response.json({ items: [] });
        return Response.json({ ok: true });
      }) as typeof fetch;
      return { submits, registers };
    }

    function loadStandby(): { run: (event: string, payload: unknown, ctx: unknown) => Promise<unknown>; tool: (name: string) => CtxTool; messages: SentMessage[] } {
      const tools: CtxTool[] = [];
      const messages: SentMessage[] = [];
      const omp = fakeOmp({
        sendMessage(message: SentMessage) { messages.push(message); },
        zod: z,
        registerTool(def: CtxTool) { tools.push(def); },
      });
      coralOmpHook(omp.pi);
      return {
        run: omp.run,
        tool(name) {
          const found = tools.find(tool => tool.name === name);
          if (!found) throw new Error(`${name} tool missing`);
          return found;
        },
        messages,
      };
    }

    it('still reports a held request that expires while the copy stands by', async () => {
      // Long enough that the aging below lands before the retry loop's first pass.
      process.env.CORAL_HOOK_RETRY_BASE_MS = '300';
      const corald = holdingCorald();
      const hook = loadStandby();
      await hook.run('session_start', {}, standbyCtx('owned'));
      const result = await hook.tool('coral_request').execute('call-1', { to: 'remote/coral/omp/@worker', body: 'never sent' }, undefined, undefined, standbyCtx('owned'));
      const requestId = reportedRequestId(result);

      // Age the held entry past the 24-hour limit; the copy is still in standby.
      const [file] = await readdir(queueDir);
      const entry = z.record(z.string(), z.unknown()).parse(JSON.parse(await readFile(join(queueDir, file), 'utf8')));
      await writeFile(join(queueDir, file), JSON.stringify({ ...entry, createdAt: new Date(Date.now() - 25 * 60 * 60_000).toISOString() }));

      await vi.waitFor(() => expect(hook.messages).toHaveLength(1), { timeout: 3_000, interval: 20 });
      expect(hook.messages[0]?.content).toContain(`REQUEST #${requestId} failed`);
      expect(hook.messages[0]?.content).toContain('never got a Coral id of its own');
      await expectQueueEmpty();
      expect(corald.submits).toEqual([]);
      await hook.run('session_shutdown', {}, standbyCtx('owned'));
    });

    it('holds a request until the copy has its own id, then sends it once under that id', async () => {
      // Long enough that the backdating below lands before the retry loop's first pass.
      process.env.CORAL_HOOK_RETRY_BASE_MS = '300';
      const corald = holdingCorald();
      const hook = loadStandby();
      await hook.run('session_start', {}, standbyCtx('owned'));

      const result = await hook.tool('coral_request').execute('call-1', { to: 'remote/coral/omp/@worker', body: 'from the copy' }, undefined, undefined, standbyCtx('owned'));
      expect(result.isError).toBeFalsy();
      expect(result.details).toMatchObject({ kind: 'request', status: 'pending' });
      const requestId = reportedRequestId(result);
      expect(result.content?.[0]?.text).toContain('resumed copy');
      // The tool rechecked identity first: still held.
      expect(corald.registers).toEqual(['owned', 'owned']);
      const [file] = await readdir(queueDir);
      expect(file).toBeDefined();
      // The save started the queue sweep, which kicks the retry loop. Backdate the entry's heartbeat
      // and wait until that loop refreshes it: it has passed over the entry without sending it.
      const past = new Date(Date.now() - 60_000);
      await utimes(join(queueDir, file), past, past);
      await vi.waitFor(async () => expect((await stat(join(queueDir, file))).mtimeMs).toBeGreaterThan(past.getTime() + 30_000), { timeout: 3_000, interval: 20 });
      expect(corald.submits).toEqual([]);

      // omp moves the copy to its own id at a write in its next turn. The core follows as the next
      // message starts, the copy joins under the new id when the turn ends, and the request goes out.
      const moved = standbyCtx('copy-id', { parentSession: 'owned' });
      await hook.run('message_start', {}, moved);
      await hook.run('agent_end', {}, moved);
      await vi.waitFor(() => expect(corald.submits).toHaveLength(1), { timeout: 3_000, interval: 20 });
      await expectQueueEmpty();
      expect(corald.submits).toHaveLength(1);
      const [[path, body]] = corald.submits;
      expect(path).toBe('/request');
      expect(body).toMatchObject({ requestId, from: { harness: 'omp', session: 'copy-id' }, ppid: process.pid, body: 'from the copy' });
      await hook.run('session_shutdown', {}, moved);
    });

    it('sends at once when the tool call finds the copy already moved', async () => {
      const corald = holdingCorald();
      const hook = loadStandby();
      await hook.run('session_start', {}, standbyCtx('owned'));

      // omp moved the copy at a write; the core followed as the message with the tool call started.
      const moved = standbyCtx('copy-id', { parentSession: 'owned' });
      await hook.run('message_start', {}, moved);
      const result = await hook.tool('coral_request').execute('call-1', { to: 'remote/coral/omp/@worker', body: 'after the move' }, undefined, undefined, moved);
      expect(result.isError).toBeFalsy();
      expect(corald.submits).toEqual([['/request', expect.objectContaining({ from: { harness: 'omp', session: 'copy-id' } })]]);
      await hook.run('session_shutdown', {}, moved);
    });

    it('refuses coral_complete and sends nothing', async () => {
      const corald = holdingCorald();
      const hook = loadStandby();
      await hook.run('session_start', {}, standbyCtx('owned'));

      const result = await hook.tool('coral_complete').execute('call-1', { requestId: 'inbound-1', body: 'not mine' }, undefined, undefined, standbyCtx('owned'));
      expect(result.isError).toBe(true);
      expect(result.content?.[0]?.text).toContain('original session');
      expect(corald.submits).toEqual([]);
      expect(await readdir(queueDir)).toEqual([]);
      await hook.run('session_shutdown', {}, standbyCtx('owned'));
    });

    it('drops, never sends, a held request whose standby process died', async () => {
      process.env.CORAL_HOOK_RETRY_BASE_MS = '20';
      const requestId = randomUUID();
      const deadPid = spawnSync(process.execPath, ['-e', '']).pid;
      await writeFile(join(queueDir, `request-${requestId}.json`), JSON.stringify({
        kind: 'request',
        path: '/request',
        payload: { requestId, to: 'remote/coral/omp/@worker', body: 'orphaned copy', from: { harness: 'omp' }, ppid: deadPid },
        requestId,
        session: '',
        ownerPid: deadPid,
        ownerToken: randomUUID(),
        createdAt: new Date().toISOString(),
        awaitingIdentity: true,
      }));
      const received = acceptingCorald();
      const hook = await startHook();

      // The start-up sweep is synchronous: the orphan is already gone, dropped rather than claimed.
      expect(await readdir(queueDir)).toEqual([]);
      expect(received).toEqual([]);
      expect(hook.messages).toEqual([]);
      await hook.stop();
    });
  });

  describe('with a read-only inbox', () => {
    const INBOX_EVENT = 'event: inbox\ndata: {}\n\n';
    const sender = { machine: 'remote', harness: 'omp', session: 'sender', project: 'coral' };
    const inboundRequest = { envelope: { id: 'env-request', kind: 'request', requestId: 'req-in', body: 'review the diff', sentAt: '', from: sender } };
    const completedEvent = { envelope: { id: 'env-event', kind: 'event', eventType: 'completed', requestId: 'req-out', body: 'THE ANSWER', sentAt: '', from: sender } };
    const Settle = z.object({ requestId: z.string().optional(), ids: z.array(z.string()).optional() });

    // Fake corald with the read-only inbox: every read returns each request not yet accepted and
    // each event not yet acked; accept and ack are idempotent. `fault` may answer the nth call of a
    // route instead: an Error is a lost response, a promise holds the call until it resolves (a
    // rejected one is a lost response too). `drained()` resolves once the hook has handled
    // everything the stream sent so far.
    function spoolCorald(
      items: Array<typeof inboundRequest | typeof completedEvent>,
      fault: (path: string, nth: number, init?: RequestInit) => Response | Error | Promise<void> | undefined = () => undefined,
    ): {
      calls: (path: string) => number;
      accepted: Set<string>;
      acked: Set<string>;
      signal: (text?: string) => void;
      drained: () => Promise<void>;
    } {
      const accepted = new Set<string>();
      const acked = new Set<string>();
      const calls = new Map<string, number>();
      const encoder = new TextEncoder();
      const drainWaiters: Array<() => void> = [];
      let stream: ReadableStreamDefaultController<Uint8Array> | undefined;
      globalThis.fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
        const { pathname } = new URL(String(input));
        const nth = (calls.get(pathname) ?? 0) + 1;
        calls.set(pathname, nth);
        const failure = fault(pathname, nth, init);
        if (failure instanceof Error) throw failure;
        if (failure instanceof Response) return failure;
        await failure;
        if (pathname === '/register') return Response.json({ brief: '' });
        if (pathname === '/events') {
          return new Response(new ReadableStream<Uint8Array>({
            start(controller) {
              stream = controller;
              // corald signals once on subscribe, so every (re)connect drains the inbox.
              controller.enqueue(encoder.encode(INBOX_EVENT));
              init?.signal?.addEventListener('abort', () => controller.close(), { once: true });
            },
            // With no buffer, the stream pulls only when the hook reads with nothing queued: it
            // has handled every block (and awaited every inbox read they caused).
            pull() {
              for (const resolve of drainWaiters.splice(0)) resolve();
            },
          }, { highWaterMark: 0 }));
        }
        if (pathname === '/inbox') {
          return Response.json({ items: items.filter(({ envelope }) => envelope.kind === 'request' ? !accepted.has(envelope.requestId) : !acked.has(envelope.id)) });
        }
        if (pathname === '/accept' || pathname === '/ack') {
          const body = Settle.parse(JSON.parse(String(init?.body ?? '{}')));
          if (pathname === '/accept' && body.requestId) accepted.add(body.requestId);
          for (const id of body.ids ?? []) acked.add(id);
        }
        return Response.json({ ok: true });
      }) as typeof fetch;
      return {
        calls: path => calls.get(path) ?? 0,
        accepted,
        acked,
        signal(text = INBOX_EVENT) { stream?.enqueue(encoder.encode(text)); },
        // Call before signal(): it resolves at the stream's next pull.
        drained() {
          const { promise, resolve } = Promise.withResolvers<void>();
          drainWaiters.push(resolve);
          return promise;
        },
      };
    }

    it('delivers a request whose /inbox response was lost on the next read, exactly once', async () => {
      process.env.CORAL_HOOK_RETRY_BASE_MS = '20';
      const acceptHeld = Promise.withResolvers<void>();
      const corald = spoolCorald([inboundRequest], (path, nth) => {
        if (path === '/inbox' && nth === 1) return new TypeError('fetch failed'); // the answer is lost
        if (path === '/accept') return acceptHeld.promise; // corald has not processed the accept yet
        return undefined;
      });
      const hook = await startHook();

      // corald kept the item, so the hook's next read (it retries a failed one) delivers it.
      await vi.waitFor(() => expect(hook.messages).toHaveLength(1), { timeout: 3_000, interval: 20 });
      expect(hook.messages[0]).toMatchObject({ deliverAs: 'aside', message: { content: expect.stringContaining('review the diff') } });
      // Until the accept lands every read returns the request again; neither an inbox event nor a
      // turn start injects it a second time.
      const handled = corald.drained();
      corald.signal();
      await handled;
      expect(corald.calls('/inbox')).toBe(3);
      expect(await hook.turn()).toBeUndefined();
      expect(corald.calls('/inbox')).toBe(4);
      acceptHeld.resolve();
      await vi.waitFor(() => expect(corald.accepted).toEqual(new Set(['req-in'])), { timeout: 3_000, interval: 20 });
      await expectQueueEmpty();
      expect(corald.calls('/accept')).toBe(1);
      expect(hook.messages).toHaveLength(1);
      await hook.stop();
    });

    it('resends an /accept and an /ack that fail until corald answers', async () => {
      process.env.CORAL_HOOK_RETRY_BASE_MS = '20';
      let reads = 0;
      const corald = spoolCorald([inboundRequest, completedEvent], (path, nth) => {
        if (path === '/inbox') reads = nth;
        // Accepts are lost until the hook has read the inbox again; the first ack meets a busy corald.
        if (path === '/accept' && reads < 2) return new TypeError('fetch failed');
        if (path === '/ack' && nth === 1) return Response.json({ error: 'corald is busy' }, { status: 503 });
        return undefined;
      });
      const hook = await startHook();

      await vi.waitFor(() => expect(hook.messages).toHaveLength(1), { timeout: 3_000, interval: 20 });
      corald.signal();
      await vi.waitFor(() => {
        expect(corald.accepted).toEqual(new Set(['req-in']));
        expect(corald.acked).toEqual(new Set(['env-event']));
      }, { timeout: 3_000, interval: 20 });
      await expectQueueEmpty();
      expect(corald.calls('/accept')).toBeGreaterThan(1);
      expect(corald.calls('/ack')).toBe(2);
      expect(hook.messages).toHaveLength(1);
      expect(hook.messages[0]?.message.content).toContain('review the diff');
      expect(hook.messages[0]?.message.content).toContain('THE ANSWER');
      await hook.stop();
    });

    it('accepts again, without injecting again, a request corald still lists after its accept was lost', async () => {
      // A 404 is final for an accept, but here corald answered it for the wrong key (as when it
      // moved the item to the session's new id while that accept was on its way).
      const corald = spoolCorald([inboundRequest], (path, nth) => (path === '/accept' && nth === 1
        ? Response.json({ error: 'unknown requestId: req-in' }, { status: 404 })
        : undefined));
      const hook = await startHook();
      await vi.waitFor(() => expect(hook.messages).toHaveLength(1), { timeout: 3_000, interval: 20 });
      await expectQueueEmpty();
      expect(corald.accepted.size).toBe(0);

      const handled = corald.drained();
      corald.signal();
      await handled;
      await vi.waitFor(() => expect(corald.accepted).toEqual(new Set(['req-in'])), { timeout: 3_000, interval: 20 });
      await expectQueueEmpty();
      expect(corald.calls('/accept')).toBe(2);
      expect(hook.messages).toHaveLength(1);
      await hook.stop();
    });

    it('holds a completion corald refuses as unaccepted until the queued accept lands', async () => {
      process.env.CORAL_HOOK_RETRY_BASE_MS = '20';
      let acceptReachable = false;
      const corald = spoolCorald([inboundRequest], path => {
        if (path === '/accept' && !acceptReachable) return new TypeError('fetch failed');
        if (path === '/complete' && !corald.accepted.has('req-in')) return Response.json({ error: 'request not accepted: req-in' }, { status: 409 });
        return undefined;
      });
      const hook = await startHook();
      await vi.waitFor(() => expect(hook.messages).toHaveLength(1), { timeout: 3_000, interval: 20 });

      const result = await hook.tool('coral_complete').execute('call-1', { requestId: 'req-in', body: 'reviewed' });
      expect(result.isError).toBeFalsy();
      expect(result.details).toMatchObject({ status: 'pending' });
      acceptReachable = true;
      await vi.waitFor(() => expect(corald.calls('/complete')).toBeGreaterThan(1), { timeout: 3_000, interval: 20 });
      await expectQueueEmpty();
      expect(corald.accepted).toEqual(new Set(['req-in']));
      // Neither the accept nor the completion surfaced as a failure.
      expect(hook.messages).toHaveLength(1);
      await hook.stop();
    });

    it('sends a queued accept and completion before it deregisters at shutdown', async () => {
      process.env.CORAL_HOOK_RETRY_BASE_MS = '20';
      let leaving = false;
      const order: string[] = [];
      const corald = spoolCorald([inboundRequest], path => {
        if (leaving && (path === '/accept' || path === '/deregister')) order.push(path);
        if (leaving && path === '/complete') order.push(corald.accepted.has('req-in') ? '/complete' : 'refused /complete');
        // corald is unreachable for the accept until the session shuts down, and completes only an
        // accepted request.
        if (path === '/accept' && !leaving) return new TypeError('fetch failed');
        if (path === '/complete' && !corald.accepted.has('req-in')) return Response.json({ error: 'request not accepted: req-in' }, { status: 409 });
        return undefined;
      });
      const hook = await startHook();
      await vi.waitFor(() => expect(hook.messages).toHaveLength(1), { timeout: 3_000, interval: 20 });
      const result = await hook.tool('coral_complete').execute('call-1', { requestId: 'req-in', body: 'reviewed' });
      expect(result.details).toMatchObject({ status: 'pending' });

      // Deregistering would fail the accepted request ("target session ended") under the finished
      // completion, so both go out first.
      leaving = true;
      await hook.stop();
      expect(order.indexOf('/accept')).toBe(0);
      expect(order.indexOf('/complete')).toBeGreaterThan(0);
      expect(order.indexOf('/deregister')).toBeGreaterThan(order.indexOf('/complete'));
      await expectQueueEmpty();
    });

    it('spends a short shutdown budget on completions, each after its accept, before other accepts', async () => {
      // Nothing is resent before the shutdown, so only its flush sends the queued entries.
      process.env.CORAL_HOOK_RETRY_BASE_MS = '60000';
      process.env.CORAL_HOOK_SHUTDOWN_BUDGET_MS = '400';
      // Its accept file sorts before req-in's, so a pass in file order would send it first.
      const unfinished = { envelope: { ...inboundRequest.envelope, id: 'env-a', requestId: 'req-a', body: 'read the logs' } };
      let leaving = false;
      const landed: string[] = [];
      const corald = spoolCorald([unfinished, inboundRequest], (path, _nth, init) => {
        if (path !== '/accept' && path !== '/complete') return undefined;
        if (!leaving) {
          return path === '/accept' ? new TypeError('fetch failed') : Response.json({ error: 'request not accepted: req-in' }, { status: 409 });
        }
        // Each answer takes 150 ms, so the 400 ms budget lands two calls and cuts off the third.
        const { requestId } = Settle.parse(JSON.parse(String(init?.body ?? '{}')));
        const signal = init?.signal;
        return new Promise<void>((resolve, reject) => {
          const timer = setTimeout(() => { landed.push(`${path} ${requestId}`); resolve(); }, 150);
          signal?.addEventListener('abort', () => { clearTimeout(timer); reject(signal.reason); }, { once: true });
        });
      });
      const hook = await startHook();
      await vi.waitFor(() => expect(hook.messages).toHaveLength(1), { timeout: 3_000, interval: 20 });
      const result = await hook.tool('coral_complete').execute('call-1', { requestId: 'req-in', body: 'reviewed' });
      expect(result.details).toMatchObject({ status: 'pending' });
      expect((await readdir(queueDir)).sort()).toEqual(['accept-req-a.json', 'accept-req-in.json', 'complete-req-in.json']);

      leaving = true;
      // The flush hands what it could not send to the retry loop, which then runs at once.
      process.env.CORAL_HOOK_RETRY_BASE_MS = '20';
      await hook.stop();
      expect(landed).toEqual(['/accept req-in', '/complete req-in']);
      expect(corald.calls('/deregister')).toBe(0);
      await expectQueueEmpty();
      expect(corald.accepted).toEqual(new Set(['req-a', 'req-in']));
    });

    it('ignores SSE comment lines such as corald\'s keepalive', async () => {
      const corald = spoolCorald([]);
      const hook = await startHook();
      await vi.waitFor(() => expect(corald.calls('/inbox')).toBe(1), { timeout: 3_000, interval: 20 });

      const keptAlive = corald.drained();
      corald.signal(': keepalive\n\n:event: inbox\n: event: inbox\n\n');
      await keptAlive;
      // No read, and the stream stays up: no reconnect, so no re-register.
      expect(corald.calls('/inbox')).toBe(1);
      const signalled = corald.drained();
      corald.signal(': keepalive\nevent: inbox\ndata: {}\n\n');
      await signalled;
      expect(corald.calls('/inbox')).toBe(2);
      expect(corald.calls('/register')).toBe(1);
      expect(corald.calls('/events')).toBe(1);
      await hook.stop();
    });

    // Only timers created after the fake clock is installed are faked, so this catches a poll timer
    // a session starts when it joins.
    it('reads the inbox only when corald signals, never on a poll timer', async () => {
      vi.useFakeTimers({ toFake: ['setTimeout', 'clearTimeout', 'setInterval', 'clearInterval'] });
      try {
        const corald = spoolCorald([inboundRequest]);
        const hook = await startHook();
        await vi.waitFor(() => expect(corald.accepted).toEqual(new Set(['req-in'])), { timeout: 3_000, interval: 20 });
        const reads = corald.calls('/inbox');
        await vi.advanceTimersByTimeAsync(10 * 60_000);
        expect(corald.calls('/inbox')).toBe(reads);
        expect(hook.messages).toHaveLength(1);
        await hook.stop();
      } finally {
        vi.useRealTimers();
      }
    });
  });
});

describe('OMP renderers', () => {
  type RenderResult = (result: unknown, options: unknown, theme: unknown) => unknown;
  type MessageRenderer = (message: unknown, options: { expanded?: boolean }, theme: unknown) => unknown;

  // Stands in for omp's theme: each token's text in tags, so a case sees which token styled what.
  const theme = { fg(token: string, text: string) { return `<${token}>${text}</${token}>`; } };
  const C = '\x1b[38;2;255;90;54m';
  const X = '\x1b[39m';
  const CORAL = '#ff5a36';
  const to = 'tower/coral/omp/@s1';
  const requestBody = 'Please check the **render**.\n\nA second paragraph that is long enough to wrap at forty columns.';
  const delivery = {
    customType: 'coral.delivery',
    content: '[coral bus] …',
    details: {
      items: [
        { kind: 'request', sender: to, title: 'Fix the cards', body: requestBody, requestId: 'req-1' },
        { kind: 'event', eventType: 'completed', sender: 'laptop/web/omp/@s2', body: 'Done: shipped.', requestId: 'req-0' },
        { kind: 'event', eventType: 'failed', sender: 'bastion/hermes/coral', body: 'timed out', requestId: 'req-2' },
      ],
    },
  };
  const json = [{ type: 'text', text: '{}' }];
  const results = {
    requestQueued: { content: json, details: { kind: 'request', to, body: 'Check the cards.\nTwo lines.', requestId: 'req-1', status: 'queued' } },
    requestPending: { content: json, details: { kind: 'request', to, body: 'Check the cards.', requestId: 'req-1', status: 'pending' } },
    requestFailed: { content: [{ type: 'text', text: 'coral_request failed: unknown target' }], isError: true, details: { kind: 'request', to, body: 'Check the cards.' } },
    completeDone: { content: json, details: { kind: 'complete', requestId: 'req-1', body: 'Result body', ok: true } },
    completePending: { content: json, details: { kind: 'complete', requestId: 'req-1', body: 'Result body', ok: true, status: 'pending' } },
    completeFailed: { content: [{ type: 'text', text: 'coral_complete failed: gone' }], isError: true, details: { kind: 'complete', requestId: 'req-1', body: 'Result body' } },
  };

  // The rows the hook drew before it rendered for Tern, at 60 columns. The test stub wraps hard,
  // where omp's own `wrap` breaks at words.
  const terminalRows = {
    delivery: [
      ` ${C}╭${X} ${C}coral request #req-1${X} <dim>·</dim> <text>tower/coral/omp/`,
      ` @s1</text> <dim>·</dim> <text>"Fix the cards"</text>`,
      ` ${C}│${X} <text>Please check the **render**.</text>`,
      ` ${C}│${X} <text></text>`,
      ` ${C}│${X} <text>A second paragraph that is long enough to wrap at forty </text>`,
      ` ${C}│${X} <text>columns.</text>`,
      ` ${C}╰${X} <dim>complete: coral_complete (requestId=req-1)</dim>`,
      ` `,
      ` ${C}╭${X} ${C}coral completed #req-0${X} <dim>·</dim> <text>laptop/web/omp`,
      ` /@s2</text>`,
      ` ${C}│${X} <text>Done: shipped.</text>`,
      ` ${C}╰${X}`,
      ` `,
      ` ${C}╭${X} ${C}coral failed #req-2${X} <dim>·</dim> <text>bastion/hermes/co`,
      ` ral</text>`,
      ` ${C}│${X} <text>timed out</text>`,
      ` ${C}╰${X}`,
    ],
    requestQueued: [
      ` ${C}╭${X} ${C}coral request${X} <dim>→</dim> <text>tower/coral/omp/@s1</te`,
      ` xt>`,
      ` ${C}│${X} <text>Check the cards.</text>`,
      ` ${C}│${X} <text>Two lines.</text>`,
      ` ${C}╰${X} <dim>queued · requestId=req-1 · queued</dim>`,
    ],
    requestPending: [
      ` ${C}╭${X} ${C}coral request${X} <dim>→</dim> <text>tower/coral/omp/@s1</te`,
      ` xt>`,
      ` ${C}│${X} <text>Check the cards.</text>`,
      ` ${C}╰${X} <dim>saved · resending automatically · requestId=req-1</`,
      ` dim>`,
    ],
    requestFailed: [
      ` ${C}╭${X} ${C}coral request${X} <dim>→</dim> <text>tower/coral/omp/@s1</te`,
      ` xt>`,
      ` ${C}│${X} <text>Check the cards.</text>`,
      ` ${C}╰${X} <error>failed</error>`,
    ],
    completeDone: [
      ` ${C}╭${X} ${C}coral complete${X} <dim>·</dim> <text>requestId=req-1</text>`,
      ` ${C}│${X} <text>Result body</text>`,
      ` ${C}╰${X} <dim>completed</dim>`,
    ],
    completePending: [
      ` ${C}╭${X} ${C}coral complete${X} <dim>·</dim> <text>requestId=req-1</text>`,
      ` ${C}│${X} <text>Result body</text>`,
      ` ${C}╰${X} <dim>saved · resending automatically</dim>`,
    ],
    completeFailed: [
      ` ${C}╭${X} ${C}coral complete${X} <dim>·</dim> <text>requestId=req-1</text>`,
      ` ${C}│${X} <text>Result body</text>`,
      ` ${C}╰${X} <error>failed</error>`,
    ],
  };

  afterEach(() => setNativeRenderingForTest(false));

  function renderers(): { delivery: MessageRenderer; request: RenderResult; complete: RenderResult } {
    const tools: Array<{ name: string; renderResult?: RenderResult }> = [];
    let deliveryRenderer: MessageRenderer | undefined;
    const omp = fakeOmp({
      zod: z,
      registerTool(def: { name: string; renderResult?: RenderResult }) { tools.push(def); },
      registerMessageRenderer(customType: string, render: MessageRenderer) {
        if (customType === 'coral.delivery') deliveryRenderer = render;
      },
    });
    coralOmpHook(omp.pi);
    const renderResult = (name: string): RenderResult => {
      const found = tools.find(tool => tool.name === name)?.renderResult;
      if (!found) throw new Error(`${name} renderResult missing`);
      return found;
    };
    if (!deliveryRenderer) throw new Error('coral.delivery renderer missing');
    return { delivery: deliveryRenderer, request: renderResult('coral_request'), complete: renderResult('coral_complete') };
  }

  // What each renderer returns, painted at 60 columns when it is a rows object.
  function paintAll(): Record<keyof typeof terminalRows, unknown> {
    const hook = renderers();
    const paint = (output: unknown): unknown => {
      const render = output && typeof output === 'object' ? (output as { render?: unknown }).render : undefined;
      return typeof render === 'function' ? (render as (width: number) => string[]).call(output, 60) : output;
    };
    return {
      delivery: paint(hook.delivery(delivery, {}, theme)),
      requestQueued: paint(hook.request(results.requestQueued, {}, theme)),
      requestPending: paint(hook.request(results.requestPending, {}, theme)),
      requestFailed: paint(hook.request(results.requestFailed, {}, theme)),
      completeDone: paint(hook.complete(results.completeDone, {}, theme)),
      completePending: paint(hook.complete(results.completePending, {}, theme)),
      completeFailed: paint(hook.complete(results.completeFailed, {}, theme)),
    };
  }

  it('draws the same terminal rows as before while omp paints the terminal', () => {
    expect(paintAll()).toEqual(terminalRows);
  });

  it('draws the terminal rows on an omp without nativeRendering, or with one that throws', () => {
    setNativeRenderingForTest(undefined);
    expect(paintAll()).toEqual(terminalRows);
    setNativeRenderingForTest(() => { throw new Error('no host'); });
    expect(paintAll()).toEqual(terminalRows);
  });

  it('leaves a delivery without items to omp in both renderers', () => {
    const empty = { customType: 'coral.delivery', content: 'brief', details: { items: [] } };
    expect(renderers().delivery(empty, {}, theme)).toBeUndefined();
    setNativeRenderingForTest(true);
    expect(renderers().delivery(empty, {}, theme)).toBeUndefined();
  });

  it('draws one card per delivered item while omp renders natively', () => {
    setNativeRenderingForTest(true);
    const card = (label: string, sender: string, rest: Record<string, unknown>) => ({
      kind: 'card',
      props: { head: [{ t: label, s: 'strong accent', fg: CORAL }, { t: ' · ', s: 'muted' }, { t: sender }], ...rest },
    });
    const md = (text: string) => ({ kind: 'md', props: { text } });
    expect(renderers().delivery(delivery, {}, theme)).toEqual({
      kind: 'col',
      props: {
        gap: 'sm',
        children: [
          card('coral request #req-1', to, {
            meta: '"Fix the cards"',
            children: [
              md(requestBody),
              { kind: 'text', props: { spans: [{ t: 'complete: coral_complete (requestId=req-1)', s: 'muted' }], wrap: 'word' } },
            ],
          }),
          card('coral completed #req-0', 'laptop/web/omp/@s2', { children: [md('Done: shipped.')] }),
          card('coral failed #req-2', 'bastion/hermes/coral', { tone: 'error', children: [md('timed out')] }),
        ],
      },
    });
    const cancelled = { details: { items: [{ kind: 'event', eventType: 'cancelled', sender: to, body: '', requestId: 'req-3' }] } };
    expect(renderers().delivery(cancelled, {}, theme)).toEqual({
      kind: 'col',
      props: { gap: 'sm', children: [card('coral cancelled #req-3', to, { tone: 'warning', children: [] })] },
    });
  });

  it('draws a tool result as its target, Markdown body and status while omp renders natively', () => {
    setNativeRenderingForTest(true);
    const hook = renderers();
    const status = (t: string) => ({ kind: 'text', props: { spans: [{ t, s: 'muted' }], wrap: 'word' } });
    const failure = (t: string) => ({ kind: 'text', props: { role: 'omp.tool.error', spans: [{ t, s: 'error' }], wrap: 'word' } });
    const toTarget = { kind: 'text', props: { spans: [{ t: '→ ', s: 'muted' }, { t: to, s: 'strong accent', fg: CORAL }], wrap: 'word' } };
    const toRequest = { kind: 'text', props: { spans: [{ t: 'requestId=', s: 'muted' }, { t: 'req-1', s: 'strong accent', fg: CORAL }], wrap: 'word' } };
    const col = (...children: unknown[]) => ({ kind: 'col', props: { children } });

    expect(hook.request(results.requestQueued, {}, theme)).toEqual(
      col(toTarget, { kind: 'md', props: { text: 'Check the cards.\nTwo lines.' } }, status('queued · requestId=req-1 · queued')),
    );
    expect(hook.request(results.requestPending, {}, theme)).toEqual(
      col(toTarget, { kind: 'md', props: { text: 'Check the cards.' } }, status('saved · resending automatically · requestId=req-1')),
    );
    expect(hook.request(results.requestFailed, {}, theme)).toEqual(
      col(toTarget, { kind: 'md', props: { text: 'Check the cards.' } }, failure('coral_request failed: unknown target')),
    );
    expect(hook.complete(results.completeDone, {}, theme)).toEqual(
      col(toRequest, { kind: 'md', props: { text: 'Result body' } }, status('completed')),
    );
    expect(hook.complete(results.completeFailed, {}, theme)).toEqual(
      col(toRequest, { kind: 'md', props: { text: 'Result body' } }, failure('coral_complete failed: gone')),
    );
  });
});
