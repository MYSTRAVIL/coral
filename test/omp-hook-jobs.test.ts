import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import { mkdtemp, readdir, rm } from 'node:fs/promises';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { z } from 'zod';
import coralOmpHook from '../hooks/coral-omp-hook.js';

// coral_request as an omp background job. `FakeJobs` stands in for omp's job manager as omp 19.8.6
// runs it: `cancel` (a user or the agent) and `endConversation` (/new, /clear, a rewind) abort a job
// the same way, and only the end of the session says so (`isShutdown`). The release gate checks the
// same behavior against the real omp.

const TO = 'remote/coral/omp/@worker';
const originalFetch = globalThis.fetch;
let queueDir = '';

beforeEach(async () => {
  queueDir = await mkdtemp(join(tmpdir(), 'coral-omp-jobs-'));
  process.env.CORAL_HOOK_QUEUE_DIR = queueDir;
  process.env.CORAL_HOOK_RETRY_BASE_MS = '20';
});
afterEach(async () => {
  vi.restoreAllMocks();
  globalThis.fetch = originalFetch;
  delete process.env.CORAL_HOOK_QUEUE_DIR;
  delete process.env.CORAL_HOOK_RETRY_BASE_MS;
  await rm(queueDir, { recursive: true, force: true });
});

interface FakeJob {
  id: string;
  label: string;
  intent?: string;
  status: 'running' | 'completed' | 'failed' | 'cancelled';
  progress: string[];
  /** What omp delivers to the agent; a cancelled job delivers nothing. */
  delivered?: string;
  abort: () => void;
}

class FakeJobs {
  readonly all: FakeJob[] = [];
  limit = 100;
  private ending = false;

  readonly start = (
    label: string,
    run: (job: { jobId: string; signal: AbortSignal; isShutdown: () => boolean; reportProgress: (text: string) => Promise<void> }) => Promise<string>,
    options?: { intent?: string },
  ): string => {
    if (this.running().length >= this.limit) throw new Error(`Background job limit reached (${this.limit}).`);
    const controller = new AbortController();
    const job: FakeJob = {
      id: `coral-${this.all.length + 1}`, label, intent: options?.intent, status: 'running', progress: [],
      abort: () => { job.status = 'cancelled'; controller.abort(); },
    };
    this.all.push(job);
    const settle = (status: 'completed' | 'failed') => (value: unknown): void => {
      if (job.status !== 'running') return;
      job.status = status;
      job.delivered = value instanceof Error ? value.message : String(value);
    };
    run({
      jobId: job.id, signal: controller.signal, isShutdown: () => this.ending,
      reportProgress: async text => { job.progress.push(text); },
    }).then(settle('completed'), settle('failed'));
    return job.id;
  };

  running(): FakeJob[] { return this.all.filter(job => job.status === 'running'); }
  cancel(id: string): void { this.all.find(job => job.id === id && job.status === 'running')?.abort(); }
  endConversation(): void { for (const job of this.running()) job.abort(); }
  endSession(): void { this.ending = true; this.endConversation(); }
}

interface EventItem { envelope: Record<string, unknown> & { id: string; requestId: string } }
const event = (requestId: string, eventType: string, body: string, extra: Record<string, unknown> = {}): EventItem => ({
  envelope: {
    id: `${eventType}-${requestId}`, kind: 'event', eventType, requestId, body, sentAt: '',
    from: { machine: 'remote', harness: 'omp', session: 'worker', project: 'coral' }, ...extra,
  },
});

// Fake corald with an inbox that keeps an event until its ack.
function fakeCorald(options: {
  openRequests?: unknown;
  request?: (body: { requestId: string }) => Response | Promise<Response>;
  cancel?: (requestId: string) => Response | Promise<Response>;
} = {}) {
  const items: EventItem[] = [];
  const cancels: string[] = [];
  const registers: Array<Record<string, unknown>> = [];
  const streams = new Set<ReadableStreamDefaultController<Uint8Array>>();
  const signal = new TextEncoder().encode('event: inbox\ndata: {}\n\n');
  globalThis.fetch = vi.fn(async (input: string | URL | Request, init?: RequestInit) => {
    const { pathname } = new URL(String(input));
    const body = z.record(z.string(), z.unknown()).parse(JSON.parse(String(init?.body ?? '{}')));
    if (pathname === '/register') {
      registers.push(body);
      return Response.json({ brief: '', ...(body.previousSession ? { moved: true } : {}), ...(options.openRequests ? { openRequests: options.openRequests } : {}) });
    }
    if (pathname === '/events') {
      return new Response(new ReadableStream<Uint8Array>({
        start(controller) {
          streams.add(controller);
          controller.enqueue(signal);
          init?.signal?.addEventListener('abort', () => { streams.delete(controller); controller.close(); }, { once: true });
        },
      }));
    }
    if (pathname === '/inbox') return Response.json({ items: [...items] });
    if (pathname === '/ack') {
      for (const id of body.ids as string[]) items.splice(items.findIndex(item => item.envelope.id === id), 1);
      return Response.json({ ok: true });
    }
    const requestId = String(body.requestId);
    if (pathname === '/request') return options.request?.({ requestId }) ?? Response.json({ requestId, status: 'submitted', to: TO, note: 'corald note' });
    if (pathname === '/cancel') {
      cancels.push(requestId);
      return options.cancel?.(requestId) ?? Response.json({ ok: true, requestId, status: 'cancelled' });
    }
    return Response.json({ ok: true });
  }) as typeof fetch;
  return {
    cancels,
    registers,
    unread: () => items.length,
    send(...sent: EventItem[]) {
      items.push(...sent);
      for (const stream of streams) stream.enqueue(signal);
    },
  };
}

type Handler = (event: unknown, ctx: unknown) => unknown;
interface ToolResult { isError?: boolean; content: Array<{ text: string }>; details?: { job?: string; requestId?: string; status?: string } }

async function startHook(jobs: FakeJobs | undefined, agent: Record<string, unknown> = { kind: 'main', id: 'Main' }) {
  const handlers = new Map<string, Handler[]>();
  const listeners = new Map<string, Set<(data: unknown) => void>>();
  const asides: string[] = [];
  let execute: ((id: string, params: unknown) => Promise<ToolResult>) | undefined;
  coralOmpHook({
    on(name: string, handler: Handler) { handlers.set(name, [...(handlers.get(name) ?? []), handler]); },
    events: {
      on(channel: string, listener: (data: unknown) => void) {
        const set = listeners.get(channel) ?? new Set();
        listeners.set(channel, set.add(listener));
        return () => { set.delete(listener); };
      },
      emit(channel: string, data: unknown) { for (const listener of listeners.get(channel) ?? []) listener(data); },
    },
    sendMessage(message: { content: string }) { asides.push(message.content); },
    zod: z,
    registerTool(def: { name: string; execute: (id: string, params: unknown) => Promise<ToolResult> }) {
      if (def.name === 'coral_request') execute = def.execute;
    },
  } as unknown as Parameters<typeof coralOmpHook>[0]);
  let session = 'sender';
  const run = async (name: string, payload: unknown = {}): Promise<void> => {
    const ctx = { cwd: 'C:\\repo', sessionManager: { getSessionId: () => session }, agent, ...(jobs ? { startAsyncJob: jobs.start } : {}) };
    for (const handler of handlers.get(name) ?? []) await handler(payload, ctx);
  };
  await run('session_start');
  return {
    asides,
    run,
    moveTo(id: string) { session = id; },
    async request(body = 'do the work') {
      const result = await execute!('call-1', { to: TO, body });
      const answer = result.isError ? {} : JSON.parse(result.content[0].text) as { requestId: string; job?: string; note?: string };
      return { result, ...answer, requestId: (answer as { requestId: string }).requestId };
    },
    stop: () => run('session_shutdown'),
  };
}

const soon = { timeout: 3_000, interval: 10 };
const graceOver = { timeout: 6_000, interval: 20 };
const settled = (): Promise<void> => new Promise(resolve => setTimeout(resolve, 100));

describe('coral_request as an omp background job', () => {
  it('shows the request in the job list and delivers its result once, as the job', async () => {
    const jobs = new FakeJobs();
    const corald = fakeCorald();
    const hook = await startHook(jobs);
    const { requestId, job, note, result } = await hook.request('inspect the diff');
    expect(jobs.running()).toMatchObject([{ id: job, label: `coral request to ${TO}`, intent: 'inspect the diff' }]);
    expect(result.details).toMatchObject({ requestId, job, status: 'submitted' });
    expect(note).toContain(`proc://${job}/kill`);
    expect(note).not.toContain('corald note');
    expect(corald.registers[0]).toMatchObject({ jobs: true });

    corald.send(event(requestId, 'receipt', 'Queued for the worker.'), event(requestId, 'accepted', 'The worker accepted the request.'));
    await vi.waitFor(() => expect(jobs.all[0].progress.at(-1)).toBe('The worker accepted the request.'), soon);
    corald.send(event(requestId, 'completed', 'THE ANSWER'));
    await vi.waitFor(() => expect(jobs.all[0]).toMatchObject({ status: 'completed', delivered: expect.stringContaining('THE ANSWER') }), soon);
    expect(jobs.all[0].delivered).toContain(`REQUEST #${requestId} completed by remote/coral/omp/@worker`);
    expect(jobs.all[0].delivered).not.toContain('It asked');
    // Every event is acked, and none of them was delivered a second time.
    await vi.waitFor(() => expect(corald.unread()).toBe(0), soon);
    expect(hook.asides).toEqual([]);
    await hook.stop();
    expect(corald.cancels).toEqual([]);
  });

  it('fails the job when the request fails, also when corald refuses it only on a resend', async () => {
    const jobs = new FakeJobs();
    let answers = 0;
    const corald = fakeCorald({
      request: ({ requestId }) => {
        answers += 1;
        if (answers === 2) return Response.json({ error: 'broker link down' }, { status: 503 });
        if (answers === 3) return Response.json({ error: 'invalid target machine' }, { status: 400 });
        return Response.json({ requestId, status: 'submitted' });
      },
    });
    const hook = await startHook(jobs);
    const { requestId } = await hook.request();
    corald.send(event(requestId, 'failed', 'target session ended', { failureCode: 'target_not_found' }));
    await vi.waitFor(() => expect(jobs.all[0]).toMatchObject({ status: 'failed', delivered: expect.stringContaining('(target_not_found): target session ended') }), soon);

    const { result } = await hook.request();
    expect(result.details).toMatchObject({ status: 'pending', job: 'coral-2' });
    await vi.waitFor(() => expect(jobs.all[1]).toMatchObject({ status: 'failed', delivered: expect.stringContaining('invalid target machine') }), soon);
    expect(hook.asides).toEqual([]);
    await hook.stop();
  });

  it('delivers a result that beats the answer to its submit', async () => {
    const jobs = new FakeJobs();
    const corald = fakeCorald({
      request: async ({ requestId }) => {
        corald.send(event(requestId, 'completed', 'faster than the submit'));
        await vi.waitFor(() => expect(corald.unread()).toBe(0), soon);
        return Response.json({ requestId, status: 'submitted' });
      },
    });
    const hook = await startHook(jobs);
    await hook.request();
    await vi.waitFor(() => expect(jobs.all[0]).toMatchObject({ status: 'completed', delivered: expect.stringContaining('faster than the submit') }), soon);
    expect(hook.asides).toEqual([]);
    await hook.stop();
  });

  it('starts no job for a request that corald refuses at once', async () => {
    const jobs = new FakeJobs();
    fakeCorald({ request: () => Response.json({ error: 'invalid target' }, { status: 400 }) });
    const hook = await startHook(jobs);
    expect((await hook.request()).result.isError).toBe(true);
    expect(jobs.all).toEqual([]);
    await hook.stop();
  });

  it('cancels the request at corald when its job is cancelled', async () => {
    const jobs = new FakeJobs();
    const corald = fakeCorald();
    const hook = await startHook(jobs);
    const first = await hook.request();
    const second = await hook.request();
    jobs.cancel(first.job!);
    await vi.waitFor(() => expect(corald.cancels).toEqual([first.requestId]), graceOver);
    expect(jobs.running().map(job => job.id)).toEqual([second.job]);
    await vi.waitFor(async () => expect(await readdir(queueDir)).toEqual([]), soon);
    // A worker that had finished just before: its result still reaches the agent.
    corald.send(event(first.requestId, 'completed', 'done anyway'));
    await vi.waitFor(() => expect(hook.asides).toEqual([expect.stringContaining('done anyway')]), soon);
    await hook.stop();
  }, 10_000);

  it('sends a cancel at the shutdown when the grace period has not passed', async () => {
    const jobs = new FakeJobs();
    const corald = fakeCorald();
    const hook = await startHook(jobs);
    const { requestId, job } = await hook.request();
    jobs.cancel(job!);
    await hook.stop();
    expect(new Set(corald.cancels)).toEqual(new Set([requestId]));
    expect(await readdir(queueDir)).toEqual([]);
  });

  it('leaves the request alone when the session ends', async () => {
    const jobs = new FakeJobs();
    const corald = fakeCorald();
    const hook = await startHook(jobs);
    await hook.request();
    await hook.stop();
    jobs.endSession();
    await settled();
    expect(corald.cancels).toEqual([]);
  });

  // Each of these aborts the job like a cancel does.
  it.each([
    ['/clear', [], ['session_clear', {}]],
    ['a rewind', [], ['session_tree', {}]],
    ['/new', ['session_before_switch', { reason: 'new' }], ['session_switch', { reason: 'new' }]],
    ['/resume', ['session_before_switch', { reason: 'resume' }], ['session_switch', { reason: 'resume' }]],
    ['a branch', ['session_before_branch', {}], ['session_branch', {}]],
  ] as const)('keeps the request through %s, with a new job in the conversation that follows', async (name, before, after) => {
    const jobs = new FakeJobs();
    const corald = fakeCorald();
    const hook = await startHook(jobs);
    const { requestId } = await hook.request();
    corald.send(event(requestId, 'accepted', 'accepted'));
    await vi.waitFor(() => expect(jobs.all[0].progress).toContain('accepted'), soon);

    if (before.length) await hook.run(before[0], before[1]);
    jobs.endConversation();
    if (before.length) hook.moveTo('sender-2');
    await hook.run(after[0], after[1]);
    expect(jobs.running()).toMatchObject([{ id: 'coral-2', label: `coral request to ${TO}`, progress: ['accepted'] }]);

    // Past the time after which an abort counts as a cancel.
    await new Promise(resolve => setTimeout(resolve, 3_300));
    expect(corald.cancels).toEqual([]);
    corald.send(event(requestId, 'completed', `after ${name}`));
    await vi.waitFor(() => expect(jobs.all[1]).toMatchObject({ status: 'completed', delivered: expect.stringContaining(`after ${name}`) }), soon);
    // The conversation may not know the request, so the result says what it was about.
    expect(jobs.all[1].delivered).toContain(`It asked ${TO}: "do the work"`);
    expect(hook.asides).toEqual([]);
    await hook.stop();
  }, 10_000);

  it('brings the job back with the next turn when an announced transition never came', async () => {
    const jobs = new FakeJobs();
    const corald = fakeCorald();
    const hook = await startHook(jobs);
    const { job } = await hook.request();
    await hook.run('session_before_switch', { reason: 'new' });
    jobs.endConversation();
    await hook.run('agent_start');
    expect(jobs.running()).toHaveLength(1);
    // The refused transition is over: from here a cancel is a cancel again.
    jobs.cancel(jobs.running()[0].id);
    await vi.waitFor(() => expect(corald.cancels).toHaveLength(1), graceOver);
    expect(job).toBe('coral-1');
    await hook.stop();
  }, 10_000);

  it('drops a cancelled request that corald has not taken yet, and still tells corald', async () => {
    const jobs = new FakeJobs();
    const requests: string[] = [];
    const corald = fakeCorald({
      request: ({ requestId }) => {
        requests.push(requestId);
        return Response.json({ error: 'broker link down' }, { status: 503 });
      },
    });
    const hook = await startHook(jobs);
    const { requestId, job } = await hook.request();
    jobs.cancel(job!);
    await vi.waitFor(() => expect(corald.cancels).toEqual([requestId]), graceOver);
    await vi.waitFor(async () => expect(await readdir(queueDir)).toEqual([]), soon);
    const sent = requests.length;
    await settled();
    expect(requests).toHaveLength(sent);
    expect(hook.asides).toEqual([]);
    await hook.stop();
  }, 10_000);

  it('repeats a cancel until a restarting corald answers', async () => {
    const jobs = new FakeJobs();
    let up = false;
    const corald = fakeCorald({
      cancel: requestId => up ? Response.json({ ok: true, requestId, status: 'cancelled' }) : Promise.reject(new TypeError('fetch failed')),
    });
    const hook = await startHook(jobs);
    const { job } = await hook.request();
    jobs.cancel(job!);
    await vi.waitFor(() => expect(corald.cancels.length).toBeGreaterThan(1), graceOver);
    up = true;
    await vi.waitFor(async () => expect(await readdir(queueDir)).toEqual([]), soon);
    expect(jobs.running()).toEqual([]);
    await hook.stop();
  }, 10_000);

  it('brings the job back, with the reason, when an older corald cannot cancel', async () => {
    const jobs = new FakeJobs();
    const corald = fakeCorald({ cancel: () => Response.json({ error: 'not found' }, { status: 404 }) });
    const hook = await startHook(jobs);
    const { requestId, job } = await hook.request();
    jobs.cancel(job!);
    await vi.waitFor(() => expect(jobs.running()).toMatchObject([
      { id: 'coral-2', progress: [expect.stringContaining('Could not cancel the request: this corald is too old')] },
    ]), graceOver);
    corald.send(event(requestId, 'completed', 'finished regardless'));
    await vi.waitFor(() => expect(jobs.all[1].delivered).toContain('finished regardless'), soon);
    expect(hook.asides).toEqual([]);
    await hook.stop();
  }, 10_000);

  it.each([
    ['an omp without startAsyncJob', undefined],
    ["omp's job limit", 0],
  ])('delivers events as asides with %s', async (_name, limit) => {
    const jobs = limit === undefined ? undefined : new FakeJobs();
    if (jobs) jobs.limit = 0;
    const corald = fakeCorald();
    const hook = await startHook(jobs);
    const { requestId, job, note } = await hook.request();
    expect(job).toBeUndefined();
    expect(note).toBe('corald note');
    corald.send(event(requestId, 'accepted', 'accepted'));
    await vi.waitFor(() => expect(hook.asides).toEqual([expect.stringContaining('accepted by')]), soon);
    corald.send(event(requestId, 'completed', 'plain result'));
    await vi.waitFor(() => expect(hook.asides).toHaveLength(2), soon);
    expect(hook.asides[1]).toContain('plain result');
    await hook.stop();
  });

  it('lists the requests an earlier process of the session sent', async () => {
    const jobs = new FakeJobs();
    const corald = fakeCorald({ openRequests: [{ requestId: 'req-old', to: TO, body: 'from yesterday' }] });
    const hook = await startHook(jobs);
    expect(jobs.running()).toMatchObject([{ label: `coral request to ${TO}`, intent: 'from yesterday' }]);
    corald.send(event('req-old', 'completed', 'late answer'));
    await vi.waitFor(() => expect(jobs.all[0].delivered).toContain('late answer'), soon);
    expect(hook.asides).toEqual([]);
    await hook.stop();
  });

  it("gives a subagent's request to the main session, which gets its result", async () => {
    const jobs = new FakeJobs();
    const subJobs = new FakeJobs();
    const corald = fakeCorald();
    const main = await startHook(jobs);
    const sub = await startHook(subJobs, { kind: 'sub', id: 'Worker', name: 'task', depth: 1, parentId: 'Main' });
    const { requestId, job } = await sub.request('from the subagent');
    expect(jobs.running()).toMatchObject([{ id: job, intent: 'from the subagent' }]);
    expect(subJobs.all).toEqual([]);
    corald.send(event(requestId, 'completed', 'for the child'));
    await vi.waitFor(() => expect(jobs.all[0].delivered).toContain('for the child'), soon);
    await sub.stop();
    await main.stop();
  });
});
