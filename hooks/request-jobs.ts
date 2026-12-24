// Each coral_request of this omp process as an omp background job (`ctx.startAsyncJob`, omp >=
// 19.4.9): omp lists it, delivers its result, keeps a headless run open for it, and lets the user
// (job list, `/jobs kill`) and the agent (`proc://<job>/kill`) cancel it. The jobs belong to the
// main session, because corald files every request of this process under it, a subagent's too.
//
// omp gives an extension job one abort signal and no reason. A cancel looks the same as the end of a
// conversation: /new, /resume, /clear, a branch and a rewind abort every job, and the requests must
// survive that. So an abort becomes a cancel only when no such transition shows up within
// CANCEL_GRACE_MS. After a transition the request gets a new job in the conversation that follows.
//
// Without a job (an older omp, or omp's limit of running jobs) a request's events arrive as asides.

import type { SpoolItemLite } from './coral-omp-hook.js';

/** The part of omp's extension context the jobs need. */
export interface JobContext {
  startAsyncJob?: (
    label: string,
    run: (job: { signal: AbortSignal; isShutdown: () => boolean; reportProgress: (text: string) => Promise<void> }) => Promise<string>,
    options?: { intent?: string },
  ) => string;
}

export interface OpenRequest { requestId: string; to: string; body: string }

export interface RequestJobsHost {
  /** The main session's context; undefined once the session has shut down. */
  context: () => JobContext | undefined;
  /** What the model reads of an event. */
  format: (item: SpoolItemLite) => string;
  /** Delivers an event that has no job to go to. */
  aside: (item: SpoolItemLite) => void;
  /** Cancels the request at corald. Resolves with corald's reason when it refused. */
  cancel: (requestId: string) => Promise<string | undefined>;
  log: (message: string) => void;
}

// Long enough for the event after a /clear or a rewind on a busy machine. The other transitions
// announce themselves before they abort (see transitionStarts).
const CANCEL_GRACE_MS = 3_000;
// A transition that was announced but never came (another extension refused it).
const TRANSITION_MS = 60_000;

type State =
  | 'submitting' // the tool has not heard from corald yet, so no job exists
  | 'job'
  | 'none' // no job: omp has none to give, or a transition ended it
  | 'aborted' // omp aborted the job and it is not clear yet why
  | 'cancelling';

interface Entry extends OpenRequest {
  state: State;
  /** Events that arrived before the job started. */
  early: SpoolItemLite[];
  /** The conversation that sent it is over, so the current one may not know it. */
  moved?: boolean;
  progress: string;
  report?: (text: string) => void;
  settle?: (item: SpoolItemLite) => void;
  timer?: NodeJS.Timeout;
}

export class RequestJobs {
  private readonly entries = new Map<string, Entry>();
  private transitionUntil = 0;

  constructor(private readonly host: RequestJobsHost) {}

  /** Before the submit, because the result can arrive before corald's answer to it. */
  expect(request: OpenRequest): void {
    this.entries.set(request.requestId, { ...request, state: 'submitting', early: [], progress: 'Sent.' });
  }

  /** The submit failed for good, and the tool said so. */
  drop(requestId: string): void {
    this.entries.delete(requestId);
  }

  /** Starts the job of a submitted request and returns its id, or undefined when there is none. */
  start(requestId: string): string | undefined {
    const entry = this.entries.get(requestId);
    return entry && this.startJob(entry);
  }

  /** Requests of this session that an earlier omp process sent. */
  restore(requests: OpenRequest[]): void {
    for (const request of requests) {
      if (this.entries.has(request.requestId)) continue;
      this.expect(request);
      this.start(request.requestId);
    }
  }

  /**
   * Takes an inbox event about one of these requests. False: the caller delivers it as an aside.
   * `cancelled` is never one of them: corald sends it to the session that worked on the request.
   */
  take(item: SpoolItemLite): boolean {
    const { envelope } = item;
    if (envelope.kind !== 'event' || envelope.eventType === 'cancelled') return false;
    const entry = this.entries.get(envelope.requestId);
    if (!entry) return false;
    if (entry.state === 'submitting') {
      entry.early.push(item);
      return true;
    }
    const final = envelope.eventType === 'completed' || envelope.eventType === 'failed';
    if (final) {
      this.entries.delete(entry.requestId);
      clearTimeout(entry.timer);
      if (entry.state !== 'job') return false;
      entry.settle?.(item);
      return true;
    }
    entry.progress = envelope.body;
    entry.report?.(entry.progress);
    return entry.state !== 'none';
  }

  /** omp is about to leave this conversation: the aborts that follow are no cancels. */
  transitionStarts(): void {
    this.transitionUntil = Date.now() + TRANSITION_MS;
    for (const entry of this.entries.values()) {
      if (entry.state === 'aborted') this.lose(entry);
    }
  }

  /** omp is in the conversation that follows. */
  transitionEnded(): void {
    this.transitionStarts();
    this.resume();
  }

  /** At a turn boundary: gives every request without a job a new one. */
  resume(): void {
    this.transitionUntil = 0;
    for (const entry of this.entries.values()) {
      if (entry.state === 'none') this.startJob(entry);
    }
  }

  /** The process ends: a cancel that still waits for its grace period goes out now. */
  cancelUndecided(): void {
    for (const entry of this.entries.values()) {
      if (entry.state === 'aborted') void this.cancel(entry);
    }
  }

  /** corald refused a cancel, so the request goes on, and so does its job. */
  cancelRefused(requestId: string, why: string): void {
    const entry = this.entries.get(requestId);
    if (entry?.state !== 'cancelling') return;
    entry.state = 'none';
    entry.progress = `Could not cancel the request: ${why}. The target goes on, and its result arrives here.`;
    this.startJob(entry);
  }

  /** Another process took this session's id, and the results go there. */
  abandon(reason: string): void {
    for (const entry of [...this.entries.values()]) {
      this.take({
        envelope: {
          id: `hook-abandoned-${entry.requestId}`,
          kind: 'event',
          eventType: 'failed',
          requestId: entry.requestId,
          body: reason,
          from: { machine: 'corald', harness: 'omp', session: '' },
        },
      });
    }
  }

  // omp tells the model to resume its work with a job's result. In an empty conversation there is no
  // such work, and a model went looking for some (seen in the release gate after /new).
  private result(entry: Entry, item: SpoolItemLite): string {
    const text = this.host.format(item);
    if (!entry.moved) return text;
    return `This session sent the request before its conversation was cleared, rewound or replaced. It asked ${entry.to}: ${JSON.stringify(entry.body.slice(0, 500))}. `
      + `If this conversation has no work that needs the result, tell the user about it in one line, start nothing, and end your turn.\n${text}`;
  }

  private startJob(entry: Entry): string | undefined {
    const context = this.host.context();
    let job: string | undefined;
    if (context?.startAsyncJob) {
      try {
        job = context.startAsyncJob(`coral request to ${entry.to}`, run => this.run(entry, run), { intent: entry.body });
        this.host.log(`job ${job}: request ${entry.requestId}`);
      } catch (error) {
        // omp's limit of running jobs. The next turn boundary tries again.
        this.host.log(`no job for request ${entry.requestId}: ${error instanceof Error ? error.message : String(error)}`);
      }
    }
    entry.state = job === undefined ? 'none' : 'job';
    for (const item of entry.early.splice(0)) {
      if (!this.take(item)) this.host.aside(item);
    }
    return job;
  }

  private run(
    entry: Entry,
    { signal, isShutdown, reportProgress }: { signal: AbortSignal; isShutdown: () => boolean; reportProgress: (text: string) => Promise<void> },
  ): Promise<string> {
    return new Promise((resolve, reject) => {
      entry.report = text => { void reportProgress(text); };
      entry.settle = item => {
        const text = this.result(entry, item);
        if (item.envelope.kind === 'event' && item.envelope.eventType === 'failed') reject(new Error(text));
        else resolve(text);
      };
      entry.report(entry.progress);
      signal.addEventListener('abort', () => {
        entry.report = undefined;
        entry.settle = undefined;
        // At once: omp waits for the end of an aborted job when it moves or closes the session.
        resolve(`Request #${entry.requestId} no longer has this job.`);
        // The session ends. The target goes on, and a later resume gets the result.
        if (isShutdown() || entry.state !== 'job') return;
        if (Date.now() < this.transitionUntil) {
          this.lose(entry);
          return;
        }
        entry.state = 'aborted';
        entry.timer = setTimeout(() => void this.cancel(entry), CANCEL_GRACE_MS);
        entry.timer.unref?.();
      }, { once: true });
    });
  }

  private lose(entry: Entry): void {
    clearTimeout(entry.timer);
    entry.state = 'none';
    entry.moved = true;
    this.host.log(`the conversation ended the job of request ${entry.requestId}`);
  }

  private async cancel(entry: Entry): Promise<void> {
    clearTimeout(entry.timer);
    entry.state = 'cancelling';
    this.host.log(`cancelling request ${entry.requestId}`);
    // The entry stays: a result that was already on its way still arrives, as an aside.
    const refused = await this.host.cancel(entry.requestId);
    if (refused !== undefined) this.cancelRefused(entry.requestId, refused);
  }
}
