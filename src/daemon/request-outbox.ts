import { appendFileSync, existsSync, mkdirSync, readFileSync, renameSync, writeFileSync } from 'node:fs';
import { appendFile } from 'node:fs/promises';
import { join } from 'node:path';
import { z } from 'zod';
import type {
  FromAddress,
  Harness,
  RequestEnvelope,
  RequestEventEnvelope,
  RequestFailureCode,
  ToAddress,
} from '../types.js';

export type RequestPhase = 'created' | 'queued' | 'accepted' | 'completed' | 'failed' | 'cancelled';

export interface RequestDeadlines {
  receiptTimeoutMs: number;
  acceptanceTimeoutMs: number;
  completionTimeoutMs: number;
}

export interface RequestRecord extends RequestDeadlines {
  requestId: string;
  from: FromAddress;
  to: ToAddress;
  body: string;
  mode?: RequestEnvelope['mode'];
  phase: RequestPhase;
  createdAt: string;
  queuedAt?: string;
  acceptedAt?: string;
  completedAt?: string;
  failedAt?: string;
  cancelledAt?: string;
  cancelReason?: string;
  /** When the broker took the cancel. Until then every startup publishes it again. */
  cancelPublishedAt?: string;
  deadlineAt?: number;
  result?: string;
  failureCode?: RequestFailureCode;
  failureMessage?: string;
}

export interface RequestTransition {
  changed: boolean;
  record?: RequestRecord;
}

const HarnessSchema = z.enum(['claude', 'omp', 'hermes', 'service']);
const FromAddressSchema: z.ZodType<FromAddress> = z.object({
  machine: z.string(),
  harness: HarnessSchema,
  session: z.string(),
  project: z.string().optional(),
  activity: z.string().optional(),
  title: z.string().optional(),
});
const ToAddressSchema: z.ZodType<ToAddress> = z.object({
  machine: z.string(),
  harness: HarnessSchema,
  scope: z.string().optional(),
  session: z.string().optional(),
});
const FailureCodeSchema = z.enum([
  'target_not_found',
  'target_rejected',
  'delivery_timeout',
  'acceptance_timeout',
  'completion_timeout',
  'persona_runtime_timeout',
  'processing_error',
  'transport_error',
]);
const RequestRecordSchema: z.ZodType<RequestRecord> = z.object({
  requestId: z.string(),
  from: FromAddressSchema,
  to: ToAddressSchema,
  body: z.string(),
  mode: z.enum(['persona', 'oneshot', 'steer', 'interrupt', 'spawn']).optional(),
  phase: z.enum(['created', 'queued', 'accepted', 'completed', 'failed', 'cancelled']),
  createdAt: z.string(),
  queuedAt: z.string().optional(),
  acceptedAt: z.string().optional(),
  completedAt: z.string().optional(),
  failedAt: z.string().optional(),
  cancelledAt: z.string().optional(),
  cancelReason: z.string().optional(),
  cancelPublishedAt: z.string().optional(),
  deadlineAt: z.number().optional(),
  result: z.string().optional(),
  failureCode: FailureCodeSchema.optional(),
  failureMessage: z.string().optional(),
  receiptTimeoutMs: z.number(),
  acceptanceTimeoutMs: z.number(),
  completionTimeoutMs: z.number(),
});
const RequestStoreSchema = z.object({ version: z.literal(1), records: z.array(RequestRecordSchema) });

const TERMINAL_PHASES: Partial<Record<RequestPhase, true>> = {
  completed: true,
  failed: true,
  cancelled: true,
};

export interface RequestOutboxOptions {
  /** Startup compaction drops terminal records older than this many ms. Unset keeps every record. */
  retentionMs?: number;
  /** Clock for the retention cutoff; tests inject a fixed time. */
  now?: () => number;
}

// Outboxes holding lines that no completed async write has confirmed. The `exit` hook appends
// them synchronously so an abrupt process.exit() does not drop a transition.
const unflushedOutboxes = new Set<RequestOutbox>();
process.on('exit', () => {
  for (const outbox of unflushedOutboxes) outbox.flushSync();
});

/**
 * Request lifecycle records, persisted as an append-only JSONL log (`request-outbox.jsonl`).
 * Every change appends the full current record; on load the last line per requestId wins.
 * Appends are queued in memory and written asynchronously, one write in flight at a time, so a
 * transition never blocks the event loop. Callers that must not answer before a record is on
 * disk await `flush()`.
 */
export class RequestOutbox {
  private readonly path: string;
  private readonly records = new Map<string, RequestRecord>();
  /** Ids of non-terminal records that still carry a deadline; the only ones `expire` walks. */
  private readonly pending = new Set<string>();
  private readonly options: RequestOutboxOptions;
  /** Lines not yet handed to a write. */
  private queued: string[] = [];
  /** Lines of the write in flight; their outcome is unknown until it settles. */
  private inFlight: string[] = [];
  private enqueuedCount = 0;
  private writtenCount = 0;
  /** A failed or abandoned write may have left a partial line; start the next write on a new line. */
  private needsSeparator = false;
  private writing: Promise<void> | undefined;

  constructor(stateDir: string, options: RequestOutboxOptions = {}) {
    this.options = options;
    mkdirSync(stateDir, { recursive: true });
    this.path = join(stateDir, 'request-outbox.jsonl');
    this.load(join(stateDir, 'request-outbox.json'));
  }

  create(request: RequestEnvelope, deadlines: RequestDeadlines): RequestRecord {
    if (request.id !== request.requestId) {
      throw new Error('request id and requestId must match');
    }
    const existing = this.records.get(request.requestId);
    if (existing) return this.copy(existing);

    const createdMs = Date.parse(request.sentAt);
    if (!Number.isFinite(createdMs)) throw new Error(`invalid request timestamp: ${request.sentAt}`);
    const record: RequestRecord = {
      requestId: request.requestId,
      from: { ...request.from },
      to: { ...request.to },
      body: request.body,
      ...(request.mode ? { mode: request.mode } : {}),
      phase: 'created',
      createdAt: request.sentAt,
      deadlineAt: createdMs + deadlines.receiptTimeoutMs,
      ...deadlines,
    };
    this.records.set(record.requestId, record);
    this.append(record);
    return this.copy(record);
  }

  // Deadlines count from `receivedAt`, this machine's clock. `event.sentAt` is the target's, and a
  // target without the right time (a Pi after a power cut) would fail the request at once.
  applyEvent(event: RequestEventEnvelope, receivedAt = Date.now()): RequestTransition {
    const record = this.records.get(event.requestId);
    if (!record || this.isTerminal(record.phase)) return { changed: false, record: record ? this.copy(record) : undefined };

    let changed = false;
    switch (event.eventType) {
      case 'receipt':
        if (record.phase === 'created') {
          record.phase = 'queued';
          record.queuedAt = event.sentAt;
          record.deadlineAt = receivedAt + record.acceptanceTimeoutMs;
          changed = true;
        }
        break;
      case 'accepted':
        if (record.phase === 'created' || record.phase === 'queued') {
          record.phase = 'accepted';
          record.acceptedAt = event.sentAt;
          record.deadlineAt = receivedAt + record.completionTimeoutMs;
          changed = true;
        }
        break;
      case 'completed':
        record.phase = 'completed';
        record.acceptedAt ??= event.sentAt;
        record.completedAt = event.sentAt;
        record.result = event.body;
        delete record.deadlineAt;
        changed = true;
        break;
      case 'failed':
        record.phase = 'failed';
        record.failedAt = event.sentAt;
        record.failureCode = event.failureCode ?? 'processing_error';
        record.failureMessage = event.body;
        delete record.deadlineAt;
        changed = true;
        break;
      case 'cancelled':
        record.phase = 'cancelled';
        record.cancelledAt = event.sentAt;
        delete record.deadlineAt;
        changed = true;
        break;
    }

    if (changed) this.append(record);
    return { changed, record: this.copy(record) };
  }

  fail(requestId: string, failureCode: RequestFailureCode, message: string, at = new Date().toISOString()): RequestTransition {
    const record = this.records.get(requestId);
    if (!record || this.isTerminal(record.phase)) return { changed: false, record: record ? this.copy(record) : undefined };
    record.phase = 'failed';
    record.failedAt = at;
    record.failureCode = failureCode;
    record.failureMessage = message;
    delete record.deadlineAt;
    this.append(record);
    return { changed: true, record: this.copy(record) };
  }

  /** The sender cancels its request. A finished one stays as it is. */
  cancel(requestId: string, reason: string): RequestTransition {
    const record = this.records.get(requestId);
    if (!record || this.isTerminal(record.phase)) return { changed: false, record: record ? this.copy(record) : undefined };
    record.phase = 'cancelled';
    record.cancelledAt = new Date().toISOString();
    record.cancelReason = reason;
    delete record.deadlineAt;
    this.append(record);
    return { changed: true, record: this.copy(record) };
  }

  markCancelPublished(requestId: string): void {
    const record = this.records.get(requestId);
    if (!record) return;
    record.cancelPublishedAt = new Date().toISOString();
    this.append(record);
  }

  /** Cancels the broker has not confirmed: corald stopped or crashed before. */
  unpublishedCancels(): RequestRecord[] {
    return [...this.records.values()]
      .filter(record => record.phase === 'cancelled' && !record.cancelPublishedAt)
      .map(record => this.copy(record));
  }

  /** The unfinished requests a local session sent. */
  openFrom(harness: Harness, session: string): RequestRecord[] {
    const open: RequestRecord[] = [];
    for (const requestId of this.pending) {
      const record = this.records.get(requestId);
      if (record && record.from.harness === harness && record.from.session === session) open.push(this.copy(record));
    }
    return open;
  }

  /**
   * Hands every unfinished request a local session sent to that session's new id (same process,
   * new session id), so its later lifecycle events reach the new inbox. Returns the count moved.
   */
  reown(harness: Harness, fromSession: string, toSession: string): number {
    let moved = 0;
    for (const record of this.records.values()) {
      if (this.isTerminal(record.phase) || record.from.harness !== harness || record.from.session !== fromSession) continue;
      record.from = { ...record.from, session: toSession };
      this.append(record);
      moved += 1;
    }
    return moved;
  }

  expire(now = Date.now()): RequestRecord[] {
    const expired: RequestRecord[] = [];
    for (const requestId of [...this.pending]) {
      const record = this.records.get(requestId);
      if (!record || record.deadlineAt === undefined || record.deadlineAt > now || this.isTerminal(record.phase)) continue;
      const failureCode: RequestFailureCode = record.phase === 'created'
        ? 'delivery_timeout'
        : record.phase === 'queued'
          ? 'acceptance_timeout'
          : 'completion_timeout';
      const failureMessage = failureCode === 'delivery_timeout'
        ? 'Target did not confirm durable delivery before the receipt deadline.'
        : failureCode === 'acceptance_timeout'
          ? 'Target did not accept the queued request before the acceptance deadline.'
          : 'Target accepted the request but did not complete it before the completion deadline.';
      record.phase = 'failed';
      record.failedAt = new Date(now).toISOString();
      record.failureCode = failureCode;
      record.failureMessage = failureMessage;
      delete record.deadlineAt;
      this.append(record);
      expired.push(this.copy(record));
    }
    return expired;
  }

  get(requestId: string): RequestRecord | undefined {
    const record = this.records.get(requestId);
    return record ? this.copy(record) : undefined;
  }

  list(): RequestRecord[] {
    return [...this.records.values()].map(record => this.copy(record));
  }

  /** Resolves once every line queued before the call is written; rejects if a write fails. */
  async flush(): Promise<void> {
    const target = this.enqueuedCount;
    while (this.writtenCount < target) await this.drain();
  }

  /** Synchronously appends every line no completed write has confirmed. Used on process exit. */
  flushSync(): void {
    const lines = [...this.inFlight, ...this.queued];
    if (lines.length === 0) return;
    // An in-flight write may have landed partially, so start on a fresh line. Re-appending a line
    // that did land is harmless: replay keeps the last line per requestId, and order is preserved.
    const separator = this.needsSeparator || this.inFlight.length > 0 ? '\n' : '';
    try {
      appendFileSync(this.path, separator + lines.join(''));
      this.inFlight = [];
      this.queued = [];
      this.writtenCount = this.enqueuedCount;
      this.needsSeparator = false;
      unflushedOutboxes.delete(this);
    } catch (error) {
      console.error(`request outbox: synchronous flush of ${lines.length} line(s) to ${this.path} failed:`, error);
    }
  }

  private isTerminal(phase: RequestPhase): boolean {
    return TERMINAL_PHASES[phase] === true;
  }

  private copy(record: RequestRecord): RequestRecord {
    return { ...record, from: { ...record.from }, to: { ...record.to } };
  }

  private append(record: RequestRecord): void {
    this.track(record);
    this.queued.push(`${JSON.stringify(record)}\n`);
    this.enqueuedCount += 1;
    unflushedOutboxes.add(this);
    this.drain().catch(error => {
      console.error(`request outbox: append to ${this.path} failed; ${this.queued.length} line(s) stay queued:`, error);
    });
  }

  private track(record: RequestRecord): void {
    if (record.deadlineAt !== undefined && !this.isTerminal(record.phase)) this.pending.add(record.requestId);
    else this.pending.delete(record.requestId);
  }

  /** When a terminal record finished; falls back to creation for a record with no terminal stamp. */
  private terminalAtMs(record: RequestRecord): number {
    const stamp = record.completedAt ?? record.failedAt ?? record.cancelledAt ?? record.createdAt;
    const ms = Date.parse(stamp);
    return Number.isFinite(ms) ? ms : Date.parse(record.createdAt);
  }

  /** Drops terminal records past the retention window. Returns how many were dropped. */
  private pruneExpired(): number {
    const { retentionMs } = this.options;
    if (retentionMs === undefined) return 0;
    const cutoff = (this.options.now ?? Date.now)() - retentionMs;
    let dropped = 0;
    for (const [requestId, record] of this.records) {
      if (!this.isTerminal(record.phase) || this.terminalAtMs(record) >= cutoff) continue;
      this.records.delete(requestId);
      dropped += 1;
    }
    return dropped;
  }

  private drain(): Promise<void> {
    this.writing ??= this.writeQueued().finally(() => {
      this.writing = undefined;
    });
    return this.writing;
  }

  private async writeQueued(): Promise<void> {
    while (this.queued.length > 0) {
      const batch = this.queued;
      this.queued = [];
      this.inFlight = batch;
      const separator = this.needsSeparator ? '\n' : '';
      try {
        await appendFile(this.path, separator + batch.join(''));
      } catch (error) {
        // Keep the lines, in order, for the next attempt; a partial write may precede them.
        this.queued = [...batch, ...this.queued];
        this.inFlight = [];
        this.needsSeparator = true;
        throw error;
      }
      this.inFlight = [];
      this.needsSeparator = false;
      this.writtenCount += batch.length;
    }
    if (this.writtenCount === this.enqueuedCount) unflushedOutboxes.delete(this);
  }

  private load(legacyPath: string): void {
    if (existsSync(this.path)) {
      const text = readFileSync(this.path, 'utf8');
      let lines = 0;
      let skipped = 0;
      for (const line of text.split('\n')) {
        if (!line.trim()) continue;
        lines += 1;
        const record = parseLogLine(line);
        if (!record) {
          skipped += 1;
          continue;
        }
        this.records.set(record.requestId, record);
      }
      if (skipped > 0) console.warn(`request outbox: skipped ${skipped} unreadable line(s) in ${this.path}`);
      const dropped = this.pruneExpired();
      this.trackAll();
      // A missing final newline means a torn write; compacting also restores a clean line boundary.
      if (dropped > 0 || lines > this.records.size || (text.length > 0 && !text.endsWith('\n'))) this.compact();
      return;
    }
    if (!existsSync(legacyPath)) return;
    const legacy = RequestStoreSchema.parse(JSON.parse(readFileSync(legacyPath, 'utf8')));
    for (const record of legacy.records) this.records.set(record.requestId, record);
    this.pruneExpired();
    this.trackAll();
    this.compact();
    renameSync(legacyPath, `${legacyPath}.migrated`);
  }

  private trackAll(): void {
    for (const record of this.records.values()) this.track(record);
  }

  /** Rewrites the log as one line per record. Startup only, before any async append exists. */
  private compact(): void {
    const tmpPath = `${this.path}.tmp`;
    writeFileSync(tmpPath, [...this.records.values()].map(record => `${JSON.stringify(record)}\n`).join(''));
    renameSync(tmpPath, this.path);
  }
}

function parseLogLine(line: string): RequestRecord | undefined {
  try {
    const parsed = RequestRecordSchema.safeParse(JSON.parse(line));
    return parsed.success ? parsed.data : undefined;
  } catch {
    return undefined;
  }
}
