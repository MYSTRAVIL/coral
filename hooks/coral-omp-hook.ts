// Coral bus integration for top-level oh-my-pi (omp) sessions.
// Installed into ~/.omp/agent/extensions/ by scripts/install-omp.mjs. The hook registers
// the session, injects the spawn brief, streams inbox notifications from corald, delivers
// requests into agent turns, and publishes presence. Request acceptance is automatic once
// delivery is committed to a turn; the model only calls coral_complete with its final result.
//
// Ordinary HTTP calls are time-capped and failures are swallowed so corald cannot destabilize
// omp. The long-lived /events stream has no request deadline and reconnects after disconnects.
// corald's /inbox is read-only: it returns every pending item until the hook accepts the request
// or acks the event, so the hook injects each item once and a lost read loses nothing.
// coral_request and coral_complete, and the accept and ack that settle a delivery, are durable:
// each is saved to a queue file before the first attempt and resent with the same id until
// corald answers, so a slow or down corald never loses one (corald deduplicates by requestId, and
// accept and ack are idempotent). See "Durable submit queue" below.
// omp-session-core derives the session's identity and busy/idle state; the hook keeps what is
// Coral's. request-jobs.ts runs each coral_request as an omp background job. omp loads an extension
// with no node_modules, so scripts/install-omp.mjs bundles both files with the core inlined
// (scripts/bundle-omp-hook.mjs). They import no Coral source modules.

import { randomUUID } from 'node:crypto';
import { appendFileSync, existsSync, mkdirSync, readFileSync, readdirSync, renameSync, statSync, unlinkSync, utimesSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { startSessionCore, type SessionStateV1 } from '@mystravil/omp-session-core';
// Host-provided: omp's extension loader resolves a STATIC import of an `@oh-my-pi/pi-tui` subpath
// to its own package (a dynamic import does not resolve from an extension). The bundle keeps them
// external, and the tests map them to stubs. `wrap` is the host's ANSI-aware word wrapper. `host`
// and `element` are read through their namespaces, so an omp lacking `nativeRendering` (whether
// omp renders natively, in Tern, right now) or `jsx` (pi-tui's node factory) still loads the hook
// and gets the terminal rows (see nativeJsx).
import * as piElement from '@oh-my-pi/pi-tui/element';
import * as piHost from '@oh-my-pi/pi-tui/host';
import { wrap } from '@oh-my-pi/pi-tui/text/width';
import { RequestJobs, type JobContext, type OpenRequest } from './request-jobs.js';

const CORALD_URL = process.env.CORAL_HTTP ?? 'http://127.0.0.1:7370';
// Register/status/reads: a turn boundary must never hang while corald is down.
const TIMEOUT_MS = 2500;
const HARNESS = 'omp';
// `omp -p`: the process exits when its turn ends, so nothing can wake it later. corald puts that in
// the spawn brief and in its answer to coral_request.
const HEADLESS = process.argv.includes('-p') || process.argv.includes('--print');

// Optional diagnostics: set CORAL_HOOK_DEBUG=<path> to trace hook events to a file.
const DEBUG_PATH = process.env.CORAL_HOOK_DEBUG;
function dbg(msg: string): void {
  if (!DEBUG_PATH) return;
  try { appendFileSync(DEBUG_PATH, `${new Date().toISOString()} ${msg}\n`); } catch { /* never block omp */ }
}

interface Ctx extends JobContext {
  cwd?: string;
  // getHeader, getSessionName and getBranch are on omp's ReadonlySessionManager and read the live
  // session. getBranch lists the entries from the root to the current leaf.
  sessionManager?: {
    getHeader?: () => unknown;
    getSessionName?: () => string | undefined;
    onSessionNameChanged?: (listener: () => void) => unknown;
    getBranch?: () => unknown[];
  };
}

interface SenderLite {
  machine: string;
  harness: string;
  session: string;
  project?: string;
  activity?: string;
  title?: string;
}

export type SpoolItemLite = {
  envelope:
    | { id: string; kind: 'request'; requestId: string; body: string; sentAt?: string; from: SenderLite }
    | {
        id: string;
        kind: 'event';
        eventType: 'receipt' | 'accepted' | 'completed' | 'failed' | 'cancelled';
        requestId: string;
        body: string;
        failureCode?: string;
        sentAt?: string;
        from: SenderLite;
      };
};

export function originalSessionTitle(sessionFile: string | undefined): string | undefined {
  if (!sessionFile) return undefined;

  let text: string;
  try {
    text = readFileSync(sessionFile, 'utf8');
  } catch {
    // A title is optional discovery metadata; an unreadable or unwritten file must not block OMP.
    return undefined;
  }

  // An untitled session record gets its auto-title later as the first `title_change` entry;
  // that entry is still the original objective, so later retitles stay ignored.
  let sessionSeen = false;
  for (const line of text.split(/\r?\n/)) {
    let record: unknown;
    try {
      record = JSON.parse(line);
    } catch {
      // The append-only session file can be mid-write; keep scanning its prior records.
      continue;
    }
    if (!record || typeof record !== 'object' || !('type' in record)) continue;
    const recordTitle = 'title' in record && typeof record.title === 'string' ? record.title : undefined;
    if (record.type === 'session') {
      if (recordTitle) return recordTitle;
      sessionSeen = true;
    } else if (sessionSeen && record.type === 'title_change' && recordTitle) {
      return recordTitle;
    }
  }
  return undefined;
}

// `null` means corald was unreachable or did not answer in time.
async function postJsonResponse<T = unknown>(
  path: string,
  body: unknown,
  timeoutMs = TIMEOUT_MS,
): Promise<{ status: number; data: T | null } | null> {
  try {
    const res = await fetch(`${CORALD_URL}${path}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(body),
      signal: AbortSignal.timeout(timeoutMs),
    });
    return { status: res.status, data: res.ok ? await res.json() as T : null };
  } catch {
    return null;
  }
}

async function postJson<T = unknown>(path: string, body: unknown, timeoutMs?: number): Promise<T | null> {
  return (await postJsonResponse<T>(path, body, timeoutMs))?.data ?? null;
}

// `null` means corald was unreachable or did not answer in time.
async function getJsonResponse<T>(path: string): Promise<{ status: number; data: T | null } | null> {
  try {
    const res = await fetch(`${CORALD_URL}${path}`, { signal: AbortSignal.timeout(TIMEOUT_MS) });
    return { status: res.status, data: res.ok ? await res.json() as T : null };
  } catch {
    return null;
  }
}

async function getJson<T>(path: string): Promise<T | null> {
  return (await getJsonResponse<T>(path))?.data ?? null;
}

// --- Durable submit queue ---------------------------------------------------------------------
// A loaded machine can starve corald past any client deadline, and a client abort on a mutating
// call used to drop the work. Each submit (request, cancel, complete) and each delivery settlement
// (accept, ack) is therefore written to its own queue file before the first attempt and removed
// only once corald answers: 2xx (accepted, or a duplicate of an earlier attempt that landed) or a
// final 4xx. Transport errors, timeouts, 5xx, and a 404 within RESTART_GRACE_MS keep the file, and
// one retry loop per process resends every entry this process owns with the same id, so corald's
// requestId dedup (cancel, accept and ack are idempotent) makes the resend safe. Module-level state is
// shared by the per-session factory closures of one omp process only while its subagents run on
// the main thread (`task.workerThreads: 0`, set by install-omp.mjs). omp >= 18.17 can host subagents
// in worker threads, and each worker re-imports the hook with its own copy of this state.
//
// Ownership is a per-process token, not the pid alone, because Windows recycles pids. The owner
// touches its entries' mtime on every retry tick and sweep; an entry is orphaned when its owner
// pid is dead OR its mtime is older than STALE_MS. Another hook process then claims it and
// resends it from there. Any entry older than QUEUE_MAX_AGE_MS is expired by whichever sweep
// sees it first, whoever owns it.

// An ack entry's `requestId` is the envelope id of the one event it acks.
type SubmitKind = 'request' | 'cancel' | 'complete' | 'accept' | 'ack';
const SUBMIT_PATHS = { request: '/request', cancel: '/cancel', complete: '/complete', accept: '/accept', ack: '/ack' } as const;
type SubmitPath = typeof SUBMIT_PATHS[SubmitKind];

interface QueueEntry {
  kind: SubmitKind;
  path: SubmitPath;
  payload: Record<string, unknown>;
  requestId: string;
  session: string;
  ownerPid: number;
  ownerToken: string;
  createdAt: string;
  // When an attempt last failed to reach corald (transport error or timeout, not an HTTP answer).
  lastTransportErrorAt?: string;
  // Claimed from another process: its session is gone, so terminal outcomes are only logged.
  orphaned?: boolean;
  // Submitted while this process was a standby copy of a session another live process owns. The
  // payload names no sender session; it is filled in, and the entry sent, once this process has
  // its own Coral identity. Until then nothing sends it, and an orphan is dropped, not claimed.
  awaitingIdentity?: boolean;
}

type Attempt =
  | { outcome: 'accepted'; data: unknown }
  | { outcome: 'rejected'; status: number; error: string }
  | { outcome: 'retry'; transport: boolean; error: string };

const HOOK_TOKEN = randomUUID();
const QUEUE_MAX_AGE_MS = 24 * 60 * 60 * 1000;
const RETRY_CAP_MS = 30_000;
const ORPHAN_SWEEP_MS = 60_000;
// Three missed sweeps. The retry loop (at most RETRY_CAP_MS apart) and the sweep both refresh it.
const STALE_MS = 3 * ORPHAN_SWEEP_MS;
// A restarted corald answers 404 for live targets until their hooks re-register, and for remote
// machines until retained presence returns. A 404 this soon after the entry was created, or after
// corald was last unreachable, is therefore retried rather than final.
const RESTART_GRACE_MS = 60_000;
// Total time for the pass that sends queued accepts, completions and cancels before corald is told a
// session ended (see flushQueue). It holds up a turn start after /clear or a session
// switch; the shutdown handler uses SHUTDOWN_BUDGET_MS instead.
const FLUSH_BUDGET_MS = 3000;
// omp gives each `session_shutdown` handler 2 s (`SESSION_SHUTDOWN_HANDLER_TIMEOUT_MS` in its
// extension runner) and then stops waiting for it. The hook's flush and deregister share this
// budget, which keeps a margin for the work around them.
const SHUTDOWN_BUDGET_MS = 1800;
const ENTRY_NAME = /^((?:request|cancel|complete|accept|ack)-[A-Za-z0-9_-]+\.json)(?:\.claim-(\d+))?$/;
// writeEntry's temporary file; a writer that died between write and rename leaves it behind.
const TMP_NAME = /^(?:request|cancel|complete|accept|ack)-[A-Za-z0-9_-]+\.json\.tmp-(\d+)$/;

// Read per use so tests can point each case at its own queue and shorten the deadlines
// (CORAL_HOOK_ATTEMPT_TIMEOUT_MS, CORAL_HOOK_RETRY_BASE_MS, CORAL_HOOK_RESTART_GRACE_MS,
// CORAL_HOOK_FLUSH_BUDGET_MS, CORAL_HOOK_SHUTDOWN_BUDGET_MS).
function queueDir(): string {
  return process.env.CORAL_HOOK_QUEUE_DIR ?? join(homedir(), '.coral', 'omp-hook-queue');
}
function positiveEnv(name: string): number | undefined {
  const value = Number(process.env[name]);
  return Number.isFinite(value) && value > 0 ? value : undefined;
}

function writeEntry(path: string, entry: QueueEntry): void {
  const tmp = `${path}.tmp-${process.pid}`;
  writeFileSync(tmp, JSON.stringify(entry));
  renameSync(tmp, path);
}

function readEntry(path: string): QueueEntry | undefined {
  const entry = loadEntry(path);
  return entry === 'corrupt' ? undefined : entry;
}

// `undefined`: unreadable right now (gone, or locked mid-rename on Windows). 'corrupt': the file
// was read but holds no valid entry. writeEntry renames a complete file into place, so a corrupt
// entry never heals.
function loadEntry(path: string): QueueEntry | 'corrupt' | undefined {
  let text: string;
  try {
    text = readFileSync(path, 'utf8');
  } catch {
    return undefined;
  }
  let raw: unknown;
  try {
    raw = JSON.parse(text);
  } catch {
    return 'corrupt';
  }
  const kindValue = readString(raw, 'kind');
  const kind = kindValue && Object.hasOwn(SUBMIT_PATHS, kindValue) ? kindValue as SubmitKind : undefined;
  const route = readField(raw, 'path');
  const payload = readField(raw, 'payload');
  const requestId = readString(raw, 'requestId');
  const ownerPid = readField(raw, 'ownerPid');
  const createdAt = readString(raw, 'createdAt');
  if (!kind || route !== SUBMIT_PATHS[kind]) return 'corrupt';
  if (!payload || typeof payload !== 'object' || !requestId) return 'corrupt';
  if (typeof ownerPid !== 'number' || !Number.isInteger(ownerPid) || ownerPid <= 0) return 'corrupt';
  if (!createdAt || Number.isNaN(Date.parse(createdAt))) return 'corrupt';
  return {
    kind,
    path: SUBMIT_PATHS[kind],
    payload: payload as Record<string, unknown>,
    requestId,
    session: readString(raw, 'session') ?? '',
    ownerPid,
    ownerToken: readString(raw, 'ownerToken') ?? '',
    createdAt,
    lastTransportErrorAt: readString(raw, 'lastTransportErrorAt'),
    orphaned: readField(raw, 'orphaned') === true,
    awaitingIdentity: readField(raw, 'awaitingIdentity') === true,
  };
}

// The owner's heartbeat. A missing file counts as fresh: someone else just moved it.
function isStale(path: string): boolean {
  try {
    return Date.now() - statSync(path).mtimeMs > STALE_MS;
  } catch {
    return false;
  }
}

function touch(path: string): void {
  const now = new Date();
  try { utimesSync(path, now, now); } catch { /* moved or removed meanwhile */ }
}

function isExpired(entry: QueueEntry): boolean {
  return Date.now() - Date.parse(entry.createdAt) > QUEUE_MAX_AGE_MS;
}

function removeEntry(path: string): void {
  try { unlinkSync(path); } catch { /* already gone */ }
}

function listEntries(): string[] {
  try {
    return readdirSync(queueDir()).filter(name => ENTRY_NAME.test(name) && !name.includes('.claim-')).map(name => join(queueDir(), name));
  } catch {
    return [];
  }
}

// EPERM means the process exists under another user; only ESRCH proves it is gone.
function processAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return readField(err, 'code') !== 'ESRCH';
  }
}

// `capMs` shortens the attempt to what is left of a bounded pass.
async function submitAttempt(path: string, payload: unknown, capMs?: number): Promise<Attempt> {
  // Short because a timed-out attempt is no longer lost, only retried.
  const timeoutMs = positiveEnv('CORAL_HOOK_ATTEMPT_TIMEOUT_MS') ?? 5000;
  let res: Response;
  try {
    res = await fetch(`${CORALD_URL}${path}`, {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(payload),
      signal: AbortSignal.timeout(Math.min(timeoutMs, capMs ?? timeoutMs)),
    });
  } catch (err) {
    return { outcome: 'retry', transport: true, error: `corald unreachable at ${CORALD_URL}: ${err instanceof Error ? err.message : String(err)}` };
  }
  // A 2xx whose body is cut off still means corald accepted the submit.
  const data: unknown = await res.json().catch(() => null);
  if (res.ok) return { outcome: 'accepted', data };
  const error = readString(data, 'error') ?? `HTTP ${res.status}`;
  if (res.status >= 400 && res.status < 500) return { outcome: 'rejected', status: res.status, error };
  return { outcome: 'retry', transport: false, error: `corald answered HTTP ${res.status}: ${error}` };
}

// Queue files whose attempt is running in this process; the retry loop leaves them alone.
const inFlight = new Set<string>();
let retryTimer: NodeJS.Timeout | undefined;
let retryDelayMs = 0;
let retryRunning = false;
let retryKicked = false;
let sweepTimer: NodeJS.Timeout | undefined;
// Set by the process's joined top-level session; a terminal failure of an owned entry (including
// one a subagent submitted) reaches the human and the agent through it.
let failureNotifier: ((item: SpoolItemLite) => void) | undefined;
// The same session's requests as omp background jobs, for its own tool calls and a subagent's.
let requestJobs: RequestJobs | undefined;

function entryPath(kind: SubmitKind, requestId: string): string {
  return join(queueDir(), `${kind}-${requestId.replace(/[^A-Za-z0-9-]/g, '_')}.json`);
}

// Write a new entry owned by this process. Returns whether it reached disk.
function saveEntry(path: string, entry: QueueEntry): boolean {
  try {
    mkdirSync(queueDir(), { recursive: true });
    writeEntry(path, entry);
    return true;
  } catch (err) {
    dbg(`queue: cannot save ${entry.kind} ${entry.requestId}: ${err instanceof Error ? err.message : String(err)}`);
    return false;
  }
}

function newEntry(entry: Omit<QueueEntry, 'ownerPid' | 'ownerToken' | 'createdAt'>): QueueEntry {
  return { ...entry, ownerPid: process.pid, ownerToken: HOOK_TOKEN, createdAt: new Date().toISOString() };
}

// Transport errors, timeouts and 5xx are retried. A 4xx is final, except a request's or
// completion's 404 within the restart grace of the entry's creation or of corald last being
// unreachable (see RESTART_GRACE_MS), and a completion's 409 while this process still has the
// request's accept queued (corald completes only a request it has seen accepted). Accept and ack
// act on the spool, which survives a restart, so their 404 means the item is gone. A cancel's 404
// comes from a corald that has no `/cancel` yet.
function shouldRetry(entry: QueueEntry, attempt: Exclude<Attempt, { outcome: 'accepted' }>): boolean {
  if (attempt.outcome === 'retry') return true;
  if (attempt.status === 409 && entry.kind === 'complete') return existsSync(entryPath('accept', entry.requestId));
  if (attempt.status !== 404 || (entry.kind !== 'request' && entry.kind !== 'complete')) return false;
  const grace = positiveEnv('CORAL_HOOK_RESTART_GRACE_MS') ?? RESTART_GRACE_MS;
  return [entry.createdAt, entry.lastTransportErrorAt].some(at => at !== undefined && Date.now() - Date.parse(at) <= grace);
}

// adoptSession moved the entry to a new session id while an attempt for the old id ran, so that
// attempt's failure says nothing about the entry as it now stands.
function adoptedDuring(path: string, attempted: QueueEntry): boolean {
  const current = readEntry(path);
  return !!current && current.session !== attempted.session;
}

// Save the entry, then make the first attempt. `pending` means the retry loop owns it now. An entry
// the queue could not save is final on any outcome, since nothing would resend it.
async function submitDurably(
  entry: Omit<QueueEntry, 'ownerPid' | 'ownerToken' | 'createdAt'>,
): Promise<{ attempt: Attempt; pending: boolean }> {
  const path = entryPath(entry.kind, entry.requestId);
  const saving = newEntry(entry);
  const saved = saveEntry(path, saving);
  inFlight.add(path);
  try {
    const attempt = await submitAttempt(entry.path, entry.payload);
    const adopted = attempt.outcome !== 'accepted' && saved && adoptedDuring(path, saving);
    if (!adopted && (attempt.outcome === 'accepted' || !saved || !shouldRetry(saving, attempt))) {
      removeEntry(path);
      if (attempt.outcome === 'rejected') dbg(`queue: ${entry.kind} ${entry.requestId} rejected: ${attempt.error}`);
      return { attempt, pending: false };
    }
    dbg(`queue: ${entry.kind} ${entry.requestId} pending: ${attempt.error}`);
    if (!adopted && attempt.outcome === 'retry' && attempt.transport) recordTransportError(path, saving);
    kickRetry();
    return { attempt, pending: true };
  } finally {
    inFlight.delete(path);
  }
}

// Cancel a request of this process. One still queued here goes no further; corald refuses an
// attempt of it that is still under way. Resolves with the reason when corald refused the cancel.
async function cancelAtCorald(requestId: string, session: string): Promise<string | undefined> {
  removeEntry(entryPath('request', requestId));
  const { attempt, pending } = await submitDurably({
    kind: 'cancel', path: '/cancel', payload: { harness: HARNESS, session, requestId }, requestId, session,
  });
  if (attempt.outcome === 'accepted' || pending) return undefined;
  return attempt.outcome === 'rejected' && attempt.status === 404 ? 'this corald is too old to cancel one' : attempt.error;
}

// Save a request from a standby copy without sending it (see `awaitingIdentity`).
function saveAwaitingIdentity(entry: Omit<QueueEntry, 'ownerPid' | 'ownerToken' | 'createdAt' | 'awaitingIdentity'>): boolean {
  const saved = saveEntry(entryPath(entry.kind, entry.requestId), newEntry({ ...entry, awaitingIdentity: true }));
  if (!saved) return false;
  dbg(`queue: ${entry.kind} ${entry.requestId} awaits an own session id`);
  // The sweep refreshes the entry's heartbeat, so other processes never take it for an orphan.
  startQueueSweep();
  return true;
}

// This process now holds `owned`. Requests saved while it stood by (`awaitingIdentity`) name it as
// their sender, and whatever is still queued under `previous`, whose inbox and outbox records
// corald just moved to `owned`, follows them there. The retry loop then sends them.
function adoptSession(owned: string, previous: string | undefined): void {
  let adopted = false;
  for (const path of listEntries()) {
    const entry = readEntry(path);
    if (!entry || entry.ownerToken !== HOOK_TOKEN) continue;
    if (!entry.awaitingIdentity && (!previous || entry.session !== previous)) continue;
    const { awaitingIdentity: _awaiting, ...rest } = entry;
    const from = readField(entry.payload, 'from');
    const payload = entry.kind === 'request'
      ? { ...entry.payload, from: { ...(from && typeof from === 'object' ? from : {}), session: owned } }
      : { ...entry.payload, session: owned };
    try {
      writeEntry(path, { ...rest, payload, session: owned });
      adopted = true;
      dbg(`queue: ${entry.kind} ${entry.requestId} sends as ${owned}`);
    } catch (err) {
      dbg(`queue: cannot move ${entry.requestId} to ${owned}: ${err instanceof Error ? err.message : String(err)}`);
    }
  }
  if (adopted) kickRetry();
}

// Set while this process's top-level session stands by on an id another live process owns.
// Module-level because a subagent's tools run in their own factory closure (on the main thread;
// see the submit queue on `task.workerThreads`). Resolves true once the process has its own
// identity (moved to a new id, or took the id over from an exited owner).
let identityRecheck: (() => Promise<boolean>) | undefined;

function recordTransportError(path: string, entry: QueueEntry): void {
  if (!existsSync(path)) return; // cancelled during the attempt
  try {
    writeEntry(path, { ...entry, lastTransportErrorAt: new Date().toISOString() });
  } catch (err) {
    dbg(`queue: cannot update ${entry.requestId}: ${err instanceof Error ? err.message : String(err)}`);
  }
}

// Restart the backoff at its base delay because a new entry joined the queue.
function kickRetry(): void {
  retryDelayMs = positiveEnv('CORAL_HOOK_RETRY_BASE_MS') ?? 1000;
  if (retryRunning) {
    retryKicked = true;
    return;
  }
  scheduleRetry();
}

function scheduleRetry(): void {
  clearTimeout(retryTimer);
  retryTimer = setTimeout(() => {
    retryTimer = undefined;
    void runRetryTick();
  }, retryDelayMs);
  retryTimer.unref?.();
}

async function runRetryTick(): Promise<void> {
  retryRunning = true;
  retryKicked = false;
  let remaining = true;
  try {
    remaining = await retryOwnedEntries();
  } catch (err) {
    dbg(`queue: retry tick failed: ${err instanceof Error ? err.message : String(err)}`);
  } finally {
    retryRunning = false;
  }
  if (retryKicked) {
    scheduleRetry();
    return;
  }
  if (!remaining) {
    retryDelayMs = 0;
    return;
  }
  retryDelayMs = Math.min(retryDelayMs * 2, RETRY_CAP_MS);
  scheduleRetry();
}

// Resend every entry this process owns. Returns whether any is still pending.
async function retryOwnedEntries(): Promise<boolean> {
  let remaining = false;
  for (const path of listEntries()) {
    if (inFlight.has(path)) continue;
    const entry = readEntry(path);
    if (!entry || entry.ownerToken !== HOOK_TOKEN) continue;
    if (isExpired(entry)) {
      expireEntry(path, entry);
      continue;
    }
    touch(path);
    // Never sent under the standby id; adoptSession hands it to this loop.
    if (entry.awaitingIdentity) continue;
    if (await resend(path, entry)) remaining = true;
  }
  return remaining;
}

// One resend of a saved entry. Returns whether it is still pending. `capMs` bounds the attempt.
async function resend(path: string, entry: QueueEntry, capMs?: number): Promise<boolean> {
  // An attempt already running for this entry (the first one, or the retry loop's) keeps its mark.
  const mark = !inFlight.has(path);
  if (mark) inFlight.add(path);
  let attempt: Attempt;
  try {
    attempt = await submitAttempt(entry.path, entry.payload, capMs);
  } finally {
    if (mark) inFlight.delete(path);
  }
  if (attempt.outcome === 'accepted') {
    removeEntry(path);
    dbg(`queue: ${entry.kind} ${entry.requestId} accepted on retry`);
    return false;
  }
  if (adoptedDuring(path, entry)) {
    dbg(`queue: ${entry.kind} ${entry.requestId} moved to a new session id; resending there`);
    return true;
  }
  if (attempt.outcome === 'rejected' && !shouldRetry(entry, attempt)) {
    removeEntry(path);
    // 410: the requester cancelled a request this session accepted; corald's error is the reason.
    reportTerminal(
      entry,
      attempt.status === 404 ? 'target_not_found' : attempt.status === 410 ? 'cancelled' : 'target_rejected',
      entry.kind === 'request'
        ? `corald rejected this request to ${String(entry.payload.to)} on resend: ${attempt.error}. It was not delivered.`
        : entry.kind === 'complete'
          ? `corald refused your completion on resend: ${attempt.status === 410 ? `the requester cancelled this request (${attempt.error})` : attempt.error}. The requester did not receive this result.`
          : `corald rejected it on resend: ${attempt.error}`,
    );
    return false;
  }
  dbg(`queue: ${entry.kind} ${entry.requestId} still pending: ${attempt.error}`);
  if (attempt.outcome === 'retry' && attempt.transport) recordTransportError(path, entry);
  return true;
}

// corald fails every request still in a session's spool when it is told the session ended (a
// deregister, or a move that ends its conversation), so a finished completion that has not landed
// yet would turn into a failure, and an accept that lands after the move would accept the request
// in a conversation that never saw it. One pass therefore sends this process's queued completions,
// each after its request's queued accept (corald completes only an accepted request), then the
// other accepts, until `deadline`, even when the retry loop has the same entry in flight: corald
// deduplicates both. Completions go first because a short budget must land finished work: at a
// deregister, an accepted request without a result fails like one never accepted. Queued cancels
// go along, because at a shutdown nothing in this process sends them later. Whatever is still
// pending afterwards stays with the retry loop.
async function flushQueue(
  deadline = Date.now() + (positiveEnv('CORAL_HOOK_FLUSH_BUDGET_MS') ?? FLUSH_BUDGET_MS),
): Promise<void> {
  const queued = new Map<string, QueueEntry>();
  for (const path of listEntries()) {
    const entry = readEntry(path);
    if (entry?.ownerToken === HOOK_TOKEN && entry.kind !== 'request' && entry.kind !== 'ack') queued.set(path, entry);
  }
  // A Set keeps first-insertion order, so the last loop appends only what is not placed yet.
  const order = new Set<string>();
  for (const [path, entry] of queued) {
    if (entry.kind !== 'complete') continue;
    const accept = entryPath('accept', entry.requestId);
    if (queued.has(accept)) order.add(accept);
    order.add(path);
  }
  for (const path of queued.keys()) order.add(path);
  let pending = false;
  for (const path of order) {
    const left = deadline - Date.now();
    if (left <= 0) break;
    // Read again: the retry loop may have landed the entry or moved it to a new session id.
    const entry = readEntry(path);
    if (entry && await resend(path, entry, left)) pending = true;
  }
  // The retry loop passes over an entry while this pass has it in flight.
  if (pending) kickRetry();
}

// Remove an entry past QUEUE_MAX_AGE_MS. The rename makes exactly one sweeping process report it.
// Only the owner's own entries reach its session; anything else is only logged.
function expireEntry(path: string, entry: QueueEntry): void {
  const claim = `${path}.claim-${process.pid}`;
  try {
    renameSync(path, claim);
  } catch {
    return;
  }
  removeEntry(claim);
  reportTerminal(
    entry.ownerToken === HOOK_TOKEN ? entry : { ...entry, orphaned: true },
    'delivery_timeout',
    entry.awaitingIdentity
      ? `This request to ${String(entry.payload.to)} was never sent: for 24 hours this session stayed a resumed copy of a session another live process owns and never got a Coral id of its own.`
      : entry.kind === 'request'
        ? `Coral could not confirm delivery of this request to ${String(entry.payload.to)}: corald never acknowledged it in 24 hours of resends. An earlier attempt may still have landed, so check \`coral outbox ${entry.requestId}\` (GET /outbox?requestId=${entry.requestId}) before resending.`
        : entry.kind === 'complete'
          ? `Coral could not confirm your completion: corald never acknowledged it in 24 hours of resends. Completing again with the same requestId is safe; corald treats a repeat as a duplicate.`
          : 'corald never acknowledged it in 24 hours of resends',
  );
}

function reportTerminal(entry: QueueEntry, failureCode: string, body: string): void {
  dbg(`queue: ${entry.kind} ${entry.requestId} failed (${failureCode}): ${body}`);
  // An accept or ack only settles a delivery the model already has; the requester's own deadline
  // reports a request whose acceptance never landed.
  if (entry.orphaned || entry.kind === 'accept' || entry.kind === 'ack') return;
  if (entry.kind === 'cancel') {
    requestJobs?.cancelRefused(entry.requestId, body);
    return;
  }
  if (!failureNotifier) {
    dbg(`queue: no top-level session to notify about ${entry.requestId}`);
    return;
  }
  failureNotifier({
    envelope: {
      id: `hook-${entry.kind}-${entry.requestId}`,
      kind: 'event',
      eventType: 'failed',
      requestId: entry.requestId,
      body,
      failureCode,
      sentAt: new Date().toISOString(),
      from: { machine: 'corald', harness: HARNESS, session: entry.session },
    },
  });
}

// Refresh this process's heartbeat, expire entries past their age limit, claim orphans, remove
// corrupt entries and leftover temp files, and restart the loop for entries this process owns.
function sweepQueue(): void {
  let names: string[];
  try {
    names = readdirSync(queueDir());
  } catch {
    return;
  }
  let owned = false;
  for (const name of names) {
    const leftover = TMP_NAME.exec(name);
    if (leftover) {
      // A write takes milliseconds, so a stale temp file of a live (or recycled) pid is left over too.
      const writer = Number(leftover[1]);
      const path = join(queueDir(), name);
      if (!processAlive(writer) || isStale(path)) {
        removeEntry(path);
        dbg(`queue: removed ${name}, left behind by pid ${writer}`);
      }
      continue;
    }
    const match = ENTRY_NAME.exec(name);
    if (!match) continue;
    const source = join(queueDir(), name);
    const target = join(queueDir(), match[1]);
    if (match[2] !== undefined) {
      // A claim abandoned by its claimer: dead, or a recycled pid whose claim went stale.
      const claimer = Number(match[2]);
      if (claimer === process.pid || (processAlive(claimer) && !isStale(source))) continue;
    } else {
      const entry = loadEntry(target);
      if (entry === 'corrupt') {
        removeEntry(target);
        dbg(`queue: removed corrupt entry ${name}`);
        continue;
      }
      if (!entry) continue;
      if (isExpired(entry)) {
        if (!inFlight.has(target)) expireEntry(target, entry);
        continue;
      }
      if (entry.ownerToken === HOOK_TOKEN) {
        touch(target);
        owned = true;
        continue;
      }
      if (processAlive(entry.ownerPid) && !isStale(target)) continue;
    }
    if (claimEntry(source, target)) owned = true;
  }
  if (owned && !retryTimer && !retryRunning) kickRetry();
}

// The rename is the claim: of several processes sweeping the same orphan, only one rename of the
// source succeeds. The winner rewrites the entry under its own token and releases the claim name.
function claimEntry(source: string, target: string): boolean {
  const claim = `${target}.claim-${process.pid}`;
  try {
    renameSync(source, claim);
  } catch {
    return false; // another process claimed it first
  }
  // rename keeps the mtime, so read the heartbeat before touching the claim. The touch keeps a
  // live claim from looking abandoned to other sweeps.
  const stale = isStale(claim);
  touch(claim);
  const entry = readEntry(claim);
  // Unreadable, or a sweep that read the entry before its owner refreshed it or another process
  // finished claiming it.
  if (!entry || entry.ownerToken === HOOK_TOKEN || (processAlive(entry.ownerPid) && !stale)) {
    try { renameSync(claim, target); } catch { /* the owner resaves or resends it */ }
    return false;
  }
  if (entry.awaitingIdentity) {
    // Its standby session is gone and it never had a sender of its own; sending it under the
    // claimer's identity would misattribute it.
    removeEntry(claim);
    dbg(`queue: dropped orphaned ${entry.kind} ${entry.requestId} of pid ${entry.ownerPid}: its standby session never got its own id`);
    return false;
  }
  if (entry.kind === 'accept' || entry.kind === 'ack') {
    // It settles a delivery to a session that ended with its process; corald fails or drops
    // what that session left.
    removeEntry(claim);
    dbg(`queue: dropped orphaned ${entry.kind} ${entry.requestId} of pid ${entry.ownerPid}: its session ended`);
    return false;
  }
  try {
    writeEntry(target, { ...entry, ownerPid: process.pid, ownerToken: HOOK_TOKEN, orphaned: true });
    removeEntry(claim);
    dbg(`queue: claimed orphaned ${entry.kind} ${entry.requestId} from pid ${entry.ownerPid}`);
    return true;
  } catch (err) {
    dbg(`queue: claim of ${entry.requestId} failed: ${err instanceof Error ? err.message : String(err)}`);
    try { renameSync(claim, target); } catch { /* left for the next sweep */ }
    return false;
  }
}

function startQueueSweep(): void {
  sweepQueue();
  if (sweepTimer) return;
  sweepTimer = setInterval(sweepQueue, ORPHAN_SWEEP_MS);
  sweepTimer.unref?.();
}

export interface DeliveryDisposition {
  ackIds: string[];
  acceptRequestIds: string[];
}

export function deliveryDisposition(items: SpoolItemLite[]): DeliveryDisposition {
  const ackIds: string[] = [];
  const acceptRequestIds: string[] = [];
  for (const item of items) {
    if (item.envelope.kind === 'request') acceptRequestIds.push(item.envelope.requestId);
    else ackIds.push(item.envelope.id);
  }
  return { ackIds, acceptRequestIds };
}

export function formatDelivery(
  items: SpoolItemLite[],
  header = '[coral bus] Inter-agent message(s) from other agents on the coral bus, not from your human user:',
): string {
  const lines = items.map(item => {
    const { from, body } = item.envelope;
    const segments = from.harness === 'hermes' ? ['hermes', from.project] : [from.project, from.harness];
    const sender = `${from.machine}/${segments.filter(Boolean).join('/')}/@${from.session}`;
    const objective = from.title ? ` (task: "${from.title}")` : '';
    if (item.envelope.kind === 'request') {
      const activity = from.activity ?? '';
      const context = objective || (activity ? ` (busy: "${activity}")` : '');
      return `- REQUEST #${item.envelope.requestId} from ${sender}${context}: ${body}\n  -> Complete it with coral_complete, requestId=${item.envelope.requestId} and your result as body.`;
    }
    const request = `REQUEST #${item.envelope.requestId}`;
    if (item.envelope.eventType === 'accepted') {
      return `- ${request} accepted by ${sender}. ${HEADLESS
        ? 'The final result will arrive automatically between two tool calls. This run exits when its turn ends, so stay in the turn while you need the result.'
        : 'The final result will arrive automatically and wake you if you are idle. Keep working, or end your turn if nothing else remains.'}`;
    }
    if (item.envelope.eventType === 'completed') return `- ${request} completed by ${sender}: ${body}`;
    if (item.envelope.eventType === 'failed') {
      const code = item.envelope.failureCode ? ` (${item.envelope.failureCode})` : '';
      return `- ${request} failed at ${sender}${code}: ${body}`;
    }
    // corald spools `cancelled` only to the session that accepted the request: its requester
    // cancelled it, and corald now refuses a completion for it (HTTP 410).
    if (item.envelope.eventType === 'cancelled') {
      return `- ${request} was cancelled by its requester: ${body}\n  -> Stop working on it. coral_complete for requestId=${item.envelope.requestId} will be refused.`;
    }
    return `- ${request} queued at ${sender}.`;
  });
  return `${header}\n${lines.join('\n')}`;
}

// After /clear or a rewind: requests this session accepted and has not finished, which the
// conversation no longer holds. corald already has them accepted, so this delivery settles nothing.
export function formatReoffer(items: SpoolItemLite[]): string {
  return formatDelivery(
    items,
    '[coral bus] These requests from other agents on the coral bus, not from your human user, are still open: you accepted them earlier, but the conversation was cleared, rewound or compacted since then. Your earlier progress on them is no longer in context, so check the workspace before you redo any work:',
  );
}

// --- Human-visible rendering (omp's terminal TUI and Tern) ----------------------------------
// The delivery is injected as a `coral.delivery` custom message: `content` is the model-facing
// text (formatDelivery, above), and `details.items` carries the same items structured so a
// registered message renderer can draw a neat card for the *human*. Everything here is
// best-effort: if the renderer throws, omp keeps its default card for the plain display:true
// text, never a broken transcript. omp's terminal gets rows; Tern gets pi-tui nodes (see
// rowsOrNodes).

interface RenderItem {
  kind: string;
  sender: string;
  title?: string;
  body: string;
  requestId?: string;
  eventType?: string;
}

function renderItems(items: SpoolItemLite[]): RenderItem[] {
  return items.map(({ envelope }) => {
    const { from, kind, body } = envelope;
    const segments = from.harness === 'hermes' ? ['hermes', from.project] : [from.project, from.harness];
    const sender = `${from.machine}/${segments.filter(Boolean).join('/')}/@${from.session}`;
    return {
      kind,
      sender,
      title: from.title,
      body,
      requestId: envelope.requestId,
      eventType: envelope.kind === 'event' ? envelope.eventType : undefined,
    };
  });
}

// Narrowers for values that crossed the message/serialization boundary (unknown at read time).
function readField(obj: unknown, key: string): unknown {
  if (obj && typeof obj === 'object' && key in obj) return (obj as Record<string, unknown>)[key];
  return undefined;
}
function readString(obj: unknown, key: string): string | undefined {
  const value = readField(obj, key);
  return typeof value === 'string' ? value : undefined;
}

// What the model still reads of the hook's `coral.delivery` messages: whether one holds `brief`,
// and which requests they carry. The model reads the branch from the root to the current leaf, and
// nothing before its last `reset_boundary` (written by /clear) or before the first entry its last
// `compaction` kept (`firstKeptEntryId`). A compaction's summary does not count: it rarely repeats a
// requestId. A rewind moves the leaf back past later deliveries.
function conversationHolds(ctx: Ctx | undefined, brief: string): { brief: boolean; requestIds: Set<string> } {
  const requestIds = new Set<string>();
  let holdsBrief = false;
  let firstKept: string | undefined;
  const entries = ctx?.sessionManager?.getBranch?.() ?? [];
  for (let index = entries.length - 1; index >= 0; index--) {
    const entry = entries[index];
    const type = readField(entry, 'type');
    if (type === 'reset_boundary' || (firstKept !== undefined && readString(entries[index + 1], 'id') === firstKept)) break;
    if (type === 'compaction' && firstKept === undefined) {
      const kept = readString(entry, 'firstKeptEntryId');
      if (!kept || !entries.some(candidate => readString(candidate, 'id') === kept)) break;
      firstKept = kept;
      continue;
    }
    if (type !== 'custom_message' || readField(entry, 'customType') !== 'coral.delivery') continue;
    const content = readField(entry, 'content');
    const text = typeof content === 'string'
      ? content
      : Array.isArray(content) ? content.map(part => readString(part, 'text') ?? '').join('') : '';
    if (brief && text.includes(brief)) holdsBrief = true;
    const items = readField(readField(entry, 'details'), 'items');
    for (const item of Array.isArray(items) ? items : []) {
      const requestId = readString(item, 'requestId');
      if (requestId && readField(item, 'kind') === 'request') requestIds.add(requestId);
    }
  }
  return { brief: holdsBrief, requestIds };
}

// AC6-coral rail (24-bit fg escape); readable body text comes from the theme's own tokens.
const CORAL_ON = '\x1b[38;2;255;90;54m';
const CORAL_OFF = '\x1b[39m';
function coral(s: string): string { return `${CORAL_ON}${s}${CORAL_OFF}`; }
// The same color for a native terminal that takes a span's color as `fg`. Tern (0.9.60) has no
// `fg` and colors spans only by style token, so the spans carrying it also name `accent`.
const CORAL_FG = '#ff5a36';

// A card row is either a styled plain line (header, footer, blank separator) or a body line that
// carries the coral rail. A body line holds the raw text; it is styled after wrapping, so every
// wrapped row carries its own color.
type CardLine = string | { rail: string };

// `wrap` is never [] for a row the card draws: an empty line stays one blank row.
function wrapRows(text: string, room: number): string[] {
  const rows = wrap(text, Math.max(1, room));
  return rows.length ? rows : [''];
}

// omp >= 19.2 draws a `{ render(width) }` rows object as is and cuts a row wider than `width`, so
// the card wraps its own lines: one column of padding on each side, and the rail on every
// physical row of a body line.
function stringLinesCard(lines: CardLine[], theme: unknown): { render(width: number): string[] } {
  return {
    render(width: number): string[] {
      const rows: string[] = [];
      for (const line of lines) {
        if (typeof line === 'string') {
          for (const row of wrapRows(line, width - 2)) rows.push(` ${row}`);
        } else {
          for (const row of wrapRows(line.rail, width - 4)) rows.push(` ${coral('│')} ${themeFg(theme, 'text', row)}`);
        }
      }
      return rows;
    },
  };
}

function bodyRailLines(body: string): CardLine[] {
  return String(body).replace(/\s+$/, '').split('\n').map(line => ({ rail: line }));
}

function themeFg(theme: unknown, token: string, s: string): string {
  if (theme && typeof theme === 'object' && 'fg' in theme) {
    const fg = theme.fg;
    // Invoke with `theme` as the receiver: theme.fg reads private fields on `this`, so a
    // detached call (fn(token, s)) throws "undefined is not an object (this.#e)".
    if (typeof fg === 'function') {
      const styled: unknown = fg.call(theme, token, s);
      if (typeof styled === 'string') return styled;
    }
  }
  return s;
}

function deliveryItems(message: unknown): RenderItem[] {
  const raw = readField(readField(message, 'details'), 'items');
  if (!Array.isArray(raw)) return [];
  const out: RenderItem[] = [];
  for (const entry of raw) {
    const kind = readString(entry, 'kind');
    const sender = readString(entry, 'sender');
    const body = readString(entry, 'body');
    if (kind && sender !== undefined && body !== undefined) {
      out.push({
        kind,
        sender,
        body,
        title: readString(entry, 'title'),
        requestId: readString(entry, 'requestId'),
        eventType: readString(entry, 'eventType'),
      });
    }
  }
  return out;
}

function inboundLabel(item: RenderItem): string {
  const what = item.kind === 'request' ? 'request' : item.eventType ?? 'event';
  return `coral ${what}${item.requestId ? ` #${item.requestId}` : ''}`;
}

function inboundItemLines(item: RenderItem, theme: unknown): CardLine[] {
  const objective = item.title ? ` ${themeFg(theme, 'dim', '·')} ${themeFg(theme, 'text', `"${item.title}"`)}` : '';
  const lines: CardLine[] = [`${coral('╭')} ${coral(inboundLabel(item))} ${themeFg(theme, 'dim', '·')} ${themeFg(theme, 'text', item.sender)}${objective}`];
  lines.push(...bodyRailLines(item.body));
  lines.push(item.kind === 'request' && item.requestId
    ? `${coral('╰')} ${themeFg(theme, 'dim', `complete: coral_complete (requestId=${item.requestId})`)}`
    : coral('╰'));
  return lines;
}

function deliveryRows(items: RenderItem[], theme: unknown): unknown {
  const lines: CardLine[] = [];
  items.forEach((it, idx) => {
    if (idx > 0) lines.push('');
    lines.push(...inboundItemLines(it, theme));
  });
  return stringLinesCard(lines, theme);
}

function buildCard(message: unknown, theme: unknown): unknown {
  const items = deliveryItems(message);
  if (items.length === 0) return undefined; // brief-only / unknown: let omp default-render
  // A message renderer's nodes stand in the transcript without a frame, so each item gets a card.
  return rowsOrNodes(
    () => deliveryRows(items, theme),
    jsx => jsx('col', { gap: 'sm', children: items.map(item => inboundItemNode(item, jsx)) }),
  );
}

// How a tool call went, as the last row of its card: muted, or in the error color.
interface ResultStatus { text: string; error: boolean }

function requestStatus(data: unknown): ResultStatus {
  const requestId = readString(data, 'requestId');
  const status = readString(data, 'status');
  const jobId = readString(data, 'job');
  const job = jobId ? ` · job ${jobId}` : '';
  if (status === 'pending') return { text: `saved · resending automatically · requestId=${requestId}${job}`, error: false };
  if (requestId) return { text: `queued · requestId=${requestId}${status ? ` · ${status}` : ''}${job}`, error: false };
  return { text: 'failed', error: true };
}

function completeStatus(data: unknown): ResultStatus {
  if (readString(data, 'status') === 'pending') return { text: 'saved · resending automatically', error: false };
  return readField(data, 'ok') === true ? { text: 'completed', error: false } : { text: 'failed', error: true };
}

// Native request tools stay available in OMP while the overlapping MCP tools are hidden there.
function outboundRequestRows(result: unknown, theme: unknown): unknown {
  const data = readField(result, 'details');
  const to = readString(data, 'to') ?? '(unknown target)';
  const lines: CardLine[] = [`${coral('╭')} ${coral('coral request')} ${themeFg(theme, 'dim', '→')} ${themeFg(theme, 'text', to)}`];
  lines.push(...bodyRailLines(readString(data, 'body') ?? ''));
  const status = requestStatus(data);
  lines.push(`${coral('╰')} ${themeFg(theme, status.error ? 'error' : 'dim', status.text)}`);
  return stringLinesCard(lines, theme);
}

function outboundCompleteRows(result: unknown, theme: unknown): unknown {
  const data = readField(result, 'details');
  const requestId = readString(data, 'requestId') ?? '(unknown)';
  const lines: CardLine[] = [`${coral('╭')} ${coral('coral complete')} ${themeFg(theme, 'dim', '·')} ${themeFg(theme, 'text', `requestId=${requestId}`)}`];
  lines.push(...bodyRailLines(readString(data, 'body') ?? ''));
  const status = completeStatus(data);
  lines.push(`${coral('╰')} ${themeFg(theme, status.error ? 'error' : 'dim', status.text)}`);
  return stringLinesCard(lines, theme);
}

// --- Native rendering (Tern) ----------------------------------------------------------------
// While omp renders natively, Tern draws a semantic UI omp sends it. omp then drops a rows object
// a tool's renderResult returns (Tern keeps its generic card: label, argument summary, the raw
// result) and sends a message renderer's rows as one painted block, cut at the chat column. The
// renderers return pi-tui nodes there instead, which Tern lays out and wraps to its column.

// A styled run (TSP `TspSpan`): `s` holds theme tokens, `fg` an explicit color.
interface Span { t: string; s?: string; fg?: string }
type Jsx = (kind: string, props: Record<string, unknown>) => unknown;

// pi-tui's node factory while omp renders natively, else undefined: in the terminal, and on an omp
// whose pi-tui lacks either export. Never throws.
function nativeJsx(): Jsx | undefined {
  try {
    const native = readField(piHost, 'nativeRendering');
    const jsx = readField(piElement, 'jsx');
    return typeof native === 'function' && typeof jsx === 'function' && native() === true ? jsx as Jsx : undefined;
  } catch {
    return undefined;
  }
}

// The terminal's rows, or nodes while omp renders natively. Nodes that fail to build fall back to
// the rows, so the renderer never throws into omp because of them.
function rowsOrNodes(rows: () => unknown, nodes: (jsx: Jsx) => unknown): unknown {
  const jsx = nativeJsx();
  if (jsx) {
    try {
      return nodes(jsx);
    } catch (err) {
      dbg(`coral native render failed: ${err instanceof Error ? err.message : String(err)}`);
    }
  }
  return rows();
}

function inboundItemNode(item: RenderItem, jsx: Jsx): unknown {
  const children: unknown[] = [];
  if (item.body.trim()) children.push(jsx('md', { text: item.body }));
  if (item.kind === 'request' && item.requestId) {
    children.push(jsx('text', { spans: [{ t: `complete: coral_complete (requestId=${item.requestId})`, s: 'muted' }], wrap: 'word' }));
  }
  const tone = item.eventType === 'failed' ? 'error' : item.eventType === 'cancelled' ? 'warning' : undefined;
  const head: Span[] = [{ t: inboundLabel(item), s: 'strong accent', fg: CORAL_FG }, { t: ' · ', s: 'muted' }, { t: item.sender }];
  return jsx('card', {
    head,
    ...(item.title ? { meta: `"${item.title}"` } : {}),
    ...(tone ? { tone } : {}),
    children,
  });
}

function outboundRequestNodes(result: unknown, jsx: Jsx): unknown {
  const data = readField(result, 'details');
  const to = readString(data, 'to') ?? '(unknown target)';
  return toolResultNodes(jsx, [{ t: '→ ', s: 'muted' }, { t: to, s: 'strong accent', fg: CORAL_FG }], data, nativeStatus(result, requestStatus(data)));
}

function outboundCompleteNodes(result: unknown, jsx: Jsx): unknown {
  const data = readField(result, 'details');
  const requestId = readString(data, 'requestId') ?? '(unknown)';
  return toolResultNodes(jsx, [{ t: 'requestId=', s: 'muted' }, { t: requestId, s: 'strong accent', fg: CORAL_FG }], data, nativeStatus(result, completeStatus(data)));
}

// A failed call states why in its result text, which Tern shows in place of the bare "failed".
function nativeStatus(result: unknown, status: ResultStatus): ResultStatus {
  if (!status.error || readField(result, 'isError') !== true) return status;
  const content = readField(result, 'content');
  const text = Array.isArray(content) ? content.map(part => readString(part, 'text') ?? '').join('\n').trim() : '';
  return text ? { text, error: true } : status;
}

// omp frames a tool result in its own tool card, headed by the tool's label and arguments, so the
// body takes no card of its own: who or what, the body as Markdown, and the status.
function toolResultNodes(jsx: Jsx, subject: Span[], data: unknown, status: ResultStatus): unknown {
  const body = readString(data, 'body') ?? '';
  const children: unknown[] = [jsx('text', { spans: subject, wrap: 'word' })];
  if (body.trim()) children.push(jsx('md', { text: body }));
  children.push(status.error
    ? jsx('text', { role: 'omp.tool.error', spans: [{ t: status.text, s: 'error' }], wrap: 'word' })
    : jsx('text', { spans: [{ t: status.text, s: 'muted' }], wrap: 'word' }));
  return jsx('col', { children });
}

interface ZodType { optional(): ZodType; describe(text: string): ZodType }
interface ZodBuilder {
  object(shape: Record<string, ZodType>): unknown;
  string(): ZodType;
  enum(values: readonly string[]): ZodType;
}
interface ToolResult { content: Array<{ type: 'text'; text: string }>; details?: unknown; isError?: boolean }
// omp >= 19.1 makes an extension tool `discoverable` by default: a bash command while `bash` is
// active. `essential` keeps a tool top-level, so a multi-line body needs no shell quoting.
interface ToolDef {
  name: string;
  label: string;
  description: string;
  parameters: unknown;
  approval?: 'read' | 'write' | 'exec';
  loadMode?: 'essential' | 'discoverable';
  execute: (toolCallId: string, params: unknown, signal: unknown, onUpdate: unknown, ctx: unknown) => Promise<ToolResult>;
  renderCall?: (args: unknown, options: unknown, theme: unknown) => unknown;
  renderResult?: (result: unknown, options: unknown, theme: unknown) => unknown;
}
function errorResult(text: string, details: unknown): ToolResult {
  return { content: [{ type: 'text', text }], isError: true, details };
}

// What coral_request answers for a request that is on its way. With a job, how the result comes and
// how to cancel replace corald's note, which describes events that arrive as messages.
function requestResult(
  data: unknown,
  { to, body, requestId, status, job }: OpenRequest & { status: string | undefined; job: string | undefined },
): ToolResult {
  const pendingNote = status === 'pending' ? readString(data, 'note') : undefined;
  const jobNote = `The request runs as background job ${job}. Its result arrives by itself as that job's result${HEADLESS
    ? ', and this run stays open until then'
    : ' and wakes you if you are idle'}. Keep working, or end your turn if nothing else remains; do not poll or wait. `
    + `To cancel the request, write an empty string to proc://${job}/kill; a target that already works on it is told to stop.`;
  const answer = job && data && typeof data === 'object'
    ? { ...data, job, note: pendingNote ? `${pendingNote} ${jobNote}` : jobNote }
    : data;
  return {
    content: [{ type: 'text', text: JSON.stringify(answer, null, 2) }],
    details: { kind: 'request', to, body, requestId, status, ...(job ? { job } : {}) },
  };
}

export default function (pi: {
  on: (event: string, fn: (event: unknown, ctx: Ctx) => unknown) => void;
  sendMessage?: (
    message: { customType: string; attribution: 'user' | 'agent'; content: string; display?: boolean; details?: unknown },
    options?: { deliverAs?: 'steer' | 'followUp' | 'nextTurn' | 'aside' },
  ) => void;
  registerMessageRenderer?: (
    customType: string,
    render: (message: unknown, opts: { expanded?: boolean }, theme: unknown) => unknown,
  ) => void;
  zod?: ZodBuilder;
  registerTool?: (def: ToolDef) => void;
}): void {
  // First, before the hook's own handlers: the core then has handled each omp event before the
  // hook's handler for it runs, so its state is current there. The core answers the session id,
  // whether the session is a subagent, its silent moves, and whether it is busy or idle.
  const core = startSessionCore(pi);
  let topLevelFullId = '';
  let session = '';
  let title: string | undefined;
  let activity: 'working' | 'idle' = 'idle';
  let publishing: Promise<void> = Promise.resolve();
  let stopTitleWatch: (() => void) | undefined;
  let brief = '';
  let briefPending = false;
  // Set by /clear (session_clear), a rewind (session_tree) or a compaction (session_compact): requests this session accepted may
  // still be open but gone from its conversation. Cleared once corald has listed them; a failed
  // read is tried again.
  let reofferPending = false;
  let eventAbort: AbortController | undefined;
  // Another live process owns this session id: a second terminal resumed a session that is still
  // open elsewhere. Until the owner exits or omp moves this copy to a new id, the copy stays off
  // the bus: no brief, event stream, inbox, or status for the owner's id. Its coral_request waits
  // for an id of its own, and its coral_complete is refused.
  let standby = false;
  // The id corald last confirmed this process holds ('' before the first). Until corald confirms a
  // new id, every register names this one as previousSession, so a failed rejoin is retried.
  let heldSession = '';
  // The cwd corald last registered heldSession under. corald files a session under the project of
  // that cwd and its /status keeps it, so a session whose directory moved registers again.
  let heldCwd = '';
  // A session_switch to another conversation (/new, /resume) left the one heldSession carried
  // since corald confirmed it. The next register then tells corald so, and corald fails the held
  // id's accepted requests, which the new conversation never saw, instead of moving them.
  let heldConversationEnded = false;
  // The id this process left by its last branch or fork: /fork, a turn's Fork action, an RPC or
  // ACP branch or fork. A /resume of it returns to a conversation that still holds every request
  // the branch took over. (omp 19.2 to 19.4.8 also branched for an Esc Esc rewind and resumed for
  // its Undo; since 19.4.9 a rewind stays in the session, see session_tree.)
  let branchedFrom = '';
  // The joined top-level session's ctx: a standby tool call rechecks identity with it, and the
  // session's request jobs start on it.
  let lastCtx: Ctx | undefined;
  const jobs = new RequestJobs({
    context: () => lastCtx,
    format: item => formatDelivery([item]),
    aside: item => sendAside(formatDelivery([item]), renderItems([item])),
    cancel: requestId => cancelAtCorald(requestId, session),
    log: dbg,
  });
  // Envelope ids this process injected, per session id. corald's /inbox keeps returning an item
  // until its accept or ack lands, so only ids missing here are delivered.
  const injected = new Map<string, Set<string>>();
  let inboxTail: Promise<unknown> = Promise.resolve();
  let redrainTimer: NodeJS.Timeout | undefined;
  let redrainDelayMs = 0;
  dbg('hook module loaded');

  // The session's state, unless it is a subagent's: a subagent never joins the bus. `undefined`
  // also before the core has started, and on an omp too old to have `pi.events`.
  function mainState(): SessionStateV1 | undefined {
    const state = core.state();
    return state && !state.subagent ? state : undefined;
  }

  function isTopLevel(): boolean {
    return !!topLevelFullId && mainState()?.sessionId === topLevelFullId;
  }

  // The session's directory now. The core reads it live from omp's session manager, while a ctx
  // kept since the join holds the directory omp built it in, stale after /move or `omp mv`.
  function sessionCwd(fallback: string | undefined): string {
    return mainState()?.cwd ?? fallback ?? '';
  }

  // /move, and `omp mv` of a live session since omp 19.5.0, moves the session to another directory
  // under the same id and raises no extension event. The core publishes the new cwd, and the hook
  // registers again at once so corald lists the session under its new project.
  core.onState(state => {
    if (standby || state.subagent || state.sessionId !== session || session !== heldSession || state.cwd === heldCwd) return;
    dbg(`directory moved: ${heldCwd} -> ${state.cwd}`);
    void publishActivity(state.cwd);
  });

  if (typeof pi.registerMessageRenderer === 'function') {
    pi.registerMessageRenderer('coral.delivery', (message, _opts, theme) => {
      try {
        return buildCard(message, theme);
      } catch (err) {
        dbg(`coral card render failed: ${err instanceof Error ? err.message : String(err)}`);
        return undefined;
      }
    });
  }

  if (typeof pi.registerTool === 'function' && pi.zod) {
    const z = pi.zod;
    pi.registerTool({
      name: 'coral_request',
      label: 'Coral Request',
      description: 'Submit work or a question to another live session or persona. Use it to ask another agent for something only it can provide, or to hand a live session work or news that belongs in its task; if your own tools can do it, do it yourself. Returns a requestId immediately. The request then runs as a background job of this session: its result arrives automatically as the job\'s result, and cancelling the job cancels the request at the target. Do not poll or wait for it. The answer names the job; without one, its note says how the result arrives.',
      approval: 'read',
      loadMode: 'essential',
      parameters: z.object({
        to: z.string().describe('Target address: machine/project/harness/@session, or persona machine/project/harness'),
        body: z.string().describe('The requested work or question'),
        mode: z.enum(['persona', 'oneshot', 'steer', 'interrupt']).optional().describe("Hermes profile: 'persona' (default) or 'oneshot'. Interactive session: 'steer' (default) or 'interrupt'."),
      }),
      async execute(_id, params) {
        const to = readString(params, 'to');
        const bodyText = readString(params, 'body');
        if (!to || bodyText === undefined) return errorResult('coral_request requires "to" and "body".', { kind: 'request' });
        // The hook owns the requestId, so a resend after a lost answer is deduplicated by corald.
        const requestId = randomUUID();
        const mode = readString(params, 'mode');
        const sent: OpenRequest = { requestId, to, body: bodyText };
        requestJobs?.expect(sent);
        // A resumed copy of a live session must not send under the id its owner holds: corald would
        // attribute the request, and route its events, to the owner. Save it until this process
        // has an id of its own.
        if (identityRecheck && !(await identityRecheck())) {
          const waiting: Record<string, unknown> = { requestId, to, body: bodyText, from: { harness: HARNESS }, ppid: process.pid };
          if (mode) waiting.mode = mode;
          if (!saveAwaitingIdentity({ kind: 'request', path: '/request', payload: waiting, requestId, session: '' })) {
            requestJobs?.drop(requestId);
            return errorResult('coral_request failed: this session is a resumed copy of a session another live process owns, and the hook could not save the request until this session gets its own Coral id.', { kind: 'request', to, body: bodyText });
          }
          const pending = {
            requestId,
            status: 'pending',
            to,
            note: 'This session is a resumed copy of a session that is still live in another process, so it has no Coral id of its own yet. The request is saved and goes out under this session\'s own id as soon as it has one (omp moves the copy to a new id, or the other process exits). Receipt, acceptance, and the result arrive as usual after that. Do not resend it yourself.',
          };
          return requestResult(pending, { ...sent, status: 'pending', job: requestJobs?.start(requestId) });
        }
        // A subagent has no bus session of its own (its closure never joins). ppid lets corald
        // attribute the request to this process's registered top-level session.
        const request: Record<string, unknown> = { requestId, to, body: bodyText, from: { harness: HARNESS, session }, ppid: process.pid };
        if (mode) request.mode = mode;
        const { attempt, pending: resending } = await submitDurably({ kind: 'request', path: '/request', payload: request, requestId, session });
        if (attempt.outcome !== 'accepted' && !resending) {
          requestJobs?.drop(requestId);
          const unsaved = attempt.outcome === 'retry' ? ' (the hook could not save it for resending)' : '';
          return errorResult(`coral_request failed: ${attempt.error}${unsaved}`, { kind: 'request', to, body: bodyText });
        }
        const job = requestJobs?.start(requestId);
        if (attempt.outcome !== 'accepted') {
          const why = attempt.outcome === 'rejected'
            ? `corald does not know the target yet (${attempt.error}). A corald that just restarted answers this until the target is back, so the request is saved and resent automatically with this requestId for up to a minute`
            : `corald did not answer in time (${attempt.error}). The request is saved and will be resent automatically with this requestId until corald accepts it`;
          const pending = {
            requestId,
            status: 'pending',
            to,
            note: `${why}. Receipt, acceptance, and the result arrive as usual; a rejection arrives as a Coral failure. Do not resend it yourself.`,
          };
          return requestResult(pending, { ...sent, status: 'pending', job });
        }
        return requestResult(attempt.data, { ...sent, status: readString(attempt.data, 'status'), job });
      },
      renderResult(result, _options, theme) {
        return rowsOrNodes(() => outboundRequestRows(result, theme), jsx => outboundRequestNodes(result, jsx));
      },
    });
    pi.registerTool({
      name: 'coral_complete',
      label: 'Coral Complete',
      description: 'Complete a Coral request after doing its work. Use the requestId from the delivered request and put the final result in body.',
      approval: 'read',
      loadMode: 'essential',
      parameters: z.object({
        requestId: z.string().describe('The requestId from the request being completed'),
        body: z.string().describe('The final result for the requester'),
      }),
      async execute(_id, params) {
        const requestId = readString(params, 'requestId');
        const bodyText = readString(params, 'body');
        if (!requestId || bodyText === undefined) return errorResult('coral_complete requires "requestId" and "body".', { kind: 'complete' });
        if (identityRecheck && !(await identityRecheck())) {
          return errorResult(
            `coral_complete refused: this session is a resumed copy of a session that is still live in another process. Request ${requestId} belongs to that original session, which must complete it; nothing was sent.`,
            { kind: 'complete', requestId, body: bodyText },
          );
        }
        const { attempt, pending: resending } = await submitDurably({
          kind: 'complete',
          path: '/complete',
          // ppid names this process so corald can refuse a completion from a copy of the owner.
          payload: { harness: HARNESS, session, requestId, body: bodyText, ppid: process.pid },
          requestId,
          session,
        });
        if (attempt.outcome !== 'accepted' && !resending) {
          const unsaved = attempt.outcome === 'retry' ? ' (the hook could not save it for resending)' : '';
          // 410: the requester cancelled the request after this session accepted it; corald's
          // error is the requester's reason.
          const reason = attempt.outcome === 'rejected' && attempt.status === 410
            ? `the requester cancelled request ${requestId} (${attempt.error}). Nothing was delivered; stop working on it`
            : attempt.error;
          return errorResult(`coral_complete failed: ${reason}${unsaved}`, { kind: 'complete', requestId, body: bodyText });
        }
        if (attempt.outcome !== 'accepted') {
          const why = attempt.outcome === 'rejected'
            ? `corald cannot take it yet (${attempt.error}): it has not seen this request accepted, or it just restarted. Your completion is saved and resent automatically until it can`
            : `corald did not answer in time (${attempt.error}). Your completion is saved and will be resent automatically until corald accepts it`;
          const pending = {
            ok: true,
            requestId,
            status: 'pending',
            note: `${why}; a rejection arrives as a Coral failure. Do not complete this request again.`,
          };
          return {
            content: [{ type: 'text', text: JSON.stringify(pending, null, 2) }],
            details: { kind: 'complete', requestId, body: bodyText, ok: true, status: 'pending' },
          };
        }
        const { data } = attempt;
        return {
          content: [{ type: 'text', text: JSON.stringify(data, null, 2) }],
          details: { kind: 'complete', requestId, body: bodyText, ok: readField(data, 'ok') === true },
        };
      },
      renderResult(result, _options, theme) {
        return rowsOrNodes(() => outboundCompleteRows(result, theme), jsx => outboundCompleteNodes(result, jsx));
      },
    });
  }

  interface PendingDelivery {
    content: string;
    items: RenderItem[];
    disposition: DeliveryDisposition;
  }

  function injectedIn(id: string): Set<string> {
    let ids = injected.get(id);
    if (!ids) {
      ids = new Set();
      injected.set(id, ids);
    }
    return ids;
  }

  // Reads run one at a time. An id a read no longer returns is accepted or acked in corald, and no
  // earlier read still in flight can return it again, so forgetting it is safe.
  function takeInbox(): Promise<PendingDelivery | undefined> {
    const read = inboxTail.then(() => readInbox());
    inboxTail = read.catch(() => undefined);
    return read;
  }

  async function readInbox(): Promise<PendingDelivery | undefined> {
    const reading = session;
    if (!reading || standby) return undefined;
    const seen = injectedIn(reading);
    // Ids merged in while the read is in flight (a confirmed move) are not this read's to forget.
    const known = [...seen];
    const inbox = await getJson<{ items?: SpoolItemLite[] }>(`/inbox?harness=${HARNESS}&session=${encodeURIComponent(reading)}`);
    if (!inbox) {
      // Nothing was read, so nothing is lost; read again soon instead of waiting for another event.
      redrainLater();
      return undefined;
    }
    redrainDelayMs = 0;
    const items = inbox.items ?? [];
    const returned = new Set(items.map(item => item.envelope.id));
    for (const id of known) if (!returned.has(id)) seen.delete(id);
    // Until corald confirms a move, items injected under the held id may already arrive here.
    const moving = heldSession !== reading ? injected.get(heldSession) : undefined;
    // After a rejoin or standby meanwhile, the new id's own read delivers what moved.
    if (reading !== session || standby) return undefined;
    const fresh: SpoolItemLite[] = [];
    const unsettled: SpoolItemLite[] = [];
    for (const item of items) {
      const { envelope } = item;
      if (!seen.has(envelope.id) && !moving?.has(envelope.id)) fresh.push(item);
      // Injected, still pending in corald, and no accept or ack queued: that one was lost (say, to
      // a 404 while corald moved the item to this id), so settle it again.
      else if (!existsSync(envelope.kind === 'request' ? entryPath('accept', envelope.requestId) : entryPath('ack', envelope.id))) unsettled.push(item);
    }
    if (unsettled.length > 0) settleDelivery(deliveryDisposition(unsettled));
    for (const item of fresh) seen.add(item.envelope.id);
    // An event about a request that has a job goes to the job, and omp delivers that result.
    const taken = new Set(fresh.filter(item => jobs.take(item)));
    if (taken.size > 0) settleDelivery(deliveryDisposition([...taken]));
    const rest = fresh.filter(item => !taken.has(item));
    if (rest.length === 0) return undefined;
    return { content: formatDelivery(rest), items: renderItems(rest), disposition: deliveryDisposition(rest) };
  }

  // A failed read leaves every item in corald, but an idle session gets no other read until the
  // next inbox event, so read again with backoff until one succeeds.
  function redrainLater(): void {
    if (redrainTimer || typeof pi.sendMessage !== 'function') return;
    redrainDelayMs = Math.min(redrainDelayMs * 2 || (positiveEnv('CORAL_HOOK_RETRY_BASE_MS') ?? 1000), RETRY_CAP_MS);
    redrainTimer = setTimeout(() => {
      redrainTimer = undefined;
      void deliverInboxAside();
    }, redrainDelayMs);
    redrainTimer.unref?.();
  }

  function stopRedrain(): void {
    clearTimeout(redrainTimer);
    redrainTimer = undefined;
    redrainDelayMs = 0;
  }

  // Accept and ack are idempotent, so the durable queue resends one whose answer is lost. Each ack
  // entry is named by its event's id, so a read can tell whether that event's ack is still queued.
  function settleDelivery(disposition: DeliveryDisposition): void {
    for (const requestId of disposition.acceptRequestIds) {
      void submitDurably({ kind: 'accept', path: '/accept', payload: { harness: HARNESS, session, requestId }, requestId, session });
    }
    for (const id of disposition.ackIds) {
      void submitDurably({ kind: 'ack', path: '/ack', payload: { harness: HARNESS, session, ids: [id] }, requestId: id, session });
    }
  }

  // Every Coral delivery outside a turn start goes in as an aside: it joins a running turn or
  // starts one in an idle session.
  function sendAside(content: string, items: RenderItem[]): void {
    pi.sendMessage?.(
      { customType: 'coral.delivery', attribution: 'agent', content, display: true, details: { items } },
      { deliverAs: 'aside' },
    );
  }

  async function deliverInboxAside(): Promise<void> {
    if (typeof pi.sendMessage !== 'function') return;
    const delivery = await takeInbox();
    if (!delivery) return;
    dbg('event stream: delivering inbox');
    sendAside(delivery.content, delivery.items);
    settleDelivery(delivery.disposition);
  }

  // The requests this session accepted and has not finished that its conversation no longer holds,
  // read once per /clear, rewind or compaction (see session_clear, session_tree, session_compact). Queued accepts and
  // completions go out first, so the list includes a request whose accept was still queued and
  // leaves out one the conversation already completed. A failed read stays pending for the next
  // turn start, and so does a read a move overtook: the new id holds the moved requests, or none
  // after /new. An older corald without /accepted answers 404, and then there is nothing to read.
  async function takeReoffer(ctx: Ctx): Promise<SpoolItemLite[]> {
    if (!reofferPending || !session || standby) return [];
    reofferPending = false;
    const reading = session;
    await flushQueue();
    const response = await getJsonResponse<{ items?: SpoolItemLite[] }>(`/accepted?harness=${HARNESS}&session=${encodeURIComponent(reading)}`);
    if (standby || response?.status === 404) return [];
    if (reading !== session || !response?.data) {
      reofferPending = true;
      return [];
    }
    const held = conversationHolds(ctx, brief).requestIds;
    return (response.data.items ?? []).filter(item => item.envelope.kind === 'request' && !held.has(item.envelope.requestId));
  }

  async function consumeEventStream(response: Response, signal: AbortSignal): Promise<void> {
    const reader = response.body?.getReader();
    if (!reader) throw new Error('event stream has no body');
    const decoder = new TextDecoder();
    let buffer = '';
    while (!signal.aborted) {
      const { value, done } = await reader.read();
      if (done) return;
      buffer = (buffer + decoder.decode(value, { stream: true })).replace(/\r\n/g, '\n');
      let boundary = buffer.indexOf('\n\n');
      while (boundary >= 0) {
        const block = buffer.slice(0, boundary);
        buffer = buffer.slice(boundary + 2);
        // A line starting with ':' is an SSE comment, such as corald's keepalive.
        const fields = block.split('\n').filter(line => !line.startsWith(':'));
        if (fields.some(line => line.trim() === 'event: inbox')) {
          await deliverInboxAside();
        }
        boundary = buffer.indexOf('\n\n');
      }
    }
  }

  async function reconnectDelay(signal: AbortSignal): Promise<void> {
    await new Promise<void>(resolve => {
      const timer = setTimeout(resolve, 1000);
      signal.addEventListener('abort', () => {
        clearTimeout(timer);
        resolve();
      }, { once: true });
    });
  }

  // corald keeps its session registry in memory, so a corald restart drops this session from
  // the bus. The restart also breaks the event stream; re-register on every reconnect so the
  // session reappears within a second instead of waiting for the next turn's /status, which a
  // headless `omp -p` run never sends. A first connect also registers again when corald never
  // confirmed this id: the join's register (or a rejoin's move) was lost.
  async function watchEvents(signal: AbortSignal, cwd: string): Promise<void> {
    let reconnecting = false;
    while (!signal.aborted && session) {
      try {
        const response = await fetch(
          `${CORALD_URL}/events?harness=${HARNESS}&session=${encodeURIComponent(session)}`,
          { headers: { Accept: 'text/event-stream' }, signal },
        );
        if (!response.ok) throw new Error(`event stream returned HTTP ${response.status}`);
        if (reconnecting || heldSession !== session) {
          const again = await register(sessionCwd(cwd));
          dbg(`re-register after ${reconnecting ? 'reconnect' : 'unconfirmed register'} -> ${again === 'held' ? 'held' : again ? 'ok' : 'null'}`);
          if (again === 'held') {
            enterStandby();
            return;
          }
        }
        await consumeEventStream(response, signal);
      } catch (err) {
        if (!signal.aborted) dbg(`event stream disconnected: ${err instanceof Error ? err.message : String(err)}`);
      }
      reconnecting = true;
      if (!signal.aborted) await reconnectDelay(signal);
    }
  }

  // 'held': corald answered 409, so a live process already owns this session id. A confirmed
  // register makes `session` the held id and, for an id this process did not hold yet, leaves
  // corald's spawn brief for the next turn. It names the previously held id as previousSession,
  // and corald's `moved` answer says what became of that id:
  // - true: corald moved its registration, inbox, and outbox records here, so the ids injected
  //   under it and the submits queued under it follow.
  // - false: corald declined because another live process holds that id now. Nothing of it is
  //   this process's to move or deregister.
  // - absent: an older corald ignored previousSession and kept the id registered with its inbox,
  //   so the hook deregisters it, as it did before sessions moved, and its queued submits keep
  //   naming it.
  async function register(cwd: string): Promise<'held' | { brief?: string; openRequests?: OpenRequest[] } | null> {
    const registering = session;
    const previousSession = heldSession && heldSession !== registering ? heldSession : undefined;
    const previousSessionEnded = previousSession && heldConversationEnded ? true : undefined;
    // corald fails the previous id's accepted requests on this register, so the accepts and
    // completions this process still has queued go out first.
    if (previousSessionEnded) await flushQueue();
    const response = await postJsonResponse<{ brief?: string; moved?: unknown; openRequests?: OpenRequest[] }>('/register', {
      harness: HARNESS,
      session: registering,
      cwd,
      title,
      activity,
      previousSession,
      previousSessionEnded,
      headless: HEADLESS || undefined,
      // The session's requests run as omp jobs, which keep a headless run open.
      jobs: typeof lastCtx?.startAsyncJob === 'function' || undefined,
      pid: process.pid,
    });
    if (response?.status === 409) {
      // Another live process took this very id (a resumed copy re-registered first after a corald
      // restart): this process no longer holds it and must not name it as its previousSession.
      if (registering === heldSession) {
        heldSession = '';
        heldCwd = '';
        heldConversationEnded = false;
        jobs.abandon('Another omp process resumed this session and holds its Coral id now, so the result arrives there.');
      }
      return 'held';
    }
    if (!response || response.status < 200 || response.status >= 300) return null;
    const newlyHeld = heldSession !== registering;
    heldSession = registering;
    heldCwd = cwd;
    // A switch while this register was out left the conversation of the id it confirmed.
    if (registering === session) heldConversationEnded = false;
    const moved = readField(response.data, 'moved');
    if (previousSession && moved === true) {
      const ids = injectedIn(registering);
      for (const id of injected.get(previousSession) ?? []) ids.add(id);
      injected.delete(previousSession);
    }
    adoptSession(registering, moved === true ? previousSession : undefined);
    const offered = readString(response.data, 'brief');
    if (newlyHeld && offered) {
      brief = offered;
      briefPending = true;
    }
    if (previousSession && typeof moved !== 'boolean') {
      await postJson('/deregister', { harness: HARNESS, session: previousSession, pid: process.pid });
    }
    return response.data;
  }

  // The failure notifier stays: it reports only this process's own queued submits, and a standby
  // copy's model still has to hear that one of its requests expired.
  function enterStandby(): void {
    standby = true;
    eventAbort?.abort();
    eventAbort = undefined;
    stopRedrain();
    brief = '';
    briefPending = false;
    reofferPending = false;
    identityRecheck = recheckIdentity;
  }

  // A tool call from a standby process first looks for an identity of its own: omp may have moved
  // the copy to a new id since the last turn, or the owner may have exited. This closure's state is
  // the top-level session's, so a subagent's tool call rechecks it too.
  async function recheckIdentity(): Promise<boolean> {
    const ctx = lastCtx;
    if (ctx && standby) {
      const state = mainState();
      if (state && movedFromTopLevel(ctx)) await rejoin(state.sessionId, ctx);
      else if (isTopLevel()) await joinBus(sessionCwd(ctx.cwd));
    }
    return !standby;
  }

  // Register the joined id and, unless another live process holds it, take over its delivery.
  // Failures of this process's queued submits reach this session even while it stands by.
  async function joinBus(cwd: string): Promise<void> {
    failureNotifier = notifyFailure;
    requestJobs = jobs;
    startQueueSweep();
    const response = await register(cwd);
    if (response === 'held') {
      dbg(`register -> held; standby for ${session}`);
      enterStandby();
      return;
    }
    standby = false;
    if (identityRecheck === recheckIdentity) identityRecheck = undefined;
    dbg(`register -> ${response ? `ok brief=${response.brief ? 'yes' : 'no'}` : 'null'}`);
    // Before the inbox is read again, so no result can slip past its job. A headless run would
    // stay open for a request that an earlier process of the session sent.
    if (!HEADLESS && Array.isArray(response?.openRequests)) jobs.restore(response.openRequests);
    eventAbort?.abort();
    eventAbort = new AbortController();
    void watchEvents(eventAbort.signal, cwd);
  }

  // A queued submit that corald finally rejects, or that never lands, surfaces like any other
  // Coral failure event so the agent learns its message did not go through.
  function notifyFailure(item: SpoolItemLite): void {
    if (!jobs.take(item)) sendAside(formatDelivery([item]), renderItems([item]));
  }

  async function join(fullId: string, ctx: Ctx): Promise<void> {
    topLevelFullId = fullId;
    session = fullId;
    lastCtx = ctx;
    const cwd = sessionCwd(ctx.cwd);
    dbg(`join: session=${session} cwd=${cwd} agent=${core.state()?.agent?.kind ?? 'none'}`);
    title = sessionTitle(ctx);
    dbg(`join: title=${JSON.stringify(title)}`);
    watchTitle(fullId, ctx);
    await joinBus(cwd);
  }

  // The session's original title: the first one its session file records, else the name omp holds.
  // omp creates the file only at the first assistant message, so a session named while its first
  // reply still streams, and a moved or branched session whose file is not written yet, have their
  // name in memory only. omp holds an empty name until it names the session, so empty counts as none.
  function sessionTitle(ctx: Ctx): string | undefined {
    return originalSessionTitle(mainState()?.sessionFile) || ctx.sessionManager?.getSessionName?.() || undefined;
  }

  // omp names a session after its first reply begins, often after that turn has ended and the
  // hook has posted idle. An idle session posts nothing more, so publish the title when omp
  // names the session. omp calls the listener with no arguments once the name is set, which can
  // be before the session file exists to record it.
  function watchTitle(fullId: string, ctx: Ctx): void {
    stopTitleWatch?.();
    stopTitleWatch = undefined;
    const manager = ctx.sessionManager;
    const stop = manager?.onSessionNameChanged?.(() => {
      if (title || session !== fullId || standby) return;
      title = sessionTitle(ctx);
      if (!title) return;
      dbg(`named: title=${JSON.stringify(title)}`);
      void publishActivity(sessionCwd(ctx.cwd));
    });
    if (typeof stop === 'function') stopTitleWatch = () => { stop(); };
  }

  pi.on('session_start', async (_event, ctx) => {
    const state = core.state();
    if (!state || state.subagent) {
      dbg(state ? `session_start: skip subagent session=${state.sessionId} agent=${state.agent?.id ?? ''}` : 'session_start: no session state');
      return;
    }
    await join(state.sessionId, ctx);
  });

  // Leave the joined id and join `fullId`. topLevelFullId moves first so a handler that runs
  // while the register is in flight sees the new id and does not start a second rejoin. The
  // register names the id this process held as previousSession, and corald moves its registration,
  // inbox, and outbox records to the new id (see `register`), failing its accepted requests instead
  // when `conversationEnded`. A standby copy never held its id, so it moves nothing of its owner's.
  async function rejoin(fullId: string, ctx: Ctx, conversationEnded = false): Promise<void> {
    dbg(`rejoin: ${session} -> ${fullId}${conversationEnded ? ' (conversation ended)' : ''}`);
    topLevelFullId = fullId;
    if (conversationEnded && heldSession) heldConversationEnded = true;
    eventAbort?.abort();
    stopRedrain();
    await join(fullId, ctx);
  }

  // /new, /resume, /fork, a turn's Fork action (session_switch) and an RPC or ACP branch or fork,
  // /btw (session_branch, omp >= 18.4.11) keep the process but change the session id. Without this
  // the old id stays registered forever and the new one never reaches the bus. The core has
  // already taken the new id, and a subagent's transition never reaches the joined session's
  // state. A fork switch and every branch copy the current conversation into the new id, as omp's
  // silent move does. /new and /resume continue in another conversation, except a resume of the
  // session this process last branched or forked from, whose conversation holds every request the
  // branch took over.
  async function followTransition(ctx: Ctx, transition: 'copy' | 'resume' | 'other'): Promise<void> {
    const state = mainState();
    if (!state || !topLevelFullId || state.sessionId === topLevelFullId) return;
    const undo = transition === 'resume' && state.sessionId === branchedFrom;
    branchedFrom = transition === 'copy' ? topLevelFullId : '';
    await rejoin(state.sessionId, ctx, transition !== 'copy' && !undo);
  }
  pi.on('session_switch', async (event, ctx) => {
    const reason = readField(event, 'reason');
    await followTransition(ctx, reason === 'fork' ? 'copy' : reason === 'resume' ? 'resume' : 'other');
    jobs.transitionEnded();
  });
  pi.on('session_branch', async (_event, ctx) => {
    await followTransition(ctx, 'copy');
    jobs.transitionEnded();
  });
  // These come before omp aborts the conversation's jobs; /clear and a rewind have no such event
  // (a rewind sends session_before_tree after the abort). See request-jobs.ts.
  for (const event of ['session_before_switch', 'session_before_branch', 'session_before_tree']) {
    pi.on(event, () => {
      dbg(`${event}: session=${session}`);
      jobs.transitionStarts();
    });
  }

  // omp >= 19.4.9 rewinds in place: Esc Esc, /branch (/rewind), /tree, and a turn's Edit and Retry
  // move the leaf (navigateTree, then session_tree) and keep the session id. The path the rewind
  // left stays a branch, and a /tree move back to it sends session_tree the same way (omp 19.7.0
  // dropped the rewind toast's Undo). The bus keeps the id and corald moves nothing, but the
  // conversation may no longer hold the brief or the requests delivered after the rewind point,
  // which stay accepted. The next turn start brings back what the conversation lacks by then, so a
  // move back before it brings nothing twice. Unlike /clear this sends no aside: an aside would
  // start a turn while the user edits the rewound prompt.
  pi.on('session_tree', async (_event, ctx) => {
    jobs.transitionEnded();
    if (!(await currentTopLevel(ctx)) || standby) return;
    dbg(`session_tree: session=${session}`);
    briefPending = !!brief && !conversationHolds(ctx, brief).brief;
    reofferPending = true;
  });

  // omp >= 18.20.1 emits session_clear after /clear empties the conversation in place. The id
  // stays, so corald keeps the registration and the requests this session accepted, but the new
  // conversation has neither the brief nor those requests. The open requests come back as an
  // aside, which wakes an idle session like any delivery. omp starts an agent-attributed aside's
  // turn without before_agent_start, so the brief rides along with them; without open requests it
  // goes into the next turn the user starts. omp holds /clear until this handler returns, so the
  // handler does not wait for corald.
  pi.on('session_clear', async (_event, ctx) => {
    jobs.transitionEnded();
    if (!(await currentTopLevel(ctx)) || standby) return;
    dbg(`session_clear: session=${session}`);
    briefPending = !!brief;
    reofferPending = true;
    reofferAside(ctx, 'session_clear');
  });

  function reofferAside(ctx: Ctx, cause: string): void {
    if (typeof pi.sendMessage !== 'function') return;
    void takeReoffer(ctx).then(items => {
      if (items.length === 0) return;
      dbg(`${cause}: re-delivering ${items.length} accepted request(s)${briefPending ? ' with the brief' : ''}`);
      const parts = briefPending ? [brief, formatReoffer(items)] : [formatReoffer(items)];
      briefPending = false;
      sendAside(parts.join('\n\n'), renderItems(items));
    });
  }

  // A compaction drops the older part of the conversation, often with a request's delivery and so
  // its requestId (seen on omp 19.8.6: the model then completed a made-up id). A running turn gets
  // the open requests back at once. After a manual /compact the session is idle, and an aside would
  // start a turn nobody asked for, so they wait for the next turn, however it starts.
  pi.on('session_compact', async (_event, ctx) => {
    if (!(await currentTopLevel(ctx)) || standby) return;
    dbg(`session_compact: session=${session}`);
    briefPending ||= !!brief && !conversationHolds(ctx, brief).brief;
    reofferPending = true;
    if (core.state()?.status === 'busy') reofferAside(ctx, 'session_compact');
  });

  // omp >= 18.4.9 moves a live session off a session file another process contests (or that was
  // replaced on disk) to a sibling file with a new id, and emits no extension event. The core
  // follows each such move and names the id it left as `movedFrom`. The hook follows only at its
  // own handlers, so the core may have followed more than one move since: the header's
  // `providerPromptCacheKey` keeps the first id of a chain of moves.
  function movedFromTopLevel(ctx: Ctx): boolean {
    const state = mainState();
    if (!state || !topLevelFullId || state.sessionId === topLevelFullId) return false;
    return state.movedFrom === topLevelFullId
      || readString(ctx.sessionManager?.getHeader?.(), 'providerPromptCacheKey') === topLevelFullId;
  }

  // Turn handlers call this instead of isTopLevel so a silent move re-joins under the new id.
  async function currentTopLevel(ctx: Ctx): Promise<boolean> {
    const state = mainState();
    if (state && movedFromTopLevel(ctx)) await rejoin(state.sessionId, ctx);
    return isTopLevel();
  }

  // Publish this session's activity and title. Until corald confirms that this process holds
  // `session`, register it again instead, naming the held id as previousSession: /status would add
  // the new id without moving the held one, and the event stream retries a lost move only when it
  // reconnects, which can take hours. A session whose directory moved also registers again, since
  // /status keeps the project corald filed it under. Calls run one at a time and each posts the
  // state it finds, so a short turn's `working` never lands after its `idle`.
  function publishActivity(cwd: string): Promise<void> {
    publishing = publishing.catch(() => undefined).then(() => publishActivityNow(cwd));
    return publishing;
  }

  async function publishActivityNow(cwd: string): Promise<void> {
    if (standby) return;
    if (heldSession === session && heldCwd === cwd) {
      await postJson('/status', { harness: HARNESS, session, cwd, title, activity, pid: process.pid });
      return;
    }
    const response = await register(cwd);
    dbg(`register while ${activity} -> ${response === 'held' ? 'held' : response ? 'ok' : 'null'}`);
    if (response === 'held') enterStandby();
  }

  pi.on('before_agent_start', async (_event, ctx) => {
    if (!(await currentTopLevel(ctx))) return;
    jobs.resume();
    // A standby copy takes the session over once its owner has exited.
    if (standby) await joinBus(sessionCwd(ctx.cwd));
    if (standby) return;
    title ||= sessionTitle(ctx);
    activity = 'working';
    await publishActivity(sessionCwd(ctx.cwd));
    if (standby) return;

    const parts: string[] = [];
    if (briefPending && brief) {
      parts.push(brief);
      briefPending = false;
    }
    const reoffered = await takeReoffer(ctx);
    if (reoffered.length > 0) {
      dbg(`before_agent_start: re-delivering ${reoffered.length} accepted request(s)`);
      parts.push(formatReoffer(reoffered));
    }
    const delivery = await takeInbox();
    if (delivery) parts.push(delivery.content);
    if (parts.length === 0) return;
    if (delivery) settleDelivery(delivery.disposition);
    const items = [...renderItems(reoffered), ...(delivery?.items ?? [])];
    return {
      message: {
        customType: 'coral.delivery',
        attribution: 'agent',
        content: parts.join('\n\n'),
        display: items.length > 0,
        details: { items },
      },
    };
  });

  // omp starts the turn of an agent-attributed aside (a Coral delivery) or a background job's result
  // without before_agent_start, and it always emits agent_start. A typed turn already shows
  // `working` here.
  pi.on('agent_start', async (_event, ctx) => {
    jobs.resume();
    if (activity === 'working') return;
    if (!(await currentTopLevel(ctx)) || standby) return;
    title ||= sessionTitle(ctx);
    activity = 'working';
    await publishActivity(sessionCwd(ctx.cwd));
    if (reofferPending) reofferAside(ctx, 'agent_start');
  });

  // The core keeps the session busy when omp already scheduled the next run (`willContinue` without
  // `awaitingAsyncWork`: auto-retry, empty-stop or compaction continuation). A background-job wait
  // is idle: the session accepts input then. Since omp 18.21.0 a run whose scheduled continuation
  // never starts (a cancelled or exhausted auto-retry) also ends with a plain agent_end.
  pi.on('agent_end', async (_event, ctx) => {
    // This agent_end's status, read before a rejoin awaits corald.
    const continues = core.state()?.status === 'busy';
    if (!(await currentTopLevel(ctx))) return;
    if (continues || standby) return;
    title ||= sessionTitle(ctx);
    activity = 'idle';
    await publishActivity(sessionCwd(ctx.cwd));
  });

  // A move just before exit leaves only the joined id on the bus; deregister it without rejoining.
  // The handler fits in omp's shutdown budget (SHUTDOWN_BUDGET_MS): queued results go out first, and
  // the deregisters get whatever time is left. A missed deregister costs little, because corald's
  // pid reaper takes this process's sessions off the bus within about 30 s of its exit.
  pi.on('session_shutdown', async (_event, ctx) => {
    if (!isTopLevel() && !movedFromTopLevel(ctx)) return;
    const deadline = Date.now() + (positiveEnv('CORAL_HOOK_SHUTDOWN_BUDGET_MS') ?? SHUTDOWN_BUDGET_MS);
    eventAbort?.abort();
    eventAbort = undefined;
    stopRedrain();
    stopTitleWatch?.();
    stopTitleWatch = undefined;
    if (failureNotifier === notifyFailure) failureNotifier = undefined;
    if (identityRecheck === recheckIdentity) identityRecheck = undefined;
    jobs.cancelUndecided();
    if (requestJobs === jobs) requestJobs = undefined;
    lastCtx = undefined;
    // A standby copy never held `session`. A held id differs from it when corald never confirmed
    // the last move, and then both stay registered under this process.
    const leaving = new Set([standby ? '' : session, heldSession].filter(Boolean));
    heldSession = '';
    heldCwd = '';
    heldConversationEnded = false;
    if (leaving.size === 0) return;
    // corald fails every request still in a deregistered session's spool.
    await flushQueue(deadline);
    const left = deadline - Date.now();
    if (left <= 0) {
      dbg(`shutdown: no time left to deregister ${[...leaving].join(', ')}; corald's pid reaper removes them`);
      return;
    }
    await Promise.all([...leaving].map(id => postJson('/deregister', { harness: HARNESS, session: id, pid: process.pid }, left)));
  });
}
