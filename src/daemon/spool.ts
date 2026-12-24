import { join } from 'node:path';
import {
  closeSync, existsSync, fsyncSync, mkdirSync, openSync, readFileSync, readdirSync, renameSync, rmSync, writeFileSync,
} from 'node:fs';
import { Envelope, FromAddress, ToAddress } from '../types.js';
import type { ProcessIdentity } from './process-tree.js';

export interface SpoolItem {
  envelope: Envelope;
  receivedAt: string;
  eventTopic?: string;
  correlationData?: string;
  acceptedAt?: string;
  /** A result corald still has to push into a Hermes gateway session, which reads no inbox. */
  push?: true;
  /** The process of a running persona, so a corald that did not start it can end it. */
  process?: ProcessIdentity;
}

export type TerminalRequestState = 'completed' | 'failed' | 'cancelled';
export interface TerminalRequest {
  state: TerminalRequestState;
  at: string;
  /** Why the request was cancelled; `/complete` answers it. */
  reason?: string;
  /** Who cancelled it. A session that accepts it afterwards is told by them. */
  from?: FromAddress;
}
interface SpoolFile {
  targetKey?: string;
  items: SpoolItem[];
  terminalRequests: Record<string, TerminalRequest>;
}
// Spool files written before tombstones carried a timestamp, and before reads stopped marking
// items delivered.
interface StoredSpoolFile {
  targetKey?: string;
  items?: Array<SpoolItem & { delivered?: boolean }>;
  terminalRequests?: Record<string, TerminalRequest | TerminalRequestState>;
}

// A tombstone only has to outlive late MQTT redelivery of its request and a late `/complete`.
const TOMBSTONE_RETENTION_MS = 30 * 24 * 60 * 60 * 1000;

export interface SpoolOptions {
  /** Startup drops unread events older than this many ms. Unset keeps every event. */
  eventRetentionMs?: number;
}

export class Spool {
  private spoolDir: string;
  private cache = new Map<string, SpoolFile>();

  constructor(stateDir: string, private readonly options: SpoolOptions = {}) {
    this.spoolDir = join(stateDir, 'spool');
    mkdirSync(this.spoolDir, { recursive: true });
    this.loadAll();
  }

  targetKeyFor(to: ToAddress): string {
    return `${to.harness}:${to.session ?? '*'}`;
  }

  /** Every target that has a spool. */
  targetKeys(): string[] {
    return [...this.cache.keys()];
  }

  /** Every request the target has not finished, accepted or not. */
  openRequests(targetKey: string): SpoolItem[] {
    return this.load(targetKey).items.filter(item => item.envelope.kind === 'request');
  }

  /** Records the process that runs an accepted persona request. */
  setProcess(targetKey: string, requestId: string, process: ProcessIdentity): void {
    const item = this.findByRequestId(targetKey, requestId);
    if (!item) return;
    item.process = process;
    this.save(targetKey, this.load(targetKey));
  }

  append(targetKey: string, item: SpoolItem): boolean {
    const data = this.load(targetKey);
    if (item.envelope.kind === 'request') {
      const requestId = item.envelope.requestId;
      if (data.terminalRequests[requestId]) return false;
      if (data.items.some(existing =>
        existing.envelope.kind === 'request'
        && existing.envelope.requestId === requestId)) return false;
    }
    data.items.push(item);
    this.save(targetKey, data);
    return true;
  }

  // What the session still has to take in: requests it has not accepted and events it has not
  // acknowledged. Reading changes nothing, so a response the client never receives loses no item.
  pending(targetKey: string): SpoolItem[] {
    return this.load(targetKey).items.filter(item => item.envelope.kind !== 'request' || !item.acceptedAt);
  }

  // Removes acknowledged events. A request leaves the spool only by completion, failure, or cancel.
  ack(targetKey: string, ids: string[]): void {
    const data = this.load(targetKey);
    const idSet = new Set(ids);
    const kept = data.items.filter(item => item.envelope.kind === 'request' || !idSet.has(item.envelope.id));
    if (kept.length === data.items.length) return;
    data.items = kept;
    this.save(targetKey, data);
  }

  findByRequestId(targetKey: string, requestId: string): SpoolItem | undefined {
    const data = this.load(targetKey);
    return data.items.find(item =>
      item.envelope.kind === 'request' && item.envelope.requestId === requestId);
  }

  findTargetKeyByRequestId(harness: string, requestId: string): string | undefined {
    for (const targetKey of this.cache.keys()) {
      if (!targetKey.startsWith(`${harness}:`)) continue;
      if (this.findByRequestId(targetKey, requestId) || this.terminalRequest(targetKey, requestId)) {
        return targetKey;
      }
    }
    return undefined;
  }

  terminalRequest(targetKey: string, requestId: string): TerminalRequest | undefined {
    return this.load(targetKey).terminalRequests[requestId];
  }

  acceptRequest(targetKey: string, requestId: string, acceptedAt = new Date().toISOString()): SpoolItem | undefined {
    const data = this.load(targetKey);
    const item = data.items.find(candidate =>
      candidate.envelope.kind === 'request' && candidate.envelope.requestId === requestId);
    if (!item) return undefined;
    if (!item.acceptedAt) {
      item.acceptedAt = acceptedAt;
      this.save(targetKey, data);
    }
    return item;
  }

  completeRequest(targetKey: string, requestId: string): SpoolItem | undefined {
    return this.finishRequest(targetKey, requestId, true, 'completed');
  }

  // Accepted or not: a request whose target is gone fails in either state.
  failRequest(targetKey: string, requestId: string): SpoolItem | undefined {
    return this.finishRequest(targetKey, requestId, undefined, 'failed');
  }

  cancelUnaccepted(targetKey: string, requestId: string, reason?: string): boolean {
    return this.finishRequest(targetKey, requestId, false, 'cancelled', reason) !== undefined;
  }

  // The sender gave up on work the target already accepted; a later `/complete` gets the reason.
  cancelAccepted(targetKey: string, requestId: string, reason: string): SpoolItem | undefined {
    return this.finishRequest(targetKey, requestId, true, 'cancelled', reason);
  }

  // A session that ended takes its spool with it. Every request it held is tombstoned failed and
  // returned so the caller can tell the senders; events addressed to the session are dropped.
  failSession(targetKey: string, at = new Date().toISOString()): SpoolItem[] {
    const data = this.load(targetKey);
    if (data.items.length === 0) return [];
    const requests: SpoolItem[] = [];
    for (const item of data.items) {
      if (item.envelope.kind !== 'request') continue;
      data.terminalRequests[item.envelope.requestId] = { state: 'failed', at };
      requests.push(item);
    }
    data.items = [];
    this.save(targetKey, data);
    return requests;
  }

  // A process that moves its session to a new id keeps its work: pending and accepted requests,
  // unacked events, and tombstones all move to the new key. Returns the number of items moved.
  moveAll(fromKey: string, toKey: string): number {
    if (fromKey === toKey || !this.cache.has(fromKey)) return 0;
    const from = this.load(fromKey);
    const to = this.load(toKey);
    let moved = 0;
    for (const item of from.items) {
      const envelope = item.envelope;
      const present = envelope.kind === 'request'
        ? to.terminalRequests[envelope.requestId] !== undefined
          || to.items.some(existing => existing.envelope.kind === 'request' && existing.envelope.requestId === envelope.requestId)
        : to.items.some(existing => existing.envelope.id === envelope.id);
      if (present) continue;
      to.items.push(item);
      moved += 1;
    }
    for (const [requestId, tombstone] of Object.entries(from.terminalRequests)) {
      to.terminalRequests[requestId] ??= tombstone;
    }
    this.save(toKey, to);
    this.cache.delete(fromKey);
    rmSync(this.pathFor(fromKey), { force: true });
    return moved;
  }

  private finishRequest(
    targetKey: string,
    requestId: string,
    accepted: boolean | undefined,
    state: TerminalRequestState,
    reason?: string,
  ): SpoolItem | undefined {
    const data = this.load(targetKey);
    const index = data.items.findIndex(item =>
      item.envelope.kind === 'request'
      && item.envelope.requestId === requestId
      && (accepted === undefined || (item.acceptedAt !== undefined) === accepted));
    if (index < 0) return undefined;
    const [item] = data.items.splice(index, 1);
    data.terminalRequests[requestId] = {
      state,
      at: new Date().toISOString(),
      ...(reason ? { reason } : {}),
      ...(state === 'cancelled' ? { from: item.envelope.from } : {}),
    };
    this.save(targetKey, data);
    return item;
  }

  // Reads every spool file once at startup, so lookups across sessions never touch the disk again.
  // A damaged file (zero-filled by a power cut, say) is set aside as `<name>.corrupt` and its
  // target starts with an empty store; left in place it would fail every later use of the target.
  private loadAll(): void {
    for (const filename of readdirSync(this.spoolDir)) {
      if (!filename.endsWith('.json')) continue;
      const path = join(this.spoolDir, filename);
      try {
        const data = this.read(path);
        if (!data) continue;
        const addressed = data.items.find(item => item.envelope.to.session);
        const targetKey = data.targetKey ?? (addressed ? this.targetKeyFor(addressed.envelope.to) : undefined);
        if (targetKey && this.pathFor(targetKey) === path) this.cache.set(targetKey, data);
      } catch (error) {
        console.error(`spool: ${path} is damaged; setting it aside as ${filename}.corrupt:`, error);
        try {
          renameSync(path, `${path}.corrupt`);
        } catch (renameError) {
          console.error(`spool: cannot set ${path} aside:`, renameError);
        }
      }
    }
  }

  private load(targetKey: string): SpoolFile {
    const cached = this.cache.get(targetKey);
    if (cached) return cached;
    const data = this.read(this.pathFor(targetKey));
    if (!data) return { items: [], terminalRequests: {} };
    this.cache.set(targetKey, data);
    return data;
  }

  // Parses a spool file and upgrades it: drops the retired `delivered` flag, stamps string
  // tombstones with the load time, and drops tombstones and unread events past retention (the
  // session they are for has ended, or it would have acked them). A file with nothing left in it
  // is deleted; a changed one is rewritten. Returns undefined for a missing or deleted file.
  private read(path: string): SpoolFile | undefined {
    if (!existsSync(path)) return undefined;
    const stored = JSON.parse(readFileSync(path, 'utf8')) as StoredSpoolFile;
    const now = Date.now();
    let changed = false;
    const { eventRetentionMs } = this.options;
    const items = (stored.items ?? []).filter(item => {
      if (item.envelope.kind === 'request' || eventRetentionMs === undefined) return true;
      return !(now - Date.parse(item.receivedAt) > eventRetentionMs);
    });
    if (items.length !== (stored.items ?? []).length) changed = true;
    for (const item of items) {
      if (!('delivered' in item)) continue;
      delete item.delivered;
      changed = true;
    }
    const terminalRequests: Record<string, TerminalRequest> = {};
    for (const [requestId, value] of Object.entries(stored.terminalRequests ?? {})) {
      if (typeof value === 'string') {
        terminalRequests[requestId] = { state: value, at: new Date(now).toISOString() };
        changed = true;
      } else if (now - Date.parse(value.at) > TOMBSTONE_RETENTION_MS) {
        changed = true;
      } else {
        terminalRequests[requestId] = value;
      }
    }
    const data: SpoolFile = { targetKey: stored.targetKey, items, terminalRequests };
    if (items.length === 0 && Object.keys(terminalRequests).length === 0) {
      rmSync(path, { force: true });
      return undefined;
    }
    // Only housekeeping: a failed rewrite (a full disk) must not make a healthy file look damaged.
    if (changed) {
      try {
        this.write(path, data);
      } catch (error) {
        console.error(`spool: cannot rewrite ${path}:`, error);
      }
    }
    return data;
  }

  private save(targetKey: string, data: SpoolFile): void {
    data.targetKey = targetKey;
    this.cache.set(targetKey, data);
    this.write(this.pathFor(targetKey), data);
  }

  // Synced before the rename: otherwise a power cut can leave the renamed file full of zeros.
  private write(path: string, data: SpoolFile): void {
    const tmpPath = `${path}.tmp`;
    const fd = openSync(tmpPath, 'w');
    try {
      writeFileSync(fd, JSON.stringify(data, null, 2));
      fsyncSync(fd);
    } finally {
      closeSync(fd);
    }
    renameSync(tmpPath, path);
  }

  private pathFor(targetKey: string): string {
    const safe = targetKey.replace(/[^a-z0-9-]/gi, '_');
    return join(this.spoolDir, `${safe}.json`);
  }

  acceptedRequests(targetKey: string): SpoolItem[] {
    return this.load(targetKey).items.filter(item =>
      item.envelope.kind === 'request' && item.acceptedAt !== undefined);
  }
}
