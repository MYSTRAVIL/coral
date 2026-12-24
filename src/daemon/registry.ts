import { EventEmitter } from 'node:events';
import type { ActiveHarness } from '../types.js';
import { pathKey } from './path-key.js';

export interface RegistryEntry {
  harness: ActiveHarness;
  session: string;
  project?: string;
  cwd?: string;
  pid?: number;
  title?: string;
  activity?: string;
  /** `omp -p`: the process exits when its turn ends. */
  headless?: boolean;
  startedAt: string;
  updatedAt: string;
}

export type RegisterResult = { held: false } | { held: true; heldBy: number };

// Signal 0 only probes. ESRCH means the process is gone; EPERM means it exists under
// another user.
export function isProcessAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    return (err as NodeJS.ErrnoException).code === 'EPERM';
  }
}

export class Registry extends EventEmitter {
  private entries = new Map<string, RegistryEntry>();

  constructor(private readonly isAlive: (pid: number) => boolean = isProcessAlive) {
    super();
  }

  // A session id belongs to the live process that registered it. A second process that
  // resumes the same session file (omp moves that copy to a new id on its first write) must
  // not take over the entry, its inbox, or its deregistration. Returns the owner's pid when
  // `pid` differs from a live owner; undefined when either pid is unknown or the owner died.
  heldBy(harness: ActiveHarness, session: string, pid: number | undefined): number | undefined {
    const owner = this.entries.get(`${harness}:${session}`)?.pid;
    if (owner == null || pid == null || owner === pid) return undefined;
    return this.isAlive(owner) ? owner : undefined;
  }

  // Emits ('change', 'register', entry, previous) where `previous` is the entry this one replaced.
  register(e: { harness: ActiveHarness; session: string; project?: string; cwd?: string; title?: string; activity?: string; pid?: number; headless?: boolean }): RegisterResult {
    const heldBy = this.heldBy(e.harness, e.session, e.pid);
    if (heldBy != null) return { held: true, heldBy };
    const key = `${e.harness}:${e.session}`;
    const previous = this.entries.get(key);
    // The same process re-registers on every event-stream reconnect. That continues the session,
    // so what the register body omits (activity, title) and startedAt carry over.
    const continued = previous?.pid === e.pid ? previous : undefined;
    const now = new Date().toISOString();
    const entry: RegistryEntry = {
      harness: e.harness,
      session: e.session,
      project: e.project,
      cwd: e.cwd,
      pid: e.pid,
      title: e.title ?? continued?.title,
      activity: e.activity ?? continued?.activity,
      headless: e.headless,
      startedAt: continued?.startedAt ?? now,
      updatedAt: now,
    };
    this.entries.set(key, entry);
    this.emit('change', 'register', entry, previous);
    return { held: false };
  }

  updateActivity(harness: ActiveHarness, session: string, activity: string, title?: string): boolean {
    const key = `${harness}:${session}`;
    const entry = this.entries.get(key);
    if (!entry) return false;
    entry.activity = activity;
    // A title can land after register (auto-generated on the session's first turn), so refresh
    // it whenever one is supplied to keep the collision label and request context current.
    if (title !== undefined) entry.title = title;
    entry.updatedAt = new Date().toISOString();
    this.emit('change', 'status', entry);
    return true;
  }

  deregister(harness: ActiveHarness, session: string): boolean {
    const key = `${harness}:${session}`;
    const entry = this.entries.get(key);
    if (!entry) return false;
    this.entries.delete(key);
    this.emit('change', 'deregister', entry);
    return true;
  }

  // A session whose process dies without deregistering (closed terminal, crash, kill) would
  // otherwise stay registered, and its retained status would stay on the bus, until corald
  // restarts. Drop every entry whose local process is gone. Entries without a pid are kept.
  pruneDead(isAlive: (pid: number) => boolean): RegistryEntry[] {
    const dead = this.list().filter(e => e.pid != null && !isAlive(e.pid));
    for (const e of dead) this.deregister(e.harness, e.session);
    return dead;
  }

  get(harness: ActiveHarness, session: string): RegistryEntry | undefined {
    const key = `${harness}:${session}`;
    return this.entries.get(key);
  }

  list(): RegistryEntry[] {
    return Array.from(this.entries.values());
  }

  // Entries of any harness whose cwd names the same folder as `cwd`, in any spelling (`pathKey`).
  inCwd(cwd: string): RegistryEntry[] {
    const key = pathKey(cwd);
    return Array.from(this.entries.values()).filter(e => !!e.cwd && pathKey(e.cwd) === key);
  }

  findByCwd(harness: ActiveHarness, cwd: string, withoutPid = false): RegistryEntry | undefined {
    const matches = this.inCwd(cwd).filter(e => e.harness === harness && !(withoutPid && e.pid != null));
    if (matches.length === 0) return undefined;
    return matches.reduce((a, b) => (a.updatedAt > b.updatedAt ? a : b));
  }

  // Resolve a session from a caller hint: the exact process link (the caller's parent pid === the
  // session process's own pid), else the cwd. A caller that names a parent pid no session has is
  // another process in that folder (a persona, a standby copy), so the cwd then matches only a
  // session that registered without a pid, never one whose pid proves it is not the caller's.
  findByHint(harness: ActiveHarness, hint: { ppid?: number; cwd?: string }): RegistryEntry | undefined {
    if (hint.ppid != null) {
      const byPid = Array.from(this.entries.values()).find(e => e.harness === harness && e.pid === hint.ppid);
      if (byPid) return byPid;
    }
    return hint.cwd ? this.findByCwd(harness, hint.cwd, hint.ppid != null) : undefined;
  }
}
