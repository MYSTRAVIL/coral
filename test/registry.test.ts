import { afterEach, describe, it, expect, vi } from 'vitest';
import { Registry } from '../src/daemon/registry.js';
import { BusMirror } from '../src/daemon/mirror.js';

afterEach(() => {
  vi.useRealTimers();
});

describe('Registry', () => {
  it('registers, lists, deregisters', () => {
    const r = new Registry();
    r.register({ harness: 'omp', session: 's1', project: 'coral', cwd: 'C:\\x' });
    expect(r.list()).toHaveLength(1);
    expect(r.get('omp', 's1')?.project).toBe('coral');
    expect(r.deregister('omp', 's1')).toBe(true);
    expect(r.list()).toHaveLength(0);
  });

  it('findByCwd prefers the most recently updated entry', () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    const r = new Registry();
    vi.setSystemTime(new Date('2026-11-13T10:00:00.000Z'));
    r.register({ harness: 'omp', session: 'old', cwd: 'C:\\p' });
    vi.setSystemTime(new Date('2026-11-13T10:00:01.000Z'));
    r.register({ harness: 'omp', session: 'new', cwd: 'C:\\p' });
    vi.setSystemTime(new Date('2026-11-13T10:00:02.000Z'));
    r.updateActivity('omp', 'old', 'working');
    expect(r.findByCwd('omp', 'C:\\p')?.session).toBe('old');
  });

  it('findByHint resolves by pid over cwd, and by cwd only without a pid that rules it out', () => {
    const r = new Registry();
    r.register({ harness: 'omp', session: 'a', cwd: 'C:\\p', pid: 111 });
    r.register({ harness: 'omp', session: 'b', cwd: 'C:\\p', pid: 222 });
    // 'b' registered last, so it is the most recent cwd match (ties also resolve to the later entry).
    // Two sessions share a cwd; the exact pid link wins over the cwd's most-recent entry.
    expect(r.findByHint('omp', { ppid: 111, cwd: 'C:\\p' })?.session).toBe('a');
    // An unknown pid is another process in the folder (a persona, a standby copy), not a or b.
    expect(r.findByHint('omp', { ppid: 999, cwd: 'C:\\p' })).toBeUndefined();
    // A session that registered no pid can still be the caller's.
    r.register({ harness: 'omp', session: 'c', cwd: 'C:\\p' });
    expect(r.findByHint('omp', { ppid: 999, cwd: 'C:\\p' })?.session).toBe('c');
    r.deregister('omp', 'c');
    // No ppid at all -> cwd fallback.
    expect(r.findByHint('omp', { cwd: 'C:\\p' })?.session).toBe('b');
  });

  it.runIf(process.platform === 'win32')('matches a cwd in another drive-letter case, slash, or trailing separator', () => {
    const r = new Registry();
    // VS Code's terminal reports `c:\`; Windows Terminal reports `C:\` for the same folder.
    r.register({ harness: 'omp', session: 'vscode', cwd: 'c:\\Users\\Me\\coral', pid: 111 });
    r.register({ harness: 'omp', session: 'wt', cwd: 'C:\\Users\\me\\coral\\', pid: 222 });
    r.register({ harness: 'service', session: 'svc', cwd: 'C:/Users/Me/coral' });
    r.register({ harness: 'omp', session: 'other', cwd: 'C:\\Users\\Me\\coral2', pid: 333 });
    expect(r.inCwd('C:\\Users\\Me\\coral').map(e => e.session).sort()).toEqual(['svc', 'vscode', 'wt']);
    // The cwd hint matches in any spelling.
    expect(r.findByHint('omp', { cwd: 'C:\\USERS\\ME\\CORAL' })?.session).toBe('wt');
    expect(r.findByCwd('service', 'c:\\users\\me\\coral')?.session).toBe('svc');
    // Matching does not rewrite the stored spelling.
    expect(r.get('omp', 'vscode')?.cwd).toBe('c:\\Users\\Me\\coral');
  });

  it('matches a cwd with or without a trailing separator', () => {
    const r = new Registry();
    r.register({ harness: 'omp', session: 'a', cwd: '/srv/coral/' });
    r.register({ harness: 'omp', session: 'none' });
    expect(r.findByCwd('omp', '/srv/coral')?.session).toBe('a');
    expect(r.inCwd('/srv/coral').map(e => e.session)).toEqual(['a']);
  });

  it('emits change events on register/status/deregister', () => {
    const r = new Registry();
    const events: string[] = [];
    r.on('change', (kind: string) => events.push(kind));
    r.register({ harness: 'omp', session: 'o1' });
    r.updateActivity('omp', 'o1', 'thinking');
    r.deregister('omp', 'o1');
    expect(events).toEqual(['register', 'status', 'deregister']);
  });

  it('keeps activity and startedAt when the same process re-registers', () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    const r = new Registry();
    vi.setSystemTime(new Date('2026-11-13T10:00:00.000Z'));
    r.register({ harness: 'omp', session: 'o1', title: 'Fix the bus', activity: 'starting', pid: 42 });
    vi.setSystemTime(new Date('2026-11-13T10:01:00.000Z'));
    r.updateActivity('omp', 'o1', 'working');
    vi.setSystemTime(new Date('2026-11-13T10:05:00.000Z'));
    // An event-stream reconnect re-registers without an activity.
    r.register({ harness: 'omp', session: 'o1', pid: 42 });
    expect(r.get('omp', 'o1')).toMatchObject({
      title: 'Fix the bus',
      activity: 'working',
      startedAt: '2026-11-13T10:00:00.000Z',
      updatedAt: '2026-11-13T10:05:00.000Z',
    });
    r.register({ harness: 'omp', session: 'o1', activity: 'idle', pid: 42 });
    expect(r.get('omp', 'o1')).toMatchObject({ activity: 'idle', startedAt: '2026-11-13T10:00:00.000Z' });
  });

  it('starts a fresh entry when another process takes a session over', () => {
    vi.useFakeTimers({ toFake: ['Date'] });
    const r = new Registry(() => false);
    vi.setSystemTime(new Date('2026-11-13T10:00:00.000Z'));
    r.register({ harness: 'omp', session: 'o1', activity: 'working', pid: 42 });
    vi.setSystemTime(new Date('2026-11-13T10:05:00.000Z'));
    r.register({ harness: 'omp', session: 'o1', pid: 43 });
    expect(r.get('omp', 'o1')).toMatchObject({ pid: 43, startedAt: '2026-11-13T10:05:00.000Z' });
    expect(r.get('omp', 'o1')?.activity).toBeUndefined();
  });

  it('reports the replaced entry on re-register so a moved status topic can be cleared', () => {
    const r = new Registry();
    const previous: Array<string | undefined> = [];
    r.on('change', (kind: string, _e: unknown, prev?: { project?: string }) => {
      if (kind === 'register') previous.push(prev ? prev.project ?? '-' : undefined);
    });
    r.register({ harness: 'omp', session: 'o1' });
    r.register({ harness: 'omp', session: 'o1', project: 'p2' });
    expect(previous).toEqual([undefined, '-']);
  });

  it('updateActivity refreshes a later-arriving title but never clobbers a known one', () => {
    const r = new Registry();
    r.register({ harness: 'omp', session: 'o1', activity: 'starting' }); // title auto-generated later
    expect(r.get('omp', 'o1')?.title).toBeUndefined();
    r.updateActivity('omp', 'o1', 'working', 'Continue the brief refactor');
    expect(r.get('omp', 'o1')?.title).toBe('Continue the brief refactor');
    r.updateActivity('omp', 'o1', 'idle'); // no title on this status -> keep the known one
    expect(r.get('omp', 'o1')?.title).toBe('Continue the brief refactor');
  });
});

describe('Registry.pruneDead', () => {
  it('deregisters only entries whose pid is dead, keeping pid-less entries', () => {
    const r = new Registry();
    const deregistered: string[] = [];
    r.on('change', (kind: string, e: { session: string }) => { if (kind === 'deregister') deregistered.push(e.session); });
    r.register({ harness: 'omp', session: 'alive', pid: 1 });
    r.register({ harness: 'omp', session: 'dead', pid: 2 });
    r.register({ harness: 'service', session: 'no-pid' });
    r.pruneDead(pid => pid === 1);
    expect(r.list().map(e => e.session).sort()).toEqual(['alive', 'no-pid']);
    expect(deregistered).toEqual(['dead']);
  });
});

describe('BusMirror', () => {
  it('decodes a historical Claude status so startup cleanup can remove it', () => {
    const m = new BusMirror();
    m.apply('coral/v2/status/m1/coral/claude/s123', JSON.stringify({ activity: 'testing', startedAt: '2026-09-05T10:00:00Z', updatedAt: '2026-09-05T10:05:00Z' }));
    const snap = m.snapshot();
    expect(snap.status).toHaveLength(1);
    expect(snap.status[0]).toMatchObject({ machine: 'm1', harness: 'claude', session: 's123', project: 'coral', activity: 'testing' });
  });

  it('applies empty payload to remove status', () => {
    const m = new BusMirror();
    m.apply('coral/v2/status/m1/coral/claude/s123', JSON.stringify({ activity: 'test' }));
    expect(m.snapshot().status).toHaveLength(1);
    m.apply('coral/v2/status/m1/coral/claude/s123', '');
    expect(m.snapshot().status).toHaveLength(0);
  });

  it('applies presence topics', () => {
    const m = new BusMirror();
    m.apply('coral/v2/presence/m1', 'online');
    m.apply('coral/v2/presence/m2', 'offline');
    const snap = m.snapshot();
    expect(snap.presence).toEqual({ m1: 'online', m2: 'offline' });
  });

  it('applies dir topics', () => {
    const m = new BusMirror();
    m.apply('coral/v2/dir/m1/project/coral', JSON.stringify({ description: 'Agent bus', path: 'C:\\coral' }));
    const snap = m.snapshot();
    expect(snap.dir).toHaveLength(1);
    expect(snap.dir[0]).toMatchObject({ machine: 'm1', kind: 'project', name: 'coral', description: 'Agent bus' });
  });

  it('removes dir on empty payload', () => {
    const m = new BusMirror();
    m.apply('coral/v2/dir/m1/project/coral', JSON.stringify({ description: 'test' }));
    expect(m.snapshot().dir).toHaveLength(1);
    m.apply('coral/v2/dir/m1/project/coral', '');
    expect(m.snapshot().dir).toHaveLength(0);
  });

  it('drops malformed JSON payloads without throwing', () => {
    const m = new BusMirror();
    // Malformed status payload
    expect(() => m.apply('coral/v2/status/m1/coral/claude/s1', '{bad json}')).not.toThrow();
    expect(m.snapshot().status).toHaveLength(0);
    // Malformed dir payload
    expect(() => m.apply('coral/v2/dir/m1/project/coral', 'not json')).not.toThrow();
    expect(m.snapshot().dir).toHaveLength(0);
    // Valid payload still works after malformed
    m.apply('coral/v2/status/m1/coral/claude/s2', JSON.stringify({ activity: 'ok' }));
    expect(m.snapshot().status).toHaveLength(1);
  });

  it('activeOnly projects only online machines and their entries', () => {
    const m = new BusMirror();
    m.apply('coral/v2/presence/live', 'online');
    m.apply('coral/v2/presence/dead', 'offline');
    m.apply('coral/v2/status/live/coral/claude/s1', JSON.stringify({ activity: 'here' }));
    m.apply('coral/v2/status/dead/coral/claude/ghost', JSON.stringify({ activity: 'leaked' }));
    m.apply('coral/v2/dir/live/project/coral', JSON.stringify({ description: 'real' }));
    m.apply('coral/v2/dir/dead/project/junk', JSON.stringify({ description: 'test leftover' }));

    const full = m.snapshot();
    expect(full.status).toHaveLength(2);
    expect(full.dir).toHaveLength(2);
    expect(full.presence).toEqual({ live: 'online', dead: 'offline' });

    const active = m.snapshot({ activeOnly: true });
    expect(active.presence).toEqual({ live: 'online' });
    expect(active.status.map(s => s.session)).toEqual(['s1']);
    expect(active.dir.map(d => d.name)).toEqual(['coral']);
  });

  it('activeOnly drops a machine with no presence row at all', () => {
    const m = new BusMirror();
    m.apply('coral/v2/status/orphan/coral/claude/s1', JSON.stringify({ activity: 'no presence' }));
    expect(m.snapshot().status).toHaveLength(1);
    expect(m.snapshot({ activeOnly: true }).status).toHaveLength(0);
  });
});
