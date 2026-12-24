import { describe, it, expect } from 'vitest';
import { PersonaSessions, personaKey } from '../src/daemon/persona-sessions.js';
import type { HermesDriver, HermesTurn, HermesSummarize, HermesOneShot } from '../src/daemon/hermes-driver.js';
import type { FromAddress } from '../src/types.js';

function from(session: string, machine = 'desktop', harness: FromAddress['harness'] = 'omp'): FromAddress {
  return { machine, harness, session };
}

// Drain the microtask queue without a wall-clock wait: setImmediate fires after pending
// microtasks (the promise chains the router schedules) have run.
function tick(): Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  setImmediate(resolve);
  return promise;
}

class FakeDriver implements HermesDriver {
  readonly kind = 'api' as const;
  turns: HermesTurn[] = [];
  summarizes: HermesSummarize[] = [];
  oneShots: HermesOneShot[] = [];
  active = 0;
  maxActive = 0;
  gate: Promise<void> = Promise.resolve(); // when pending, turns park inside their body
  summarize: (t: HermesSummarize) => Promise<string> = async (t) => {
    this.summarizes.push({ ...t });
    return 'SUMMARY';
  };

  async turn(t: HermesTurn): Promise<string> {
    this.turns.push({ ...t });
    this.active += 1;
    this.maxActive = Math.max(this.maxActive, this.active);
    await this.gate;
    this.active -= 1;
    return `A:${t.question}`;
  }
  async oneShot(t: HermesOneShot): Promise<string> {
    this.oneShots.push({ ...t });
    return `ONE:${t.question}`;
  }
}

function make(driver: FakeDriver, over: Partial<{ inactivityMs: number; contextThreshold: number; handoffOnRecycle: boolean; now: () => number }> = {}) {
  return new PersonaSessions({
    driver,
    inactivityMs: over.inactivityMs ?? 60_000,
    contextThreshold: over.contextThreshold ?? 1_000_000,
    handoffOnRecycle: over.handoffOnRecycle ?? true,
    now: over.now,
  });
}

describe('personaKey', () => {
  it('scopes identity to origin machine/harness/session and profile', () => {
    expect(personaKey(from('s1'), 'wayfinder')).toBe(personaKey(from('s1'), 'wayfinder'));
    expect(personaKey(from('s1'), 'wayfinder')).not.toBe(personaKey(from('s2'), 'wayfinder'));
    expect(personaKey(from('s1'), 'wayfinder')).not.toBe(personaKey(from('s1'), 'cook'));
    expect(personaKey(from('s1', 'a'), 'w')).not.toBe(personaKey(from('s1', 'b'), 'w'));
  });
});

describe('PersonaSessions routing', () => {
  it('gives different origins different Hermes sessions (never a shared one)', async () => {
    const d = new FakeDriver();
    const p = make(d);
    await p.ask('q', 'wayfinder', from('A'), 1000);
    await p.ask('q', 'wayfinder', from('B'), 1000);
    expect(d.turns).toHaveLength(2);
    expect(d.turns[0].sessionId).not.toBe(d.turns[1].sessionId);
    expect(p.snapshot()).toHaveLength(2);
  });

  it('gives the same origin different profiles different sessions', async () => {
    const d = new FakeDriver();
    const p = make(d);
    await p.ask('q', 'wayfinder', from('A'), 1000);
    await p.ask('q', 'cook', from('A'), 1000);
    expect(d.turns[0].sessionId).not.toBe(d.turns[1].sessionId);
  });

  it('reuses the same session for repeated asks from one origin (continuity)', async () => {
    const d = new FakeDriver();
    const p = make(d);
    await p.ask('one', 'wayfinder', from('A'), 1000);
    await p.ask('two', 'wayfinder', from('A'), 1000);
    expect(d.turns[0].sessionId).toBe(d.turns[1].sessionId);
    expect(d.turns[0].fresh).toBe(true);   // first turn opens the session
    expect(d.turns[1].fresh).toBe(false);  // continued turn
    expect(p.snapshot()[0].turns).toBe(2);
  });

  it('steers concurrent asks: serializes them, never a concurrent turn, in arrival order', async () => {
    const d = new FakeDriver();
    const p = make(d);
    const { promise: gate, resolve: open } = Promise.withResolvers<void>();
    d.gate = gate;
    const a = p.ask('q1', 'wayfinder', from('A'), 1000);
    const b = p.ask('q2', 'wayfinder', from('A'), 1000);
    await tick(); // let any startable turn reach the gate
    expect(d.active).toBe(1);                             // only the first turn started
    expect(d.turns.map(t => t.question)).toEqual(['q1']); // the second is queued, not running
    open();
    await Promise.all([a, b]);
    expect(d.maxActive).toBe(1);
    expect(d.turns.map(t => t.question)).toEqual(['q1', 'q2']);
    expect(d.turns[0].sessionId).toBe(d.turns[1].sessionId);
  });

  it('recycles an idle persona onto a fresh session without a handoff summary', async () => {
    const d = new FakeDriver();
    let t = 0;
    const p = make(d, { inactivityMs: 1000, now: () => t });
    await p.ask('first', 'wayfinder', from('A'), 1000);
    t = 5000; // idle past the inactivity window
    await p.ask('second', 'wayfinder', from('A'), 1000);
    expect(d.turns[1].sessionId).not.toBe(d.turns[0].sessionId);
    expect(d.turns[1].fresh).toBe(true);
    expect(d.summarizes).toHaveLength(0); // inactivity recycle carries no handoff
    expect(p.snapshot()[0].recycles).toBe(1);
  });

  it('recycles on the context threshold and seeds the fresh session with a handoff summary', async () => {
    const d = new FakeDriver();
    const p = make(d, { contextThreshold: 5, handoffOnRecycle: true });
    await p.ask('hello', 'wayfinder', from('A'), 1000); // grows context past 5 chars
    await p.ask('again', 'wayfinder', from('A'), 1000);
    expect(d.summarizes).toHaveLength(1);
    expect(d.summarizes[0].sessionId).toBe(d.turns[0].sessionId); // summarize the OLD session
    expect(d.turns[1].sessionId).not.toBe(d.turns[0].sessionId);
    expect(d.turns[1].fresh).toBe(true);
    expect(d.turns[1].seed).toBe('SUMMARY');
  });

  it('recycles on the threshold without a summary when handoff is off', async () => {
    const d = new FakeDriver();
    const p = make(d, { contextThreshold: 5, handoffOnRecycle: false });
    await p.ask('hello', 'wayfinder', from('A'), 1000);
    await p.ask('again', 'wayfinder', from('A'), 1000);
    expect(d.summarizes).toHaveLength(0);
    expect(d.turns[1].seed).toBeUndefined();
    expect(d.turns[1].sessionId).not.toBe(d.turns[0].sessionId);
  });

  it('a failed handoff summary never blocks the recycle', async () => {
    const d = new FakeDriver();
    d.summarize = async () => { throw new Error('down'); };
    const p = make(d, { contextThreshold: 5, handoffOnRecycle: true });
    await p.ask('hello', 'wayfinder', from('A'), 1000);
    const answer = await p.ask('again', 'wayfinder', from('A'), 1000);
    expect(answer).toBe('A:again');
    expect(d.turns[1].seed).toBeUndefined();
    expect(d.turns[1].sessionId).not.toBe(d.turns[0].sessionId);
  });

  it('one-shot mode bypasses persona state entirely', async () => {
    const d = new FakeDriver();
    const p = make(d);
    const answer = await p.oneShot('q', 'wayfinder', from('A'), 1000);
    expect(answer).toBe('ONE:q');
    expect(d.turns).toHaveLength(0);
    expect(d.oneShots).toHaveLength(1);
    expect(p.snapshot()).toHaveLength(0);
  });
});
