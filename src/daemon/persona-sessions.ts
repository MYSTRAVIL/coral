import { randomUUID } from 'node:crypto';
import type { FromAddress } from '../types.js';
import type { HermesDriver } from './hermes-driver.js';

// Per-origin persistent Hermes persona routing (see docs/hermes-integration.md).
//
//   default          = one persistent persona per (origin, profile), steered and bounded
//   explicit override = a fresh one-shot with no continuity (request mode:'oneshot')
//   never            = one shared, ever-growing Hermes session for every Coral caller
//
// A persona is keyed by the ORIGINATING Coral identity (source machine + harness + session)
// and the target Hermes profile, so unrelated callers never share a session, while repeated
// requests from the same origin reuse theirs for continuity. Concurrent requests to one persona
// serialize and run at the next turn boundary rather than starting competing turns.
// Growth is bounded by inactivity and context-size recycling; a recycle can carry a
// compact handoff summary into the fresh session.

export function personaKey(from: FromAddress, profile: string): string {
  // project is part of the origin only where it distinguishes callers; session already does
  // for live sessions, so machine/harness/session/profile is the stable identity.
  return [from.machine, from.harness, from.session, profile].join('\u0000');
}

export interface PersonaSessionsOptions {
  driver: HermesDriver;
  inactivityMs: number;       // recycle a persona idle longer than this
  contextThreshold: number;   // recycle once the running context estimate (chars) exceeds this
  handoffOnRecycle: boolean;  // seed the fresh session with a compact summary on context recycle
  now?: () => number;         // injectable clock (tests)
}

interface Persona {
  key: string;
  profile: string;
  from: FromAddress;
  sessionId: string;        // current Hermes session id (router-owned)
  approxContext: number;    // running estimate of session context size, in chars
  lastActivity: number;
  createdAt: number;
  turns: number;
  recycles: number;
  tail: Promise<unknown>;   // serialization chain: the persona's in-flight/queued turns
}

export interface PersonaInfo {
  key: string;
  profile: string;
  origin: string;
  sessionId: string;
  approxContext: number;
  lastActivity: number;
  createdAt: number;
  turns: number;
  recycles: number;
}

export class PersonaSessions {
  private readonly personas = new Map<string, Persona>();
  private readonly now: () => number;

  constructor(private readonly opts: PersonaSessionsOptions) {
    this.now = opts.now ?? Date.now;
  }

  get driverKind(): 'api' {
    return this.opts.driver.kind;
  }

  // Target-kind "one-shot": a fresh, disposable answer with no persona state.
  oneShot(question: string, profile: string, from: FromAddress, timeoutMs: number, signal?: AbortSignal): Promise<string> {
    return this.opts.driver.oneShot({ question, profile, from, timeoutMs, signal });
  }

  // Target-kind "persona": the per-origin persistent persona. Repeated requests from the same
  // origin+profile reuse it; concurrent requests serialize behind the in-flight turn. `signal`
  // cancels this request: its turn ends, or never starts if it still waits for its place.
  ask(question: string, profile: string, from: FromAddress, timeoutMs: number, signal?: AbortSignal): Promise<string> {
    const key = personaKey(from, profile);
    let persona = this.personas.get(key);
    if (!persona) {
      const t = this.now();
      persona = {
        key, profile, from,
        sessionId: randomUUID(),
        approxContext: 0,
        lastActivity: t,
        createdAt: t,
        turns: 0,
        recycles: 0,
        tail: Promise.resolve(),
      };
      this.personas.set(key, persona);
    }
    const p = persona;
    // Steering: chain this turn behind the persona's current tail so it starts only when the
    // in-flight turn finishes. New asks queue in arrival order; no concurrent turn is opened.
    const run = (): Promise<string> => this.turn(p, question, timeoutMs, signal);
    const result = p.tail.then(run, run);
    p.tail = result.then(() => undefined, () => undefined); // keep the chain alive across errors
    return result;
  }

  private async turn(p: Persona, question: string, timeoutMs: number, signal?: AbortSignal): Promise<string> {
    signal?.throwIfAborted();
    const started = this.now();
    let seed: string | undefined;

    if (p.approxContext > 0 && started - p.lastActivity > this.opts.inactivityMs) {
      // Inactivity recycle: the session is stale — start fresh, no handoff (the gap is the point).
      this.recycle(p);
    } else if (p.approxContext > this.opts.contextThreshold) {
      // Context recycle: bound growth. Optionally summarize the old session first, then seed
      // the fresh one so continuity survives the reset without carrying the whole transcript.
      seed = await this.summarizeForHandoff(p, timeoutMs);
      this.recycle(p);
    }

    const fresh = p.approxContext === 0;
    const answer = await this.opts.driver.turn({
      question, profile: p.profile, from: p.from,
      sessionId: p.sessionId, timeoutMs, fresh, seed, signal,
    });

    p.approxContext += question.length + answer.length + (seed?.length ?? 0);
    p.lastActivity = this.now();
    p.turns += 1;
    return answer;
  }

  private async summarizeForHandoff(p: Persona, timeoutMs: number): Promise<string | undefined> {
    if (!this.opts.handoffOnRecycle) return undefined;
    try {
      const summary = (await this.opts.driver.summarize({
        profile: p.profile, from: p.from, sessionId: p.sessionId, timeoutMs,
      })).trim();
      return summary || undefined;
    } catch {
      return undefined; // a failed summary must never block the recycle
    }
  }

  private recycle(p: Persona): void {
    p.sessionId = randomUUID();
    p.approxContext = 0;
    p.recycles += 1;
  }

  // Corald-side persona metadata (the routing-visible half of the metadata surface).
  snapshot(): PersonaInfo[] {
    return [...this.personas.values()].map(p => ({
      key: p.key,
      profile: p.profile,
      origin: [p.from.machine, p.from.harness, p.from.session].join('/'),
      sessionId: p.sessionId,
      approxContext: p.approxContext,
      lastActivity: p.lastActivity,
      createdAt: p.createdAt,
      turns: p.turns,
      recycles: p.recycles,
    }));
  }
}
