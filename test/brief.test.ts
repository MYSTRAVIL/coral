import { describe, it, expect } from 'vitest';
import { buildBrief } from '../src/daemon/brief.js';

const counts = { sessions: 3, machines: 2, directory: 5 };

describe('buildBrief', () => {
  it('always states identity, the completion path, the restraint and the skill pointer', () => {
    const b = buildBrief({ harness: 'omp', address: 'desktop/omp/@ab12', peers: [], counts });
    expect(b).toContain('coral agent bus');
    expect(b).toContain('desktop/omp/@ab12');
    expect(b).toContain('coral_complete');
    expect(b).toContain("don't message another agent without a task reason");
    expect(b).toContain('coral skill');
  });

  it('names coral_request and coral_complete as tools, never the xd:// devices omp 19.1 dropped', () => {
    const b = buildBrief({ harness: 'omp', address: 'm/omp/@s', peers: [], counts });
    expect(b).not.toContain('xd://');
    expect(b).toContain('coral_complete');
    expect(b).toContain('Use coral_request when');
  });

  it('points omp sessions, and only them, at agent://<pid> for a same-machine omp peer', () => {
    const omp = buildBrief({ harness: 'omp', address: 'm/p/omp/@s', peers: [], counts });
    expect(omp).toContain('read agent://<pid>');
    expect(omp).toContain('agent://peers?all');
    expect(omp).toContain('Use coral_request for work that needs a result back, and for other machines, Hermes and personas.');
    expect(buildBrief({ harness: 'service', address: 'm/p/service/@s', peers: [], counts })).not.toContain('agent://');
  });

  it('tells a headless run, and only that, to stay in its turn while it needs a result', () => {
    const input = { harness: 'omp', address: 'm/p/omp/@a', peers: [], counts: { sessions: 1, machines: 1, directory: 1 } };
    const headless = buildBrief({ ...input, headless: true });
    expect(headless).toMatch(/headless run: it exits when your turn ends/);
    expect(headless).toMatch(/do not end your turn before it arrives/);
    expect(headless).not.toMatch(/waking you when you are idle/);
    expect(buildBrief(input)).not.toMatch(/headless/i);
  });

  it('tells a headless run whose requests are background jobs that they keep it open', () => {
    const jobs = buildBrief({ harness: 'omp', address: 'm/p/omp/@a', peers: [], counts, headless: true, jobs: true });
    expect(jobs).toMatch(/headless run/);
    expect(jobs).toMatch(/keeps the run open until its result arrives/);
    expect(jobs).not.toMatch(/sleep 60/);
  });

  it('omits a collision line when no peers share the directory', () => {
    const b = buildBrief({ harness: 'omp', address: 'm/omp/@s', peers: [], counts });
    expect(b).not.toMatch(/live in this directory/);
  });

  it('names the single peer sharing the directory, with its activity', () => {
    const b = buildBrief({
      harness: 'omp',
      address: 'm/omp/@s',
      peers: [{ harness: 'omp', session: 'x9', activity: 'refactoring spool' }],
      counts,
    });
    expect(b).toMatch(/live in this directory/);
    expect(b).toContain('omp/@x9');
    expect(b).toContain('refactoring spool');
  });

  it('counts and lists multiple peers sharing the directory', () => {
    const b = buildBrief({
      harness: 'omp',
      address: 'm/omp/@s',
      peers: [
        { harness: 'service', session: 'a' },
        { harness: 'omp', session: 'b' },
      ],
      counts,
    });
    expect(b).toContain('2 other sessions');
    expect(b).toContain('service/@a');
    expect(b).toContain('omp/@b');
  });

  it('surfaces the ambient bus counts', () => {
    const b = buildBrief({
      harness: 'omp',
      address: 'm/omp/@s',
      peers: [],
      counts: { sessions: 7, machines: 3, directory: 12 },
    });
    expect(b).toContain('7');
    expect(b).toContain('3');
    expect(b).toContain('12');
  });

  it("surfaces the peer's objective (title) in the collision label", () => {
    const b = buildBrief({
      harness: 'omp',
      address: 'm/omp/@s',
      peers: [{ harness: 'omp', session: 'x9', activity: 'working', title: 'Continue the handoff' }],
      counts,
    });
    expect(b).toContain('omp/@x9');
    expect(b).toContain('"Continue the handoff"');
  });

  it('frames co-presence as a heads-up with a deferred, conditioned trigger', () => {
    const b = buildBrief({
      harness: 'omp',
      address: 'm/omp/@s',
      peers: [{ harness: 'omp', session: 'x9', activity: 'idle' }],
      counts,
    });
    expect(b).toMatch(/heads-up/i);
    expect(b).toContain('before you edit files');
    expect(b).toContain('not a reason to message');
  });
});
