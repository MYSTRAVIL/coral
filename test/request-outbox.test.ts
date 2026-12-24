import { describe, expect, it } from 'vitest';
import { appendFileSync, existsSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { RequestOutbox } from '../src/daemon/request-outbox.js';
import type { RequestEnvelope, RequestEventEnvelope, RequestFailureCode } from '../src/types.js';

const at = (ms: number) => new Date(ms).toISOString();

function request(id = 'request-1', createdAt = at(1_000)): RequestEnvelope {
  return {
    id,
    kind: 'request',
    requestId: id,
    from: { machine: 'origin', harness: 'omp', session: 'sender' },
    to: { machine: 'target', harness: 'claude', scope: 'coral', session: 'worker' },
    sentAt: createdAt,
    body: 'inspect the request lifecycle',
  };
}

function event(
  requestId: string,
  eventType: RequestEventEnvelope['eventType'],
  sentAt: string,
  body = '',
  failureCode?: RequestFailureCode,
): RequestEventEnvelope {
  return {
    id: `${requestId}-${eventType}`,
    kind: 'event',
    eventType,
    requestId,
    from: { machine: 'target', harness: 'claude', session: 'worker', project: 'coral' },
    to: { machine: 'origin', harness: 'omp', scope: 'coral', session: 'sender' },
    sentAt,
    body,
    failureCode,
  };
}

const deadlines = {
  receiptTimeoutMs: 100,
  acceptanceTimeoutMs: 200,
  completionTimeoutMs: 300,
};

function freshOutbox() {
  return new RequestOutbox(mkdtempSync(join(tmpdir(), 'coral-outbox-')));
}

describe('RequestOutbox', () => {
  it('tracks receipt, acceptance, and completion with independent deadlines', () => {
    const outbox = freshOutbox();
    outbox.create(request(), deadlines);

    expect(outbox.get('request-1')).toMatchObject({ phase: 'created', deadlineAt: 1_100 });

    expect(outbox.applyEvent(event('request-1', 'receipt', at(1_050)), 1_050)).toMatchObject({
      changed: true,
      record: { phase: 'queued', queuedAt: at(1_050), deadlineAt: 1_250 },
    });
    expect(outbox.applyEvent(event('request-1', 'accepted', at(1_100)), 1_100)).toMatchObject({
      changed: true,
      record: { phase: 'accepted', acceptedAt: at(1_100), deadlineAt: 1_400 },
    });
    expect(outbox.applyEvent(event('request-1', 'completed', at(1_200), 'done'), 1_200)).toMatchObject({
      changed: true,
      record: { phase: 'completed', completedAt: at(1_200), result: 'done' },
    });
    expect(outbox.get('request-1')?.deadlineAt).toBeUndefined();
  });

  it('counts deadlines from its own clock, not from the time the target stamped', () => {
    const outbox = freshOutbox();
    outbox.create(request('skewed', at(10_000)), deadlines);
    // The target's clock is far behind, as on a Pi that has not synced its time after a power cut.
    expect(outbox.applyEvent(event('skewed', 'receipt', at(5)), 10_010).record)
      .toMatchObject({ phase: 'queued', deadlineAt: 10_010 + deadlines.acceptanceTimeoutMs });
    expect(outbox.applyEvent(event('skewed', 'accepted', at(6)), 10_020).record)
      .toMatchObject({ phase: 'accepted', deadlineAt: 10_020 + deadlines.completionTimeoutMs });
    expect(outbox.expire(10_021)).toEqual([]);
  });

  it('treats completion before acceptance as implicit acceptance', () => {
    const outbox = freshOutbox();
    outbox.create(request(), deadlines);

    const result = outbox.applyEvent(event('request-1', 'completed', at(1_080), 'fast result'), 1_080);

    expect(result).toMatchObject({
      changed: true,
      record: {
        phase: 'completed',
        acceptedAt: at(1_080),
        completedAt: at(1_080),
        result: 'fast result',
      },
    });
  });

  it('ignores duplicate and late lifecycle events after a terminal transition', () => {
    const outbox = freshOutbox();
    outbox.create(request(), deadlines);
    const completed = event('request-1', 'completed', at(1_080), 'result');
    expect(outbox.applyEvent(completed).changed).toBe(true);

    expect(outbox.applyEvent(completed).changed).toBe(false);
    expect(outbox.applyEvent(event('request-1', 'accepted', at(1_090)), 1_090).changed).toBe(false);
    expect(outbox.get('request-1')).toMatchObject({ phase: 'completed', result: 'result' });
  });

  it.each([
    ['created', 1_100, 'delivery_timeout'],
    ['queued', 1_250, 'acceptance_timeout'],
    ['accepted', 1_400, 'completion_timeout'],
  ] as const)('expires %s requests with the phase-specific failure', (phase, expiresAt, failureCode) => {
    const outbox = freshOutbox();
    outbox.create(request(), deadlines);
    if (phase === 'queued' || phase === 'accepted') {
      outbox.applyEvent(event('request-1', 'receipt', at(1_050)), 1_050);
    }
    if (phase === 'accepted') {
      outbox.applyEvent(event('request-1', 'accepted', at(1_100)), 1_100);
    }

    expect(outbox.expire(expiresAt - 1)).toEqual([]);
    expect(outbox.expire(expiresAt)).toEqual([
      expect.objectContaining({ requestId: 'request-1', phase: 'failed', failureCode }),
    ]);
    expect(outbox.expire(expiresAt + 1)).toEqual([]);
  });

  it('persists terminal and in-flight records across reconstruction', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'coral-outbox-'));
    const first = new RequestOutbox(dir);
    first.create(request('queued'), deadlines);
    first.applyEvent(event('queued', 'receipt', at(1_050)), 1_050);
    first.create(request('done'), deadlines);
    first.applyEvent(event('done', 'completed', at(1_060), 'finished'), 1_060);
    await first.flush();

    const restored = new RequestOutbox(dir);

    expect(restored.get('queued')).toMatchObject({ phase: 'queued', deadlineAt: 1_250 });
    expect(restored.get('done')).toMatchObject({ phase: 'completed', result: 'finished' });
    expect(restored.list().map(record => record.requestId).sort()).toEqual(['done', 'queued']);
  });

  it('re-owns the unfinished requests of a session that moved to a new id', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'coral-outbox-'));
    const outbox = new RequestOutbox(dir);
    outbox.create(request('open'), deadlines);
    outbox.create(request('done'), deadlines);
    outbox.applyEvent(event('done', 'completed', at(1_060), 'finished'), 1_060);

    expect(outbox.reown('omp', 'sender', 'sender-2')).toBe(1);
    await outbox.flush();

    const restored = new RequestOutbox(dir);
    expect(restored.get('open')?.from).toMatchObject({ machine: 'origin', harness: 'omp', session: 'sender-2' });
    expect(restored.get('done')?.from.session).toBe('sender');
  });

  it('migrates a legacy JSON store without losing records', () => {
    const dir = mkdtempSync(join(tmpdir(), 'coral-outbox-'));
    const source = freshOutbox();
    source.create(request('legacy-queued'), deadlines);
    source.applyEvent(event('legacy-queued', 'receipt', at(1_050)), 1_050);
    source.create(request('legacy-done'), deadlines);
    source.applyEvent(event('legacy-done', 'completed', at(1_060), 'finished'), 1_060);
    const records = source.list();
    writeFileSync(join(dir, 'request-outbox.json'), JSON.stringify({ version: 1, records }, null, 2));

    const migrated = new RequestOutbox(dir);

    expect(migrated.list()).toEqual(records);
    expect(existsSync(join(dir, 'request-outbox.json'))).toBe(false);
    expect(existsSync(join(dir, 'request-outbox.json.migrated'))).toBe(true);
    expect(new RequestOutbox(dir).list()).toEqual(records);
  });

  it('skips a torn final line and keeps the records before it', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'coral-outbox-'));
    const first = new RequestOutbox(dir);
    first.create(request('kept'), deadlines);
    first.applyEvent(event('kept', 'receipt', at(1_050)), 1_050);
    await first.flush();
    appendFileSync(join(dir, 'request-outbox.jsonl'), '{"requestId":"torn","from":{"mach');

    const restored = new RequestOutbox(dir);
    expect(restored.list().map(record => record.requestId)).toEqual(['kept']);
    expect(restored.get('kept')).toMatchObject({ phase: 'queued' });

    // Appends after the torn line still replay.
    restored.create(request('after'), deadlines);
    await restored.flush();
    expect(new RequestOutbox(dir).list().map(record => record.requestId)).toEqual(['kept', 'after']);
  });

  it('compacts the log to one line per record when reopened', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'coral-outbox-'));
    const first = new RequestOutbox(dir);
    for (const id of ['a', 'b', 'c']) {
      first.create(request(id), deadlines);
      first.applyEvent(event(id, 'receipt', at(1_050)), 1_050);
      first.applyEvent(event(id, 'accepted', at(1_060)), 1_060);
      first.applyEvent(event(id, 'completed', at(1_070), `done ${id}`), 1_070);
    }
    await first.flush();
    const logPath = join(dir, 'request-outbox.jsonl');
    const lines = (path: string) => readFileSync(path, 'utf8').split('\n').filter(Boolean);
    expect(lines(logPath)).toHaveLength(12);

    const reopened = new RequestOutbox(dir);

    expect(lines(logPath)).toHaveLength(3);
    expect(reopened.list().map(record => [record.requestId, record.phase, record.result])).toEqual([
      ['a', 'completed', 'done a'],
      ['b', 'completed', 'done b'],
      ['c', 'completed', 'done c'],
    ]);
  });
});

describe('RequestOutbox retention', () => {
  const DAY = 86_400_000;
  const NOW = Date.parse('2026-11-13T00:00:00.000Z');
  const retention = { retentionMs: 30 * DAY, now: () => NOW };
  const lines = (dir: string) => readFileSync(join(dir, 'request-outbox.jsonl'), 'utf8').split('\n').filter(Boolean);

  function finish(outbox: RequestOutbox, id: string, ageDays: number, type: 'completed' | 'failed' | 'cancelled') {
    const created = NOW - ageDays * DAY - 2_000;
    outbox.create(request(id, at(created)), deadlines);
    outbox.applyEvent(event(id, type, at(NOW - ageDays * DAY), 'x'));
  }

  it('drops terminal records past the window at startup, keeps younger ones', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'coral-outbox-'));
    const first = new RequestOutbox(dir);
    finish(first, 'completed-29d', 29, 'completed');
    finish(first, 'completed-31d', 31, 'completed');
    finish(first, 'failed-31d', 31, 'failed');
    finish(first, 'cancelled-31d', 31, 'cancelled');
    finish(first, 'cancelled-29d', 29, 'cancelled');
    await first.flush();

    const reopened = new RequestOutbox(dir, retention);

    expect(reopened.list().map(record => record.requestId).sort()).toEqual(['cancelled-29d', 'completed-29d']);
    // The log itself was compacted, so the dropped records are gone from disk too.
    expect(lines(dir).map(line => JSON.parse(line).requestId).sort()).toEqual(['cancelled-29d', 'completed-29d']);
    expect(new RequestOutbox(dir, retention).list()).toHaveLength(2);
  });

  it('never drops a non-terminal record, however old', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'coral-outbox-'));
    const first = new RequestOutbox(dir);
    const old = at(NOW - 90 * DAY);
    first.create(request('created', old), deadlines);
    first.create(request('queued', old), deadlines);
    first.applyEvent(event('queued', 'receipt', old));
    first.create(request('accepted', old), deadlines);
    first.applyEvent(event('accepted', 'accepted', old));
    await first.flush();

    const reopened = new RequestOutbox(dir, retention);

    expect(reopened.list().map(record => [record.requestId, record.phase]).sort()).toEqual([
      ['accepted', 'accepted'],
      ['created', 'created'],
      ['queued', 'queued'],
    ]);
  });

  it('keeps every record when no retention is configured', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'coral-outbox-'));
    const first = new RequestOutbox(dir);
    finish(first, 'ancient', 400, 'completed');
    await first.flush();
    expect(new RequestOutbox(dir).list().map(record => record.requestId)).toEqual(['ancient']);
  });

  it('still fires deadlines for records that are pending, including after reopening', async () => {
    const dir = mkdtempSync(join(tmpdir(), 'coral-outbox-'));
    const first = new RequestOutbox(dir);
    finish(first, 'done', 1, 'completed');
    first.create(request('no-receipt', at(1_000)), deadlines);
    first.create(request('no-accept', at(1_000)), deadlines);
    first.applyEvent(event('no-accept', 'receipt', at(1_050)), 1_050);
    first.create(request('no-complete', at(1_000)), deadlines);
    first.applyEvent(event('no-complete', 'accepted', at(1_060)), 1_060);
    first.create(request('future', at(NOW)), { ...deadlines, receiptTimeoutMs: DAY });
    await first.flush();

    const reopened = new RequestOutbox(dir, retention);
    const expired = reopened.expire(NOW);

    expect(expired.map(record => [record.requestId, record.failureCode]).sort()).toEqual([
      ['no-accept', 'acceptance_timeout'],
      ['no-complete', 'completion_timeout'],
      ['no-receipt', 'delivery_timeout'],
    ]);
    // A fired record leaves the pending set: a second sweep finds nothing, 'future' stays untouched.
    expect(reopened.expire(NOW)).toEqual([]);
    expect(reopened.get('future')?.phase).toBe('created');
    expect(reopened.expire(NOW + 2 * DAY).map(record => record.requestId)).toEqual(['future']);
  });

  it('does not sweep a record that completed before its deadline', () => {
    const outbox = freshOutbox();
    outbox.create(request('r', at(1_000)), deadlines);
    outbox.applyEvent(event('r', 'accepted', at(1_050)), 1_050);
    outbox.applyEvent(event('r', 'completed', at(1_100), 'ok'), 1_100);
    expect(outbox.expire(10_000_000)).toEqual([]);
    expect(outbox.get('r')?.phase).toBe('completed');
  });
});
