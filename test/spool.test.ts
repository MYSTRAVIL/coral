import { describe, it, expect } from 'vitest';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Spool, type SpoolItem } from '../src/daemon/spool.js';
import type { RequestEnvelope, RequestEventEnvelope } from '../src/types.js';

const DAY_MS = 24 * 60 * 60 * 1000;

const eventItem = (id: string, requestId = `request-for-${id}`): SpoolItem => ({
  envelope: {
    id,
    kind: 'event',
    eventType: 'completed',
    requestId,
    body: 'done',
    sentAt: new Date().toISOString(),
    from: { machine: 'target', harness: 'omp', session: 'worker' },
    to: { machine: 'origin', harness: 'omp', session: 'sender' },
  } satisfies RequestEventEnvelope,
  receivedAt: new Date().toISOString(),
});

const requestItem = (requestId: string): SpoolItem => ({
  envelope: {
    id: requestId,
    kind: 'request',
    requestId,
    body: 'do work',
    sentAt: new Date().toISOString(),
    from: { machine: 'origin', harness: 'omp', session: 'sender' },
    to: { machine: 'target', harness: 'omp', session: 'worker' },
  } satisfies RequestEnvelope,
  receivedAt: new Date().toISOString(),
  eventTopic: `coral/v2/event/origin/${requestId}`,
});

function spoolDir(): string {
  return mkdtempSync(join(tmpdir(), 'coral-'));
}

function writeSpoolFile(dir: string, name: string, content: unknown): string {
  mkdirSync(join(dir, 'spool'), { recursive: true });
  const path = join(dir, 'spool', name);
  writeFileSync(path, JSON.stringify(content));
  return path;
}

describe('Spool', () => {
  it('returns pending items on every read until an event is acked or a request accepted', () => {
    const dir = spoolDir();
    const spool = new Spool(dir);
    spool.append('omp:worker', eventItem('event-1'));
    spool.append('omp:worker', requestItem('request-1'));

    const ids = () => spool.pending('omp:worker').map(item => item.envelope.id);
    expect(ids()).toEqual(['event-1', 'request-1']);
    expect(ids()).toEqual(['event-1', 'request-1']);

    spool.ack('omp:worker', ['event-1']);
    spool.acceptRequest('omp:worker', 'request-1');
    expect(ids()).toEqual([]);
    // The accepted request stays for completion; only /complete, failure, or cancel removes it.
    expect(spool.findByRequestId('omp:worker', 'request-1')?.acceptedAt).toBeDefined();
    expect(new Spool(dir).pending('omp:worker')).toEqual([]);
  });

  it('never removes a request through ack', () => {
    const spool = new Spool(spoolDir());
    spool.append('omp:worker', requestItem('request-1'));
    spool.ack('omp:worker', ['request-1']);
    expect(spool.pending('omp:worker').map(item => item.envelope.id)).toEqual(['request-1']);
  });

  it('loads a spool file written with the retired delivered flag', () => {
    const dir = spoolDir();
    const stored = writeSpoolFile(dir, 'omp_worker.json', {
      targetKey: 'omp:worker',
      items: [
        { ...eventItem('event-1'), delivered: true },
        { ...requestItem('unaccepted'), delivered: true },
        { ...requestItem('accepted'), delivered: true, acceptedAt: '2026-11-13T10:00:00.000Z' },
      ],
      terminalRequests: {},
    });

    const spool = new Spool(dir);
    expect(spool.pending('omp:worker').map(item => item.envelope.id)).toEqual(['event-1', 'unaccepted']);
    expect(spool.findByRequestId('omp:worker', 'accepted')?.acceptedAt).toBe('2026-11-13T10:00:00.000Z');
    expect(readFileSync(stored, 'utf8')).not.toContain('delivered');
  });

  it('accepts a request idempotently and keeps it available for completion', () => {
    const spool = new Spool(spoolDir());
    spool.append('omp:worker', requestItem('request-1'));

    const first = spool.acceptRequest('omp:worker', 'request-1', '2026-09-20T10:00:00.000Z');
    const second = spool.acceptRequest('omp:worker', 'request-1', '2026-09-20T10:01:00.000Z');

    expect(first?.acceptedAt).toBe('2026-09-20T10:00:00.000Z');
    expect(second?.acceptedAt).toBe('2026-09-20T10:00:00.000Z');
    expect(spool.findByRequestId('omp:worker', 'request-1')?.eventTopic).toContain('/request-1');
  });

  it('discovers a persisted request target by harness and requestId after restart', () => {
    const dir = spoolDir();
    const spool = new Spool(dir);
    spool.append('omp:worker', requestItem('request-1'));
    spool.acceptRequest('omp:worker', 'request-1');

    const restored = new Spool(dir);
    expect(restored.findTargetKeyByRequestId('omp', 'request-1')).toBe('omp:worker');
    expect(restored.findTargetKeyByRequestId('hermes', 'request-1')).toBeUndefined();
  });

  it('sets a damaged spool file aside and starts its target with an empty store', () => {
    const dir = spoolDir();
    writeSpoolFile(dir, 'omp_broken.json', {});
    const damaged = join(dir, 'spool', 'omp_worker.json');
    writeFileSync(damaged, Buffer.alloc(300));
    writeSpoolFile(dir, 'omp__.json', { targetKey: 'omp:*', items: [{ acceptedAt: 'no envelope' }] });
    const spool = new Spool(dir);
    expect(spool.pending('omp:worker')).toEqual([]);
    expect(spool.acceptedRequests('omp:*')).toEqual([]);
    expect(readFileSync(`${damaged}.corrupt`)).toEqual(Buffer.alloc(300));
    expect(existsSync(join(dir, 'spool', 'omp__.json.corrupt'))).toBe(true);
    // The target works again, now and after the next restart.
    spool.append('omp:worker', requestItem('request-1'));
    expect(new Spool(dir).findTargetKeyByRequestId('omp', 'request-1')).toBe('omp:worker');
  });

  it('drops unread events past the retention at startup, and no request', () => {
    const dir = spoolDir();
    const old = new Date(Date.now() - 31 * DAY_MS).toISOString();
    const first = new Spool(dir);
    first.append('omp:ended', { ...eventItem('old-event'), receivedAt: old });
    first.append('omp:worker', { ...eventItem('old-event-2'), receivedAt: old });
    first.append('omp:worker', eventItem('new-event'));
    first.append('omp:worker', { ...requestItem('old-request'), receivedAt: old });

    const spool = new Spool(dir, { eventRetentionMs: 30 * DAY_MS });
    expect(spool.pending('omp:worker').map(item => item.envelope.id)).toEqual(['new-event', 'old-request']);
    expect(spool.targetKeys()).toEqual(['omp:worker']);
    expect(existsSync(join(dir, 'spool', 'omp_ended.json'))).toBe(false);
  });

  it('removes only accepted requests on completion', () => {
    const spool = new Spool(spoolDir());
    spool.append('omp:worker', requestItem('request-1'));
    expect(spool.completeRequest('omp:worker', 'request-1')).toBeUndefined();

    spool.acceptRequest('omp:worker', 'request-1', '2026-09-20T10:00:00.000Z');
    expect(spool.completeRequest('omp:worker', 'request-1')?.envelope.id).toBe('request-1');
    expect(spool.findByRequestId('omp:worker', 'request-1')).toBeUndefined();
    expect(spool.terminalRequest('omp:worker', 'request-1')?.state).toBe('completed');
  });

  it('cancels unaccepted requests but preserves accepted work', () => {
    const spool = new Spool(spoolDir());
    spool.append('omp:worker', requestItem('unaccepted'));
    spool.append('omp:worker', requestItem('accepted'));
    spool.acceptRequest('omp:worker', 'accepted', '2026-09-20T10:00:00.000Z');

    expect(spool.cancelUnaccepted('omp:worker', 'unaccepted', 'deadline passed')).toBe(true);
    expect(spool.cancelUnaccepted('omp:worker', 'accepted')).toBe(false);
    expect(spool.findByRequestId('omp:worker', 'unaccepted')).toBeUndefined();
    expect(spool.terminalRequest('omp:worker', 'unaccepted')).toMatchObject({ state: 'cancelled', reason: 'deadline passed' });
    expect(spool.findByRequestId('omp:worker', 'accepted')).toBeDefined();
  });

  it('cancels an accepted request with its reason', () => {
    const dir = spoolDir();
    const spool = new Spool(dir);
    spool.append('omp:worker', requestItem('unaccepted'));
    spool.append('omp:worker', requestItem('accepted'));
    spool.acceptRequest('omp:worker', 'accepted');

    expect(spool.cancelAccepted('omp:worker', 'unaccepted', 'too late')).toBeUndefined();
    expect(spool.cancelAccepted('omp:worker', 'accepted', 'too late')?.envelope.id).toBe('accepted');
    expect(spool.findByRequestId('omp:worker', 'accepted')).toBeUndefined();
    expect(new Spool(dir).terminalRequest('omp:worker', 'accepted')).toMatchObject({ state: 'cancelled', reason: 'too late' });
    // A late MQTT redelivery of the cancelled request is rejected.
    expect(spool.append('omp:worker', requestItem('accepted'))).toBe(false);
  });

  it('deduplicates request redelivery by requestId', () => {
    const spool = new Spool(spoolDir());
    expect(spool.append('omp:worker', requestItem('request-1'))).toBe(true);
    expect(spool.append('omp:worker', requestItem('request-1'))).toBe(false);

    expect(spool.pending('omp:worker')).toHaveLength(1);
  });

  it('persists terminal request IDs and rejects late MQTT redelivery', () => {
    const dir = spoolDir();
    const spool = new Spool(dir);
    spool.append('omp:worker', requestItem('request-1'));
    spool.acceptRequest('omp:worker', 'request-1', '2026-09-20T10:00:00.000Z');
    spool.completeRequest('omp:worker', 'request-1');

    const restored = new Spool(dir);
    expect(restored.terminalRequest('omp:worker', 'request-1')).toMatchObject({ state: 'completed', at: expect.any(String) });
    restored.append('omp:worker', requestItem('request-1'));
    expect(restored.pending('omp:worker')).toEqual([]);
  });

  it('persists failed request IDs and rejects late MQTT redelivery', () => {
    const dir = spoolDir();
    const spool = new Spool(dir);
    spool.append('hermes:*', requestItem('request-1'));
    spool.acceptRequest('hermes:*', 'request-1');
    expect(spool.failRequest('hermes:*', 'request-1')?.envelope.id).toBe('request-1');

    const restored = new Spool(dir);
    expect(restored.terminalRequest('hermes:*', 'request-1')?.state).toBe('failed');
    restored.append('hermes:*', requestItem('request-1'));
    expect(restored.pending('hermes:*')).toEqual([]);
  });

  it('stamps legacy tombstones and drops tombstones older than 30 days at startup', () => {
    const dir = spoolDir();
    const now = Date.now();
    const stored = writeSpoolFile(dir, 'omp_worker.json', {
      targetKey: 'omp:worker',
      items: [],
      terminalRequests: {
        legacy: 'completed',
        recent: { state: 'failed', at: new Date(now - 29 * DAY_MS).toISOString() },
        expired: { state: 'cancelled', at: new Date(now - 31 * DAY_MS).toISOString(), reason: 'old' },
      },
    });
    const emptied = writeSpoolFile(dir, 'omp_gone.json', {
      targetKey: 'omp:gone',
      items: [],
      terminalRequests: { expired: { state: 'completed', at: new Date(now - 40 * DAY_MS).toISOString() } },
    });

    const spool = new Spool(dir);
    expect(spool.terminalRequest('omp:worker', 'legacy')).toMatchObject({ state: 'completed', at: expect.any(String) });
    expect(Date.parse(spool.terminalRequest('omp:worker', 'legacy')!.at)).toBeGreaterThanOrEqual(now);
    expect(spool.terminalRequest('omp:worker', 'recent')?.state).toBe('failed');
    expect(spool.terminalRequest('omp:worker', 'expired')).toBeUndefined();
    const persisted = JSON.parse(readFileSync(stored, 'utf8')) as { terminalRequests: Record<string, unknown> };
    expect(Object.keys(persisted.terminalRequests).sort()).toEqual(['legacy', 'recent']);
    expect(persisted.terminalRequests.legacy).toMatchObject({ state: 'completed' });
    expect(existsSync(emptied)).toBe(false);
  });

  it('moves every item and tombstone of a session to its new id', () => {
    const dir = spoolDir();
    const spool = new Spool(dir);
    spool.append('omp:old', requestItem('pending'));
    spool.append('omp:old', requestItem('accepted'));
    spool.acceptRequest('omp:old', 'accepted');
    spool.append('omp:old', requestItem('done'));
    spool.acceptRequest('omp:old', 'done');
    spool.completeRequest('omp:old', 'done');
    spool.append('omp:old', eventItem('event-1'));
    spool.append('omp:new', eventItem('event-2'));

    expect(spool.moveAll('omp:old', 'omp:new')).toBe(3);

    expect(spool.pending('omp:old')).toEqual([]);
    expect(spool.terminalRequest('omp:old', 'done')).toBeUndefined();
    const restored = new Spool(dir);
    expect(restored.pending('omp:new').map(item => item.envelope.id)).toEqual(['event-2', 'pending', 'event-1']);
    expect(restored.findByRequestId('omp:new', 'accepted')?.acceptedAt).toBeDefined();
    expect(restored.terminalRequest('omp:new', 'done')?.state).toBe('completed');
    expect(restored.findTargetKeyByRequestId('omp', 'accepted')).toBe('omp:new');
    expect(existsSync(join(dir, 'spool', 'omp_old.json'))).toBe(false);
  });

  it('fails every request of an ended session and drops its events', () => {
    const dir = spoolDir();
    const spool = new Spool(dir);
    spool.append('omp:worker', requestItem('pending'));
    spool.append('omp:worker', requestItem('accepted'));
    spool.acceptRequest('omp:worker', 'accepted');
    spool.append('omp:worker', eventItem('event-1'));

    expect(spool.failSession('omp:worker').map(item => item.envelope.id)).toEqual(['pending', 'accepted']);

    const restored = new Spool(dir);
    expect(restored.pending('omp:worker')).toEqual([]);
    expect(restored.findByRequestId('omp:worker', 'accepted')).toBeUndefined();
    expect(restored.terminalRequest('omp:worker', 'pending')?.state).toBe('failed');
    expect(restored.terminalRequest('omp:worker', 'accepted')?.state).toBe('failed');
    expect(restored.failSession('omp:worker')).toEqual([]);
  });

  it('lists the accepted requests of a target', () => {
    const spool = new Spool(spoolDir());
    spool.append('omp:*', requestItem('waiting'));
    spool.append('omp:*', requestItem('running'));
    spool.acceptRequest('omp:*', 'running');
    expect(spool.acceptedRequests('omp:*').map(item => item.envelope.id)).toEqual(['running']);
  });
});
