import { afterAll, beforeEach, describe, expect, it } from 'vitest';
import { spawn, spawnSync } from 'node:child_process';
import { createServer } from 'node:http';
import { mkdirSync, mkdtempSync, readFileSync, readdirSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const script = resolve(dirname(fileURLToPath(import.meta.url)), '..', 'scripts', 'purge-state.mjs');
// A closed port: nothing answers, so --apply is allowed.
const DOWN_URL = 'http://127.0.0.1:9/healthz';
const roots: string[] = [];
afterAll(() => {
  for (const dir of roots) rmSync(dir, { recursive: true, force: true });
});

const item = (kind: string, id: string) => ({ envelope: { id, kind, requestId: id }, receivedAt: '2026-09-20T00:00:00Z' });
const spoolFile = (targetKey: string, items: unknown[], terminalRequests: Record<string, string> = {}) =>
  JSON.stringify({ targetKey, items, terminalRequests }, null, 2);
const outboxRecord = (requestId: string, from: string, to: string, phase = 'completed') =>
  JSON.stringify({ requestId, from: { machine: from }, to: { machine: to }, phase });

/** Every file under the dir with its content, for before/after comparison. */
function snapshot(dir: string): Record<string, string> {
  const out: Record<string, string> = {};
  const walk = (current: string): void => {
    for (const entry of readdirSync(current, { withFileTypes: true })) {
      const path = join(current, entry.name);
      if (entry.isDirectory()) walk(path);
      else out[path.slice(dir.length + 1).replaceAll('\\', '/')] = readFileSync(path, 'utf8');
    }
  };
  walk(dir);
  return out;
}

function run(stateDir: string, ...args: string[]) {
  const result = spawnSync(process.execPath, [script, '--state-dir', stateDir, ...args], { encoding: 'utf8' });
  return { status: result.status, stdout: result.stdout, stderr: result.stderr };
}

let stateDir: string;
beforeEach(() => {
  stateDir = mkdtempSync(join(tmpdir(), 'coral-purge-'));
  roots.push(stateDir);
  mkdirSync(join(stateDir, 'spool'));
  const spool = (name: string, content: string) => writeFileSync(join(stateDir, 'spool', name), content);
  spool('claude_abc.json', spoolFile('claude:abc', [item('request', 'r-claude')]));
  spool('omp_mixed.json', spoolFile('omp:mixed', [item('ask', 'a1'), item('reply', 'a2'), item('message', 'a3'), item('request', 'keep-me')]));
  spool('omp_legacy-only.json', spoolFile('omp:legacy-only', [item('ask', 'b1'), item('message', 'b2')]));
  spool('omp_legacy-tombstones.json', spoolFile('omp:legacy-tombstones', [item('ask', 'c1')], { 'old-req': 'completed' }));
  spool('omp_clean.json', spoolFile('omp:clean', [item('request', 'clean-1'), item('event', 'clean-2')]));
  writeFileSync(join(stateDir, 'request-outbox.jsonl'), [
    outboxRecord('t-from', 'test-abc', 'desktop'),
    outboxRecord('t-to', 'desktop', 'test-xyz'),
    outboxRecord('t-early', 'desktop', 'pi', 'created'),
    outboxRecord('real', 'desktop', 'pi'),
    outboxRecord('t-early', 'desktop', 'test-late', 'failed'),
    '{"requestId":"torn","from":{"mach',
  ].join('\n') + '\n');
  writeFileSync(join(stateDir, 'request-outbox.json.migrated'), '{}');
  writeFileSync(join(stateDir, 'corald.log.20260921'), '');
  writeFileSync(join(stateDir, 'corald.log.20260925'), 'real log lines');
  writeFileSync(join(stateDir, 'corald.log.20261001'), '');
  writeFileSync(join(stateDir, 'corald.log'), '');
});

describe('purge-state.mjs', () => {
  it('lists the purge in a dry run and changes nothing', () => {
    const before = snapshot(stateDir);
    const { status, stdout } = run(stateDir);

    expect(status).toBe(0);
    expect(snapshot(stateDir)).toEqual(before);
    expect(stdout).toContain('Dry run');
    expect(stdout).toContain('claude_abc.json');
    expect(stdout).toContain('omp_mixed.json');
    expect(stdout).toContain('omp_legacy-only.json');
    expect(stdout).toContain('omp_legacy-tombstones.json');
    for (const id of ['t-from', 't-to', 't-early']) expect(stdout).toContain(`outbox record ${id}`);
    expect(stdout).not.toContain('outbox record real');
    expect(stdout).toContain('request-outbox.json.migrated');
    expect(stdout).toContain('corald.log.20260921');
    expect(stdout).not.toContain('omp_clean.json');
    expect(stdout).not.toContain('corald.log.20260925');
    expect(stdout).not.toContain('corald.log.20261001');
  });

  it('--apply removes exactly the listed items', () => {
    const before = snapshot(stateDir);
    const { status } = run(stateDir, '--apply', '--health-url', DOWN_URL);
    const after = snapshot(stateDir);

    expect(status).toBe(0);
    const removed = Object.keys(before).filter(name => !(name in after)).sort();
    expect(removed).toEqual([
      'corald.log.20260921',
      'request-outbox.json.migrated',
      'spool/claude_abc.json',
      'spool/omp_legacy-only.json',
    ]);
    // Files that stay: the mixed file loses only its legacy items; a file holding tombstones
    // keeps them; untouched files are byte-identical.
    const mixed = JSON.parse(after['spool/omp_mixed.json']);
    expect(mixed.items.map((i: { envelope: { id: string } }) => i.envelope.id)).toEqual(['keep-me']);
    expect(JSON.parse(after['spool/omp_legacy-tombstones.json'])).toMatchObject({ items: [], terminalRequests: { 'old-req': 'completed' } });
    for (const name of ['spool/omp_clean.json', 'corald.log.20260925', 'corald.log.20261001', 'corald.log']) {
      expect(after[name]).toBe(before[name]);
    }
    // Outbox: only the real record and the unreadable torn line survive.
    const outboxLines = after['request-outbox.jsonl'].split('\n').filter(Boolean);
    expect(outboxLines).toEqual([outboxRecord('real', 'desktop', 'pi'), '{"requestId":"torn","from":{"mach']);
  });

  it('refuses --apply while corald answers /healthz', async () => {
    const server = createServer((_req, res) => { res.end('{"ok":true}'); });
    const listening = Promise.withResolvers<void>();
    server.listen(0, '127.0.0.1', () => listening.resolve());
    await listening.promise;
    const { port } = server.address() as { port: number };
    const before = snapshot(stateDir);
    try {
      // spawnSync would block the event loop that serves the health check.
      const closed = Promise.withResolvers<number | null>();
      const child = spawn(process.execPath, [script, '--state-dir', stateDir, '--apply', '--health-url', `http://127.0.0.1:${port}/healthz`]);
      let stderr = '';
      child.stderr.on('data', chunk => { stderr += chunk; });
      child.on('close', code => closed.resolve(code));
      const status = await closed.promise;

      expect(status).not.toBe(0);
      expect(stderr).toContain('refusing --apply');
      expect(snapshot(stateDir)).toEqual(before);
    } finally {
      server.close();
    }
  });
});
