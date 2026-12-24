import { beforeAll, describe, expect, it } from 'vitest';
import { execFile } from 'node:child_process';
import { promisify } from 'node:util';
import { describeInt } from './helpers/broker.js';
import { startDaemon } from './helpers/daemon.js';
import { buildFor } from './helpers/build.js';
import { makeServer } from '../src/daemon/http.js';
import type { AddressInfo } from 'node:net';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const execFileAsync = promisify(execFile);
let cli = '';

const post = (port: number, path: string, body: unknown) =>
  fetch(`http://127.0.0.1:${port}${path}`, {
    method: 'POST',
    headers: { 'Content-Type': 'application/json' },
    body: JSON.stringify(body),
  }).then(response => response.json());

async function runCli(apiUrl: string, args: string[]) {
  return execFileAsync(process.execPath, [cli, ...args], {
    env: { ...process.env, CORAL_HTTP: apiUrl },
  });
}

describeInt('coral CLI', () => {
  beforeAll(async () => {
    cli = join(await buildFor('cli'), 'cli.js');
  }, 120_000);

  it('renders the graph with online state', async () => {
    const daemon = await startDaemon();
    try {
      await new Promise(resolveWait => setTimeout(resolveWait, 300));
      const { stdout } = await runCli(`http://127.0.0.1:${daemon.port}`, ['graph']);
      expect(stdout).toContain(daemon.cfg.machine);
      expect(stdout).toContain('● online');
    } finally {
      await daemon.stop();
    }
  });

  it('submits a request immediately and exposes it through outbox diagnostics', async () => {
    const daemon = await startDaemon();
    const apiUrl = `http://127.0.0.1:${daemon.port}`;
    try {
      await post(daemon.port, '/register', {
        harness: 'omp', session: 'worker', project: 'test', activity: 'idle',
      });
      const { stdout } = await runCli(apiUrl, [
        'request',
        `${daemon.cfg.machine}/test/omp/@worker`,
        'inspect',
        'the',
        'lifecycle',
        '--harness', 'omp',
        '--session', 'sender',
      ]);
      const submitted = JSON.parse(stdout) as { requestId: string; status: string };
      expect(submitted).toMatchObject({ status: 'submitted' });
      expect(submitted.requestId).toEqual(expect.any(String));

      const { stdout: outboxStdout } = await runCli(apiUrl, ['outbox', submitted.requestId]);
      const outbox = JSON.parse(outboxStdout) as { requests: Array<{ requestId: string; phase: string }> };
      expect(outbox.requests).toContainEqual(expect.objectContaining({
        requestId: submitted.requestId,
        phase: expect.stringMatching(/queued|received/),
      }));
    } finally {
      await daemon.stop();
    }
  });

  it('accepts and completes a delivered request by requestId', async () => {
    const daemon = await startDaemon();
    const apiUrl = `http://127.0.0.1:${daemon.port}`;
    try {
      await post(daemon.port, '/register', {
        harness: 'omp', session: 'worker', project: 'test', activity: 'idle',
      });
      const { stdout } = await runCli(apiUrl, [
        'request', `${daemon.cfg.machine}/test/omp/@worker`, 'do', 'the', 'work',
        '--harness', 'omp', '--session', 'sender',
      ]);
      const { requestId } = JSON.parse(stdout) as { requestId: string };
      await expect.poll(async () => {
        const response = await fetch(`${apiUrl}/inbox?harness=omp&session=worker`);
        const inbox = await response.json() as { items: Array<{ envelope: { requestId?: string } }> };
        return inbox.items.some(item => item.envelope.requestId === requestId);
      }).toBe(true);

      const accepted = await runCli(apiUrl, ['accept', requestId, '--harness', 'omp', '--session', 'worker']);
      expect(JSON.parse(accepted.stdout)).toMatchObject({ ok: true, requestId });
      const completed = await runCli(apiUrl, [
        'complete', requestId, 'finished', 'cleanly', '--harness', 'omp', '--session', 'worker',
      ]);
      expect(JSON.parse(completed.stdout)).toEqual({ ok: true, requestId });
    } finally {
      await daemon.stop();
    }
  });

  it('rejects a nonnumeric recv wait', async () => {
    const daemon = await startDaemon();
    try {
      await expect(runCli(`http://127.0.0.1:${daemon.port}`, ['recv', '--wait', 'xyz']))
        .rejects.toMatchObject({ stderr: expect.stringMatching(/numeric/i) });
    } finally {
      await daemon.stop();
    }
  });
});

describeInt('coral CLI surface (audit F18)', () => {
  const fail = (promise: Promise<unknown>) => promise.then(
    () => { throw new Error('expected the CLI to exit nonzero'); },
    (error: { code?: number; stdout: string; stderr: string }) => error,
  );

  it.each([[[]], [['help']], [['--help']]])('prints usage and exits 0 for %j', async args => {
    const { stdout } = await runCli('http://127.0.0.1:1', args);
    expect(stdout).toMatch(/^Usage: coral <verb>/);
    for (const verb of ['graph', 'request', 'complete', 'outbox', 'spawn']) expect(stdout).toContain(verb);
    expect(stdout).toMatch(/--harness \(default: omp/);
  });

  it('prints usage to stderr and exits 1 for an unknown verb', async () => {
    const error = await fail(runCli('http://127.0.0.1:1', ['frobnicate']));
    expect(error.code).toBe(1);
    expect(error.stderr).toContain('Unknown verb: frobnicate');
    expect(error.stderr).toContain('Usage: coral <verb>');
    expect(error.stdout).toBe('');
  });

  it('shows title, activity, and a short session id in graph', async () => {
    const daemon = await startDaemon();
    const apiUrl = `http://127.0.0.1:${daemon.port}`;
    try {
      await post(daemon.port, '/register', {
        harness: 'omp', session: 'abcdefghijklmnop', project: 'proj', title: 'Fix the parser', activity: 'running tests',
      });
      await expect.poll(async () => (await runCli(apiUrl, ['graph'])).stdout).toContain('Fix the parser');
      const { stdout } = await runCli(apiUrl, ['graph']);
      expect(stdout).toContain('@abcdefgh "Fix the parser" running tests');
      expect(stdout).not.toContain('abcdefghi');
    } finally {
      await daemon.stop();
    }
  });

  it('lists open requests compactly by default and every record with --all or --json', async () => {
    const daemon = await startDaemon();
    const apiUrl = `http://127.0.0.1:${daemon.port}`;
    try {
      await post(daemon.port, '/register', { harness: 'omp', session: 'worker', project: 'test', activity: 'idle' });
      const submit = async (body: string) => (JSON.parse((await runCli(apiUrl, [
        'request', `${daemon.cfg.machine}/test/omp/@worker`, body, '--harness', 'omp', '--session', 'sender',
      ])).stdout) as { requestId: string }).requestId;
      const done = await submit('finish me');
      const open = await submit('still open');
      await expect.poll(async () => {
        const inbox = await fetch(`${apiUrl}/inbox?harness=omp&session=worker`).then(r => r.json()) as { items: unknown[] };
        return inbox.items.length;
      }).toBe(2);
      await runCli(apiUrl, ['accept', done, '--harness', 'omp', '--session', 'worker']);
      // No identity flags: corald finds the worker by requestId.
      const completed = await runCli(apiUrl, ['complete', done, 'all good']);
      expect(JSON.parse(completed.stdout)).toEqual({ ok: true, requestId: done });

      const view = (await runCli(apiUrl, ['outbox'])).stdout.trim().split('\n');
      expect(view).toHaveLength(1);
      expect(view[0]).toContain(open);
      expect(view[0]).toContain(`${daemon.cfg.machine}/test/omp/@worker`);
      expect(view[0]).toContain('still open');
      expect(view[0]).not.toContain('{');

      const all = (await runCli(apiUrl, ['outbox', '--all'])).stdout.trim().split('\n');
      expect(all).toHaveLength(2);
      expect(all.find(line => line.includes(done))).toContain('completed');

      const json = JSON.parse((await runCli(apiUrl, ['outbox', '--all', '--json'])).stdout) as { requests: Array<{ requestId: string }> };
      expect(json.requests.map(r => r.requestId).sort()).toEqual([done, open].sort());
      const openJson = JSON.parse((await runCli(apiUrl, ['outbox', '--json'])).stdout) as { requests: Array<{ requestId: string }> };
      expect(openJson.requests.map(r => r.requestId)).toEqual([open]);
      const one = JSON.parse((await runCli(apiUrl, ['outbox', done])).stdout) as { requests: Array<{ requestId: string; phase: string }> };
      expect(one.requests).toMatchObject([{ requestId: done, phase: 'completed' }]);
    } finally {
      await daemon.stop();
    }
  });

  it('prints the bus address, pid and log path for a local spawn', async () => {
    const project = mkdtempSync(join(tmpdir(), 'coral-cli-spawn-'));
    const fakeOmp = join(project, 'fake-omp.cjs');
    writeFileSync(fakeOmp, "require('node:fs').writeFileSync('spawned.json', '[]');");
    const daemon = await startDaemon(undefined, { ompCmd: [process.execPath, fakeOmp], ompModel: 'test-model' });
    daemon.setProjectResolver(name => (name === 'proj' ? project : undefined));
    try {
      const { stdout } = await runCli(`http://127.0.0.1:${daemon.port}`, ['spawn', `${daemon.cfg.machine}/proj/omp`, 'do', 'it']);
      expect(stdout).toMatch(new RegExp(`^started address=${daemon.cfg.machine}/proj/omp/@[0-9a-f-]{36} pid=(\\d+|unknown) log=\\S+`));
      await expect.poll(() => existsSync(join(project, 'spawned.json')), { timeout: 5_000 }).toBe(true);
    } finally {
      await daemon.stop();
      rmSync(project, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
    }
  });

  it('prints the requestId for a remote spawn and names the sender (U-5)', async () => {
    // corald's remote reply (contract C2), served by a stub so the CLI is tested on its own.
    const received: unknown[] = [];
    const stub = makeServer({
      'POST /spawn': body => {
        received.push(body);
        return { status: 'submitted', requestId: 'req-remote-1' };
      },
    });
    await new Promise<void>(done => stub.listen(0, '127.0.0.1', done));
    try {
      const { port } = stub.address() as AddressInfo;
      const { stdout } = await runCli(`http://127.0.0.1:${port}`, ['spawn', 'other/proj/omp', 'do', 'it', '--session', 'sender']);
      expect(stdout).toContain('requestId=req-remote-1');
      expect(stdout).not.toContain('undefined');
      // Without a sender, the run's lifecycle events would land in an inbox nobody reads.
      expect(received).toEqual([{ to: 'other/proj/omp', prompt: 'do it', from: { harness: 'omp', session: 'sender' } }]);
    } finally {
      stub.close();
    }
  });
});
