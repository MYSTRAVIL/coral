import { describe, it, expect, vi } from 'vitest';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { randomUUID } from 'node:crypto';
import { describeInt } from './helpers/broker.js';
import { startDaemon } from './helpers/daemon.js';
import { mkdtempSync, mkdirSync, readFileSync, writeFileSync, rmSync, utimesSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { CoralMqtt } from '../src/mqtt/client.js';
import { loadConfig } from '../src/config.js';
import { dirTopic, presenceTopic } from '../src/types.js';

const post = (port: number, path: string, body: unknown) =>
  fetch(`http://127.0.0.1:${port}${path}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) }).then(r => r.json());

describeInt('corald register/status/graph', () => {
  it('exposes protocol version 2 in health', async () => {
    const d = await startDaemon();
    try {
      const health = await fetch(`http://127.0.0.1:${d.port}/healthz`).then(response => response.json());
      expect(health).toEqual({ ok: true, machine: d.cfg.machine, protocolVersion: 2 });
    } finally {
      await d.stop();
    }
  });

  it('rejects the retired Claude Code harness at public boundaries', async () => {
    const d = await startDaemon();
    try {
      const register = await fetch(`http://127.0.0.1:${d.port}/register`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({ harness: 'claude', session: 'retired' }),
      });
      expect(register.status).toBe(400);
      expect(await register.json()).toMatchObject({ error: expect.stringMatching(/unsupported harness/i) });

      const request = await fetch(`http://127.0.0.1:${d.port}/request`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          to: { machine: d.cfg.machine, harness: 'claude', scope: 'coral' },
          body: 'must not spawn',
          from: { harness: 'omp', session: 'sender' },
        }),
      });
      expect(request.status).toBe(400);
      expect(await request.json()).toMatchObject({ error: expect.stringMatching(/unsupported harness/i) });

      const spawn = await fetch(`http://127.0.0.1:${d.port}/spawn`, {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify({
          to: `${d.cfg.machine}/coral/claude`,
          prompt: 'must not spawn',
        }),
      });
      expect(spawn.status).toBe(400);
      expect(await spawn.json()).toMatchObject({ error: expect.stringMatching(/bad harness/i) });
    } finally {
      await d.stop();
    }
  });

  it('registered session appears in graph, deregister removes it', async () => {
    const d = await startDaemon();
    const reg = await post(d.port, '/register', { harness: 'omp', session: 'abc12345', project: 'coral', activity: 'testing' });
    expect(reg.address).toBe(`${d.cfg.machine}/coral/omp/@abc12345`);
    expect(reg.brief).toContain('coral agent bus');
    await new Promise(r => setTimeout(r, 300)); // retained publish + mirror round-trip
    const graph = await fetch(`http://127.0.0.1:${d.port}/graph`).then(r => r.json());
    const mine = graph.status.find((s: any) => s.machine === d.cfg.machine && s.session === 'abc12345');
    expect(mine?.activity).toBe('testing');
    expect(graph.presence[d.cfg.machine]).toBe('online');
    await post(d.port, '/deregister', { harness: 'omp', session: 'abc12345' });
    await new Promise(r => setTimeout(r, 300));
    const graph2 = await fetch(`http://127.0.0.1:${d.port}/graph`).then(r => r.json());
    expect(graph2.status.find((s: any) => s.session === 'abc12345')).toBeUndefined();
    await d.stop();
  });

  it('a second session in the same cwd sees the first as a collision in its brief', async () => {
    const d = await startDaemon();
    const cwd = 'C:\\dev\\collide';
    await post(d.port, '/register', { harness: 'service', session: 'first111', cwd, activity: 'writing the parser' });
    // Different harness, same cwd — the collision worth flagging.
    const reg = await post(d.port, '/register', { harness: 'omp', session: 'second22', cwd });
    expect(reg.brief).toMatch(/live in this directory/);
    expect(reg.brief).toContain('service/@first111');
    expect(reg.brief).toContain('writing the parser');
    // A session alone in its own cwd must not see itself as a collision.
    const solo = await post(d.port, '/register', { harness: 'omp', session: 'lonely33', cwd: 'C:\\dev\\alone' });
    expect(solo.brief).not.toMatch(/live in this directory/);
    await d.stop();
  });

  it('re-asserts presence online after a broker reconnect', async () => {
    const d = await startDaemon();
    await new Promise(r => setTimeout(r, 400));
    // Simulate the LWT having fired: stomp our own presence to offline.
    const raw = await CoralMqtt.connect(d.cfg, { clientId: `stomp-${d.cfg.machine}` });
    await raw.publishRetained(presenceTopic(d.cfg.machine), 'offline');
    await new Promise(r => setTimeout(r, 300));
    let graph = await fetch(`http://127.0.0.1:${d.port}/graph`).then(r => r.json());
    expect(graph.presence[d.cfg.machine]).toBe('offline');
    // Force a reconnect; the daemon must re-assert presence online.
    d.mq.reconnect();
    await new Promise(r => setTimeout(r, 900));
    graph = await fetch(`http://127.0.0.1:${d.port}/graph`).then(r => r.json());
    expect(graph.presence[d.cfg.machine]).toBe('online');
    await raw.end();
    await d.stop();
  });

  it('auto-registers an unknown session on /status with cwd', async () => {
    const d = await startDaemon();
    // no /register call — simulates a session that predates corald (or a corald restart)
    const res = await post(d.port, '/status', {
      harness: 'omp',
      session: 'orphan01',
      title: 'Original task title',
      activity: 'lost session',
      cwd: 'C:\\somewhere\\deep',
    });
    expect(res.ok).toBe(true);
    await new Promise(r => setTimeout(r, 300));
    const graph = await fetch(`http://127.0.0.1:${d.port}/graph`).then(r => r.json());
    const mine = graph.status.find((s: any) => s.machine === d.cfg.machine && s.session === 'orphan01');
    expect(mine?.activity).toBe('lost session');
    expect(mine?.title).toBe('Original task title');
    await d.stop();
  });

  it('keeps a session with the live process that registered it', async () => {
    const d = await startDaemon();
    // A long-lived child stands in for a second terminal that resumed the same session.
    const child = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { stdio: 'ignore' });
    const exited = once(child, 'exit');
    const raw = (path: string, body: unknown) =>
      fetch(`http://127.0.0.1:${d.port}${path}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
    const ownerEntry = async () => {
      // The graph reads the broker mirror, so wait for the real retained publish round-trip.
      await new Promise(r => setTimeout(r, 300));
      const graph = await fetch(`http://127.0.0.1:${d.port}/graph`).then(r => r.json()) as {
        status: Array<{ machine: string; session: string; title?: string; activity?: string }>;
      };
      return graph.status.find(s => s.machine === d.cfg.machine && s.session === 'owned01');
    };
    try {
      const intruderPid = child.pid!;
      const owner = await post(d.port, '/register', {
        harness: 'omp', session: 'owned01', cwd: 'C:\\dev\\owned', title: 'Owner task', activity: 'working', pid: process.pid,
      });
      expect(owner.brief).toContain('coral agent bus');

      const held = await raw('/register', { harness: 'omp', session: 'owned01', cwd: 'C:\\dev\\owned', title: 'Intruder', pid: intruderPid });
      expect(held.status).toBe(409);
      expect(await held.json()).toEqual({ error: 'session held by a live process', heldBy: process.pid });
      expect(await post(d.port, '/status', {
        harness: 'omp', session: 'owned01', cwd: 'C:\\dev\\owned', title: 'Intruder', activity: 'idle', pid: intruderPid,
      })).toEqual({ ok: true, ignored: true });
      expect(await post(d.port, '/deregister', { harness: 'omp', session: 'owned01', pid: intruderPid }))
        .toEqual({ ok: true, ignored: true });
      expect(await ownerEntry()).toMatchObject({ title: 'Owner task', activity: 'working' });

      expect(await post(d.port, '/deregister', { harness: 'omp', session: 'owned01', pid: process.pid })).toEqual({ ok: true });
      expect(await ownerEntry()).toBeUndefined();

      // Once the owning process is gone, another process may take the session over.
      await post(d.port, '/register', { harness: 'omp', session: 'owned01', title: 'Child task', pid: intruderPid });
      child.kill();
      await exited;
      const takeover = await raw('/register', { harness: 'omp', session: 'owned01', title: 'Takeover', pid: process.pid });
      expect(takeover.status).toBe(200);
      expect((await takeover.json()).brief).toContain('coral agent bus');
      expect(await ownerEntry()).toMatchObject({ title: 'Takeover' });
    } finally {
      child.kill();
      await d.stop();
    }
  });

  it('refuses a request or completion naming a session another live process holds', async () => {
    const d = await startDaemon();
    // A long-lived child stands in for a second terminal that resumed the same session.
    const child = spawn(process.execPath, ['-e', 'setInterval(() => {}, 1000)'], { stdio: 'ignore' });
    const raw = (path: string, body: unknown) =>
      fetch(`http://127.0.0.1:${d.port}${path}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });
    try {
      const copyPid = child.pid!;
      await post(d.port, '/register', { harness: 'omp', session: 'held01', cwd: 'C:\\dev\\held', pid: process.pid });
      // A service persona on this machine: always online and never spawned, so only the
      // held-sender check decides the submit.
      const request = (ppid: number) => raw('/request', {
        requestId: randomUUID(), to: `${d.cfg.machine}/held-target/service`, body: 'hello', from: { harness: 'omp', session: 'held01' }, ppid,
      });

      const copy = await request(copyPid);
      expect(copy.status).toBe(409);
      expect(await copy.json()).toMatchObject({ heldBy: process.pid });
      const copyComplete = await raw('/complete', { harness: 'omp', session: 'held01', requestId: 'r1', body: 'done', ppid: copyPid });
      expect(copyComplete.status).toBe(409);

      const owner = await request(process.pid);
      expect(owner.status).toBe(200);
      expect(await owner.json()).toMatchObject({ status: 'submitted' });
      // The owner passes the check; its unknown requestId is the only problem.
      expect((await raw('/complete', { harness: 'omp', session: 'held01', requestId: 'r1', body: 'done', ppid: process.pid })).status).toBe(404);
    } finally {
      child.kill();
      await d.stop();
    }
  });

  it('publishes project dir entries, removes on rescan after deletion', async () => {
    const fixtureRoot = mkdtempSync(join(tmpdir(), 'coral-proj-'));
    const tempState = mkdtempSync(join(tmpdir(), 'coral-state-'));

    mkdirSync(join(fixtureRoot, 'proj-a'));
    writeFileSync(join(fixtureRoot, 'proj-a', 'AGENTS.md'), '# Proj A\n\nFirst substantive line here.');
    mkdirSync(join(fixtureRoot, 'proj-b'));
    writeFileSync(join(fixtureRoot, 'proj-b', '.coral.json'), JSON.stringify({ description: 'B description' }));

    const d = await startDaemon(undefined, { roots: [fixtureRoot], stateDir: tempState });
    // A project is advertised only after an agent has worked in it; register a session in each.
    await post(d.port, '/register', { harness: 'omp', session: 'sa', project: 'proj-a', cwd: join(fixtureRoot, 'proj-a') });
    await post(d.port, '/register', { harness: 'omp', session: 'sb', project: 'proj-b', cwd: join(fixtureRoot, 'proj-b') });
    await post(d.port, '/rescan', {});

    await new Promise(r => setTimeout(r, 300)); // retained publish + mirror round-trip
    const graph = await fetch(`http://127.0.0.1:${d.port}/graph`).then(r => r.json());

    const projA = graph.dir.find((e: any) => e.name === 'proj-a' && e.machine === d.cfg.machine);
    expect(projA?.description).toBe('First substantive line here.');
    expect(projA?.kind).toBe('project');

    const projB = graph.dir.find((e: any) => e.name === 'proj-b' && e.machine === d.cfg.machine);
    expect(projB?.description).toBe('B description');

    // Delete proj-b and rescan
    rmSync(join(fixtureRoot, 'proj-b'), { recursive: true, force: true });
    await post(d.port, '/rescan', {});

    await new Promise(r => setTimeout(r, 300));
    const graph2 = await fetch(`http://127.0.0.1:${d.port}/graph`).then(r => r.json());
    expect(graph2.dir.find((e: any) => e.name === 'proj-b' && e.machine === d.cfg.machine)).toBeUndefined();
    expect(graph2.dir.find((e: any) => e.name === 'proj-a' && e.machine === d.cfg.machine)).toBeDefined();

    await d.stop();
  });

  it('publishes a project icon on the retained entry, republishes on change and removal, and keeps it out of /graph', async () => {
    const fixtureRoot = mkdtempSync(join(tmpdir(), 'coral-icon-'));
    const tempState = mkdtempSync(join(tmpdir(), 'coral-state-'));
    const proj = join(fixtureRoot, 'proj-icon');
    const svgA = '<svg xmlns="http://www.w3.org/2000/svg"><circle r="4"/></svg>';
    const svgB = '<svg xmlns="http://www.w3.org/2000/svg"><rect width="4" height="4"/></svg>';
    mkdirSync(proj);
    writeFileSync(join(proj, '.coral.json'), JSON.stringify({ description: 'Has an icon.' }));
    writeFileSync(join(proj, 'icon.svg'), svgA);

    const d = await startDaemon(undefined, { roots: [fixtureRoot], stateDir: tempState });
    const watcher = await CoralMqtt.connect(d.cfg, { clientId: `icon-watch-${Date.now()}` });
    const seen: string[] = [];
    // Retained MQTT updates have no observable completion signal; wait for the publish to land.
    const settle = () => {
      const { promise, resolve } = Promise.withResolvers<void>();
      setTimeout(resolve, 400);
      return promise;
    };
    try {
      await watcher.subscribe(dirTopic(d.cfg.machine, 'project', 'proj-icon'), (_t, payload) => seen.push(payload.toString()));
      await post(d.port, '/register', { harness: 'omp', session: 's1', project: 'proj-icon', cwd: proj });
      await post(d.port, '/rescan', {});
      await settle();

      const last = () => JSON.parse(seen[seen.length - 1]);
      expect(last().icon).toEqual({ type: 'image/svg+xml', data: Buffer.from(svgA).toString('base64') });

      const graphText = await fetch(`http://127.0.0.1:${d.port}/graph`).then(r => r.text());
      expect(graphText).toContain('Has an icon.');
      expect(graphText).not.toContain(Buffer.from(svgA).toString('base64'));
      expect((JSON.parse(graphText) as { dir: { name: string }[] }).dir.find(e => e.name === 'proj-icon')).not.toHaveProperty('icon');

      // A changed icon republishes the entry on the next rescan.
      writeFileSync(join(proj, 'icon.svg'), svgB);
      utimesSync(join(proj, 'icon.svg'), new Date(), new Date(Date.now() + 5000));
      await post(d.port, '/rescan', {});
      await settle();
      expect(last().icon.data).toBe(Buffer.from(svgB).toString('base64'));

      // A removed icon republishes the entry without one.
      rmSync(join(proj, 'icon.svg'));
      await post(d.port, '/rescan', {});
      await settle();
      expect(last().description).toBe('Has an icon.');
      expect(last()).not.toHaveProperty('icon');
    } finally {
      await watcher.end();
      await d.stop();
    }
  });

  it('reaps retained hermes-profile entries this node no longer advertises', async () => {
    type DirEntry = { machine: string; kind: string; name: string };
    const d = await startDaemon();   // no Hermes API configured: this node hosts no profiles
    // Retained MQTT updates reach the daemon's mirror with no observable completion signal.
    const settle = () => {
      const { promise, resolve } = Promise.withResolvers<void>();
      setTimeout(resolve, 300);
      return promise;
    };
    const staleProfile = async () => {
      const graph: { dir: DirEntry[] } = await fetch(`http://127.0.0.1:${d.port}/graph`).then(r => r.json());
      return graph.dir.find(e => e.kind === 'hermes-profile' && e.machine === d.cfg.machine && e.name === 'wayfinder');
    };
    try {
      const raw = await CoralMqtt.connect(d.cfg, { clientId: `stale-profile-${Date.now()}` });
      await raw.publishRetained(
        dirTopic(d.cfg.machine, 'hermes-profile', 'wayfinder'),
        JSON.stringify({ description: 'Deleted profile.', path: '/gone' }),
      );
      await raw.end();
      await settle();
      expect(await staleProfile()).toBeDefined();

      await post(d.port, '/rescan', {});
      await settle();
      expect(await staleProfile()).toBeUndefined();
    } finally {
      await d.stop();
    }
  });

  it('removal-across-restart: deleted project cleared on daemon restart', async () => {
    const fixtureRoot = mkdtempSync(join(tmpdir(), 'coral-restart-'));
    const tempState = mkdtempSync(join(tmpdir(), 'coral-state-'));
    const machineName = `restart-test-${Math.random().toString(36).slice(2, 8)}`;

    mkdirSync(join(fixtureRoot, 'proj-x'));
    writeFileSync(join(fixtureRoot, 'proj-x', 'AGENTS.md'), 'Project X');
    mkdirSync(join(fixtureRoot, 'proj-y'));
    writeFileSync(join(fixtureRoot, 'proj-y', 'AGENTS.md'), 'Project Y');

    // Start daemon, publish entries
    const d1 = await startDaemon(machineName, { roots: [fixtureRoot], stateDir: tempState });
    await post(d1.port, '/register', { harness: 'omp', session: 'sx', project: 'proj-x', cwd: join(fixtureRoot, 'proj-x') });
    await post(d1.port, '/register', { harness: 'omp', session: 'sy', project: 'proj-y', cwd: join(fixtureRoot, 'proj-y') });
    await post(d1.port, '/rescan', {});
    await new Promise(r => setTimeout(r, 300));

    const graph1 = await fetch(`http://127.0.0.1:${d1.port}/graph`).then(r => r.json());
    expect(graph1.dir.find((e: any) => e.name === 'proj-x' && e.machine === d1.cfg.machine)).toBeDefined();
    expect(graph1.dir.find((e: any) => e.name === 'proj-y' && e.machine === d1.cfg.machine)).toBeDefined();

    // Stop daemon
    await d1.stop();

    // Delete proj-y while daemon is down
    rmSync(join(fixtureRoot, 'proj-y'), { recursive: true, force: true });

    // Start NEW daemon with same machine name and stateDir
    const d2 = await startDaemon(machineName, { roots: [fixtureRoot], stateDir: tempState });
    await new Promise(r => setTimeout(r, 300));

    const graph2 = await fetch(`http://127.0.0.1:${d2.port}/graph`).then(r => r.json());
    expect(graph2.dir.find((e: any) => e.name === 'proj-x' && e.machine === d2.cfg.machine)).toBeDefined();
    expect(graph2.dir.find((e: any) => e.name === 'proj-y' && e.machine === d2.cfg.machine)).toBeUndefined();

    await d2.stop();
  });

  it('clears ghost retained status on startup after unclean shutdown', async () => {
    const machineSuffix = `ghost-${Math.random().toString(36).slice(2, 8)}`;
    const machineName = `test-${machineSuffix}`; // startDaemon prepends 'test-'
    const cfg = loadConfig();

    // Publish fake retained status as if from a previous unclean shutdown
    const mqttClient = await CoralMqtt.connect(cfg, { clientId: `test-ghost-${Date.now()}` });
    const ghostTopic = `coral/v2/status/${machineName}/testproject/claude/ghost123`;
    const ghostPayload = JSON.stringify({ activity: 'ghost session', startedAt: new Date().toISOString(), updatedAt: new Date().toISOString() });
    await mqttClient.publishRetained(ghostTopic, ghostPayload);
    await mqttClient.end();

    // Give broker time to persist
    await new Promise(r => setTimeout(r, 200));

    // Start corald with the same machine name (pass suffix only, startDaemon prepends 'test-')
    const d = await startDaemon(machineSuffix);

    // Wait for startup sweep + mirror settle (longer to ensure clearing propagates)
    await new Promise(r => setTimeout(r, 1200));

    // Graph should NOT contain the ghost session
    const graph = await fetch(`http://127.0.0.1:${d.port}/graph`).then(r => r.json());
    const ghost = graph.status.find((s: any) => s.machine === machineName && s.session === 'ghost123');
    expect(ghost).toBeUndefined();

    await d.stop();
  });
});

describeInt('corald spawn', () => {
  it('starts a local spawn at submit time and rejects an unknown project', async () => {
    const project = mkdtempSync(join(tmpdir(), 'coral-spawn-proj-'));
    const fakeOmp = join(project, 'fake-omp.cjs');
    writeFileSync(fakeOmp, `const fs = require('node:fs'); fs.writeFileSync('spawned.json', JSON.stringify([...process.argv.slice(2), fs.readFileSync(0, 'utf8')]));`);
    const d = await startDaemon(undefined, { ompCmd: [process.execPath, fakeOmp], ompModel: 'test-model' });
    d.setProjectResolver(name => (name === 'proj' ? project : undefined));
    const spawn = (to: string) => fetch(`http://127.0.0.1:${d.port}/spawn`, {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify({ to, prompt: 'do the thing' }),
    });
    try {
      const missing = await spawn(`${d.cfg.machine}/nope/omp`);
      expect(missing.status).toBe(404);
      expect(await missing.json()).toEqual({ error: 'Project not found: nope' });

      const started = await spawn(`${d.cfg.machine}/proj/omp`);
      expect(started.status).toBe(200);
      const reply = await started.json() as { address: string };
      expect(reply).toMatchObject({ ok: true, status: 'started', log: expect.stringMatching(/-proj-[0-9a-f]{8}\.log$/) });
      // The run starts under the session id in its address, so the caller can reach it on the bus.
      const session = reply.address.match(new RegExp(`^${d.cfg.machine}/proj/omp/@([0-9a-f-]{36})$`))?.[1];
      expect(session).toBeDefined();
      await vi.waitFor(() => {
        const argv = JSON.parse(readFileSync(join(project, 'spawned.json'), 'utf8')) as string[];
        expect(argv).toEqual(expect.arrayContaining(['-p', '--model', 'test-model']));
        expect(argv[argv.indexOf('--session-id') + 1]).toBe(session);
        expect(argv.at(-1)).toBe('do the thing');
      }, { timeout: 5_000, interval: 50 });
    } finally {
      await d.stop();
      rmSync(project, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
    }
  });
});
