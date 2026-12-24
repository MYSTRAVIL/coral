import { afterAll, expect, it } from 'vitest';
import { existsSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from 'node:fs';
import { homedir, tmpdir } from 'node:os';
import { join } from 'node:path';
import { describeInt } from './helpers/broker.js';
import { startDaemon } from './helpers/daemon.js';

const cleanup: string[] = [];
afterAll(() => {
  for (const dir of cleanup) rmSync(dir, { recursive: true, force: true });
});

function knownProjects(stateDir: string): Record<string, unknown> {
  const file = join(stateDir, 'known-projects.json');
  return existsSync(file) ? JSON.parse(readFileSync(file, 'utf8')) : {};
}

describeInt('test daemon isolation from the real OMP sessions', () => {
  it('seeds its directory from the configured home, never from the real ~/.omp/agent/sessions', async () => {
    // The fixture lives under the real home so the project resolver accepts it, but the daemon
    // is only pointed at it through `home`.
    const home = mkdtempSync(join(homedir(), '.coral-isolation-'));
    cleanup.push(home);
    const project = join(home, 'Projects', 'isolation-fixture');
    mkdirSync(project, { recursive: true });
    const bucket = join(home, '.omp', 'agent', 'sessions', '-Projects-isolation-fixture');
    mkdirSync(bucket, { recursive: true });
    writeFileSync(join(bucket, 's.jsonl'), `${JSON.stringify({ type: 'session', cwd: project })}\n`);

    const seeded = await startDaemon(undefined, { home, roots: [join(home, 'Projects')] });
    const isolated = await startDaemon();
    try {
      expect(Object.keys(knownProjects(seeded.cfg.stateDir))).toEqual(['isolation-fixture']);
      // The default helper home is an empty temp dir: nothing from the real sessions store.
      expect(isolated.cfg.home).not.toBe(homedir());
      expect(knownProjects(isolated.cfg.stateDir)).toEqual({});
    } finally {
      await seeded.stop();
      await isolated.stop();
    }
  });
});
