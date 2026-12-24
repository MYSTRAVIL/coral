import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { loadConfig, CoralConfig } from '../../src/config.js';
import { startCorald } from '../../src/daemon/corald.js';

// `httpPort` 0 (the default) binds an ephemeral port.
export async function startDaemon(machineSuffix = Math.random().toString(36).slice(2, 8), cfgOverride?: Partial<CoralConfig>, httpPort = 0) {
  const ownsStateDir = cfgOverride?.stateDir === undefined;
  const ownsHome = cfgOverride?.home === undefined;
  const stateDir = cfgOverride?.stateDir ?? mkdtempSync(join(tmpdir(), 'coral-daemon-'));
  // An empty temp home keeps the daemon from seeding its directory out of the real
  // ~/.omp/agent/sessions; a test that wants session history passes its own `home`.
  const home = cfgOverride?.home ?? mkdtempSync(join(tmpdir(), 'coral-daemon-home-'));
  const cfg = { ...loadConfig(), stateDir, home, machine: `test-${machineSuffix}`, ...cfgOverride };
  // Helpers own and remove a temporary state directory unless a test supplies one explicitly for
  // restart/persistence assertions.
  let cleaned = false;
  const cleanup = (): void => {
    if (cleaned) return;
    cleaned = true;
    const rm = (dir: string) => rmSync(dir, { recursive: true, force: true, maxRetries: 5, retryDelay: 100 });
    if (ownsStateDir) rm(stateDir);
    if (ownsHome) rm(home);
  };
  const d = await startCorald(cfg, httpPort).catch((error: unknown) => {
    cleanup();
    throw error;
  });
  // Test daemons purge all their retained topics.
  const rawStop = d.stop.bind(d);
  d.stop = async (opts: { purgeRetained?: boolean } = {}) => {
    try {
      await rawStop({ purgeRetained: true, ...opts });
    } finally {
      cleanup();
    }
  };
  return d;
}
