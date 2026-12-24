import { describe, it } from 'vitest';
import { loadConfig } from '../../src/config.js';
import mqtt from 'mqtt';

export async function brokerUp(): Promise<boolean> {
  try {
    const cfg = loadConfig();
    const c = await mqtt.connectAsync(cfg.brokerUrl, {
      username: cfg.brokerUser, password: cfg.brokerPass,
      protocolVersion: 5, connectTimeout: 2000,
    });
    await c.endAsync();
    return true;
  } catch { return false; }
}

const brokerReachable = await brokerUp();

/**
 * `describe` for tests that need the isolated test broker (global-broker.ts, 127.0.0.1:18830).
 * An unreachable broker fails the file with a clear message instead of silently skipping the
 * delivery tests; set CORAL_SKIP_INT=1 to skip them deliberately.
 */
export function describeInt(name: string, fn: () => void): void {
  if (brokerReachable) {
    describe(name, fn);
  } else if (process.env.CORAL_SKIP_INT === '1') {
    describe.skip(name, fn);
  } else {
    describe(name, () => {
      it('has a reachable isolated test broker', () => {
        const cfg = loadConfig();
        throw new Error(
          `Integration tests need the isolated test broker at ${cfg.brokerUrl} (started by `
          + 'test/helpers/global-broker.ts; needs mosquitto, see CORAL_TEST_MOSQUITTO). '
          + 'Start it, or set CORAL_SKIP_INT=1 to skip the integration tests deliberately.',
        );
      });
    });
  }
}
