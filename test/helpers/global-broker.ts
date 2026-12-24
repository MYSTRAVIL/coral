import { spawn, type ChildProcess } from 'node:child_process';
import { connect } from 'node:net';
import { mkdtempSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';

const HOST = '127.0.0.1';
const PORT = 18830;
const MOSQUITTO = process.env.CORAL_TEST_MOSQUITTO ?? 'C:\\Program Files\\mosquitto\\mosquitto.exe';

function delay(ms: number): Promise<void> {
  const { promise, resolve } = Promise.withResolvers<void>();
  setTimeout(resolve, ms);
  return promise;
}

function portOpen(): Promise<boolean> {
  const { promise, resolve } = Promise.withResolvers<boolean>();
  const sock = connect({ host: HOST, port: PORT });
  const finish = (ok: boolean): void => { sock.destroy(); resolve(ok); };
  sock.setTimeout(500);
  sock.once('connect', () => finish(true));
  sock.once('timeout', () => finish(false));
  sock.once('error', () => finish(false));
  return promise;
}

async function waitReady(tries = 40): Promise<boolean> {
  for (let i = 0; i < tries; i += 1) {
    if (await portOpen()) return true;
    await delay(250);
  }
  return false;
}

// Vitest globalSetup: isolate the integration tests on a throwaway LOCAL mosquitto so a crashed or
// interrupted run can never leak retained ghost state onto the real (Pi) broker. The broker URL is
// injected into workers via vitest `test.env` (CORAL_BROKER_URL); this only makes the broker exist.
// If mosquitto isn't installed or won't start, we no-op and the integration tests fail with a
// clear message from describeInt (test/helpers/broker.ts) unless CORAL_SKIP_INT=1 — they never
// fall back to the production broker.
export default async function setup(): Promise<() => void> {
  if (await portOpen()) return () => { /* a local test broker is already up; reuse, don't own it */ };
  let proc: ChildProcess;
  try {
    const dir = mkdtempSync(join(tmpdir(), 'coral-test-broker-'));
    const conf = join(dir, 'mosquitto.conf');
    writeFileSync(conf, `listener ${PORT} ${HOST}\nallow_anonymous true\npersistence false\n`);
    proc = spawn(MOSQUITTO, ['-c', conf], { stdio: 'ignore', windowsHide: true });
  } catch (err) {
    console.warn(`[test broker] cannot spawn mosquitto (${err instanceof Error ? err.message : String(err)}); integration tests will skip`);
    return () => { /* nothing started */ };
  }
  proc.once('error', () => { /* spawn failure surfaces as a waitReady timeout below */ });
  if (!(await waitReady())) {
    proc.kill();
    console.warn(`[test broker] mosquitto did not become ready on ${HOST}:${PORT}; integration tests will skip`);
    return () => { /* nothing to tear down */ };
  }
  return () => { proc.kill(); };
}
