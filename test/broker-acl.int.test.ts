import { afterAll, beforeAll, describe, expect, it } from 'vitest';
import { execFileSync, spawn, type ChildProcess } from 'node:child_process';
import { existsSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join, resolve } from 'node:path';
import { connectAsync, type MqttClient } from 'mqtt';

// Proves mosquitto/coral.acl (contract C1) on a private broker. Never the shared test broker on
// 18830 and never production: this file starts its own mosquitto on 18831 with a temp password file.
const PORT = 18831;
const URL = `mqtt://127.0.0.1:${PORT}`;
const MOSQUITTO = process.env.CORAL_TEST_MOSQUITTO ?? 'C:\\Program Files\\mosquitto\\mosquitto.exe';
const MOSQUITTO_PASSWD = process.env.CORAL_TEST_MOSQUITTO_PASSWD ?? 'C:\\Program Files\\mosquitto\\mosquitto_passwd.exe';
const ACL = resolve(__dirname, '..', 'mosquitto', 'coral.acl');
const installed = existsSync(MOSQUITTO) && existsSync(MOSQUITTO_PASSWD);

const USERS = { alpha: 'pw-alpha', beta: 'pw-beta', gamma: 'pw-gamma', 'coral-collector': 'pw-collector', 'coral-admin': 'pw-admin' } as const;
type User = keyof typeof USERS;

// Real broker, negative assertions ("never delivered"): a settle window is the only way to observe
// absence; positive controls published after the forbidden ones bound the wait.
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));

// Like describeInt: a missing mosquitto fails the suite unless CORAL_SKIP_INT=1 skips it deliberately.
(installed || process.env.CORAL_SKIP_INT !== '1' ? describe : describe.skip)('broker ACL (mosquitto/coral.acl)', () => {
  let dir: string;
  let proc: ChildProcess | undefined;
  const clients: MqttClient[] = [];

  const connect = async (user: User, extra: Record<string, unknown> = {}): Promise<MqttClient> => {
    const c = await connectAsync(URL, {
      username: user, password: USERS[user], protocolVersion: 5, reconnectPeriod: 0, connectTimeout: 5000,
      clientId: `acl-${user}-${Math.random().toString(36).slice(2, 8)}`, ...extra,
    });
    clients.push(c);
    return c;
  };

  // Records every message the client receives.
  const collect = (c: MqttClient): { topics: string[]; waitFor: (topic: string) => Promise<void> } => {
    const topics: string[] = [];
    c.on('message', (t) => { topics.push(t); });
    const waitFor = async (topic: string) => {
      for (let i = 0; i < 100 && !topics.includes(topic); i += 1) await sleep(50);
      expect(topics, `expected delivery of ${topic}; got ${JSON.stringify(topics)}`).toContain(topic);
    };
    return { topics, waitFor };
  };

  // A denied QoS 1 publish may reject (MQTT 5 puback reason code) or be dropped silently; either
  // way nothing may be delivered, which the callers assert.
  const tryPublish = async (c: MqttClient, topic: string, payload = 'x', retain = false) => {
    try { await c.publishAsync(topic, payload, { qos: 1, retain }); } catch { /* denied */ }
  };

  beforeAll(async () => {
    dir = mkdtempSync(join(tmpdir(), 'coral-acl-test-'));
    const pw = join(dir, 'passwd');
    let first = true;
    for (const [u, p] of Object.entries(USERS)) {
      execFileSync(MOSQUITTO_PASSWD, [...(first ? ['-c'] : []), '-b', pw, u, p], { stdio: 'ignore' });
      first = false;
    }
    const conf = join(dir, 'mosquitto.conf');
    const fwd = (p: string) => p.replaceAll('\\', '/');
    writeFileSync(conf, [
      `listener ${PORT} 127.0.0.1`, 'allow_anonymous false', `password_file ${fwd(pw)}`,
      `acl_file ${fwd(ACL)}`, 'persistence false', '',
    ].join('\n'));
    proc = spawn(MOSQUITTO, ['-c', conf], { stdio: 'ignore', windowsHide: true });
    let up = false;
    for (let i = 0; i < 60 && !up; i += 1) {
      try { (await connectAsync(URL, { username: 'alpha', password: USERS.alpha, reconnectPeriod: 0, connectTimeout: 1000 })).end(true); up = true; }
      catch { await sleep(250); }
    }
    if (!up) throw new Error(`private mosquitto did not start on ${URL}`);
  });

  afterAll(async () => {
    for (const c of clients) c.end(true);
    proc?.kill();
    await sleep(200);
    if (dir) rmSync(dir, { recursive: true, force: true });
  });

  it('lets a machine publish only its own publisher segment and retained state', async () => {
    const watcher = await connect('coral-collector');
    const seen = collect(watcher); // listener first: retained messages can arrive with the SUBACK
    await watcher.subscribeAsync('coral/v2/#', { qos: 1 });
    const alpha = await connect('alpha');

    // Forged or foreign publishes first, then allowed ones; same publisher connection, so a
    // forbidden message that was going to be delivered would arrive before the allowed ones.
    await tryPublish(alpha, 'coral/v2/msg/beta/gamma');
    await tryPublish(alpha, 'coral/v2/event/beta/r1/gamma');
    await tryPublish(alpha, 'coral/v2/status/beta/proj/omp/s1', 'forged', true);
    await tryPublish(alpha, 'coral/v2/dir/beta/project/p', 'forged', true);
    await tryPublish(alpha, 'coral/v2/presence/beta', 'online', true);
    await tryPublish(alpha, 'coral/v2/rich/beta', 'forged', true);
    await tryPublish(alpha, 'coral/v2/msg/beta/alpha');
    await tryPublish(alpha, 'coral/v2/event/beta/r1/alpha');
    await tryPublish(alpha, 'coral/v2/status/alpha/proj/omp/s1', 'mine', true);
    await tryPublish(alpha, 'coral/v2/dir/alpha/project/p', 'mine', true);
    await tryPublish(alpha, 'coral/v2/presence/alpha', 'online', true);
    await tryPublish(alpha, 'coral/v2/rich/alpha', 'mine', true);

    for (const t of ['coral/v2/msg/beta/alpha', 'coral/v2/event/beta/r1/alpha', 'coral/v2/status/alpha/proj/omp/s1',
      'coral/v2/dir/alpha/project/p', 'coral/v2/presence/alpha', 'coral/v2/rich/alpha']) await seen.waitFor(t);
    await sleep(200);
    expect(seen.topics.filter((t) => /\/(gamma|beta)(\/|$)/.test(t) && !t.endsWith('/alpha'))).toEqual([]);
    expect(seen.topics).not.toContain('coral/v2/msg/beta/gamma');
    expect(seen.topics).not.toContain('coral/v2/event/beta/r1/gamma');
    expect(seen.topics.some((t) => t.startsWith('coral/v2/status/beta/'))).toBe(false);

    // The retained forgeries must not have stuck either: a fresh subscriber sees only alpha's.
    const late = await connect('coral-collector');
    const retained = collect(late); // listener first: retained messages can arrive with the SUBACK
    await late.subscribeAsync('coral/v2/#', { qos: 1 });
    await retained.waitFor('coral/v2/status/alpha/proj/omp/s1');
    await sleep(200);
    expect(retained.topics.some((t) => t.startsWith('coral/v2/status/beta/') || t.startsWith('coral/v2/dir/beta/')
      || t === 'coral/v2/presence/beta' || t === 'coral/v2/rich/beta')).toBe(false);
  });

  it('lets a machine read the graph and only its own inbound msg and event topics', async () => {
    const beta = await connect('beta');
    const seen = collect(beta);
    // mqtt.js does not surface denied SUBACK codes here, so assert on delivery below.
    await beta.subscribeAsync(
      ['coral/v2/msg/beta/+', 'coral/v2/event/beta/#', 'coral/v2/status/#', 'coral/v2/msg/gamma/+', 'coral/v2/event/gamma/#', 'coral/v2/msg/#'],
      { qos: 1 },
    );
    const alpha = await connect('alpha');
    await tryPublish(alpha, 'coral/v2/msg/gamma/alpha');
    await tryPublish(alpha, 'coral/v2/event/gamma/r1/alpha');
    await tryPublish(alpha, 'coral/v2/msg/beta/alpha');
    await seen.waitFor('coral/v2/msg/beta/alpha');
    await sleep(200);
    // status/# is allowed, so retained status from the first test arrives; msg and event must not.
    // (msg/beta/+ and msg/# overlap, so the allowed topic may arrive twice.)
    expect([...new Set(seen.topics.filter((t) => /^coral\/v2\/(msg|event)\//.test(t)))]).toEqual(['coral/v2/msg/beta/alpha']);
    expect(seen.topics.some((t) => t.startsWith('coral/v2/status/alpha/'))).toBe(true);
  });

  it('gives the read-only user everything and no write access', async () => {
    const collector = await connect('coral-collector');
    const seen = collect(collector); // listener first: retained messages can arrive with the SUBACK
    await collector.subscribeAsync(['coral/v2/msg/#', 'coral/v2/event/#', 'coral/v2/rich/#'], { qos: 1 });
    const beta = await connect('beta');
    const gamma = await connect('gamma');
    const sink = await connect('gamma');
    const sunk = collect(sink); // listener first: retained messages can arrive with the SUBACK
    await sink.subscribeAsync(['coral/v2/msg/gamma/+', 'coral/v2/event/gamma/#'], { qos: 1 });

    await tryPublish(collector, 'coral/v2/msg/gamma/beta');
    await tryPublish(collector, 'coral/v2/status/beta/proj/omp/s9', 'x', true);
    await tryPublish(beta, 'coral/v2/msg/gamma/beta');
    await tryPublish(beta, 'coral/v2/event/gamma/r3/beta');
    await tryPublish(gamma, 'coral/v2/event/beta/r2/gamma');
    await tryPublish(gamma, 'coral/v2/rich/gamma', 'telemetry', true);

    await seen.waitFor('coral/v2/event/beta/r2/gamma');
    await seen.waitFor('coral/v2/msg/gamma/beta');
    await seen.waitFor('coral/v2/rich/gamma');
    await sunk.waitFor('coral/v2/msg/gamma/beta');
    await sunk.waitFor('coral/v2/event/gamma/r3/beta');
    await sleep(200);
    // gamma's inbox saw beta's request once; the collector's copy never arrived.
    expect(sunk.topics.sort()).toEqual(['coral/v2/event/gamma/r3/beta', 'coral/v2/msg/gamma/beta']);
    expect(seen.topics.filter((t) => t === 'coral/v2/msg/gamma/beta')).toHaveLength(1);
    const late = await connect('beta');
    const retained = collect(late); // listener first: retained messages can arrive with the SUBACK
    await late.subscribeAsync('coral/v2/status/#', { qos: 1 });
    await sleep(500);
    expect(retained.topics).not.toContain('coral/v2/status/beta/proj/omp/s9');
  });

  it('lets the admin user clear retained topics of any machine', async () => {
    const alpha = await connect('alpha');
    await tryPublish(alpha, 'coral/v2/status/alpha/ghost/omp/g1', 'ghost', true);
    const admin = await connect('coral-admin');
    await admin.publishAsync('coral/v2/status/alpha/ghost/omp/g1', '', { qos: 1, retain: true });
    const late = await connect('coral-collector');
    const retained = collect(late); // listener first: retained messages can arrive with the SUBACK
    await late.subscribeAsync('coral/v2/status/alpha/#', { qos: 1 });
    await sleep(500);
    expect(retained.topics).not.toContain('coral/v2/status/alpha/ghost/omp/g1');
  });

  it('delivers the will on the machine own presence topic and refuses a foreign one', async () => {
    // gamma, not alpha: alpha's retained presence from the first test would pollute the sequence.
    const watcher = await connect('coral-collector');
    const payloads: string[] = [];
    watcher.on('message', (t, p) => { if (t === 'coral/v2/presence/gamma') payloads.push(p.toString()); });
    await watcher.subscribeAsync('coral/v2/presence/#', { qos: 1 });

    const gamma = await connect('gamma', {
      will: { topic: 'coral/v2/presence/gamma', payload: Buffer.from('offline'), qos: 1, retain: true },
    });
    await gamma.publishAsync('coral/v2/presence/gamma', 'online', { qos: 1, retain: true });
    for (let i = 0; i < 100 && !payloads.includes('online'); i += 1) await sleep(50);
    // Unclean drop: the broker publishes the will.
    gamma.stream.destroy();
    for (let i = 0; i < 100 && !payloads.includes('offline'); i += 1) await sleep(50);
    expect(payloads).toEqual(['online', 'offline']);

    // A will on another machine's topic is never delivered (mosquitto accepts the connect and
    // checks the will against the ACL when it fires).
    const foreign = await connect('gamma', {
      will: { topic: 'coral/v2/presence/beta', payload: Buffer.from('forged-offline'), qos: 1, retain: true },
    });
    const betaPresence: string[] = [];
    watcher.on('message', (t, p) => { if (t === 'coral/v2/presence/beta') betaPresence.push(p.toString()); });
    await foreign.publishAsync('coral/v2/presence/gamma', 'online', { qos: 1, retain: true });
    foreign.stream.destroy();
    for (let n = 0; n < 100 && payloads.length < 4; n += 1) await sleep(50);
    await sleep(300);
    expect(betaPresence).toEqual([]);
  });
});
