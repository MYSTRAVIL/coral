#!/usr/bin/env node
// Deliberate admin cleanup: clear retained `coral/v2/**` topics for DEAD machines whose owning
// corald will never run again to self-clean: crashed/interrupted integration-test daemons
// (`test-*`, the default) or a retired machine named with `--machine`.
//
// SAFETY: scoped to `test-*` machine names (real machines are never named that) or to the names
// given with `--machine`, AND only those currently offline. It NEVER touches an online machine.
// This is the sanctioned, human-run purge. Never wire it to run automatically: an automatic cleanup
// by peers once removed a live machine and was reverted.
//
// Credentials: `coral-admin` may clear any machine. A retired machine's own broker user may clear
// only its own topics, so run `--machine` with that user before deleting it from the broker.
//
// Usage:  node scripts/purge-ghosts.mjs --dry                    # list test-* ghosts only
//         node scripts/purge-ghosts.mjs                          # clear them
//         node scripts/purge-ghosts.mjs --machine NAME [--dry]   # a retired machine instead
import mqtt from 'mqtt';
import { readFileSync } from 'node:fs';
import { fileURLToPath } from 'node:url';
import { dirname, join } from 'node:path';

const repoRoot = join(dirname(fileURLToPath(import.meta.url)), '..');

function loadEnv() {
  const env = {};
  try {
    for (const line of readFileSync(join(repoRoot, '.env'), 'utf8').split(/\r?\n/)) {
      const m = line.match(/^\s*([A-Z0-9_]+)\s*=\s*(.*?)\s*$/);
      if (m) env[m[1]] = m[2];
    }
  } catch { /* fall back to process.env */ }
  return env;
}

const env = loadEnv();
const url = process.env.CORAL_BROKER_URL || env.CORAL_BROKER_URL;
const username = process.env.CORAL_BROKER_USER || env.CORAL_BROKER_USER;
const password = process.env.CORAL_BROKER_PASS || env.CORAL_BROKER_PASS;
const args = process.argv.slice(2);
const DRY = args.includes('--dry');
const named = args.flatMap((a, i) => (a === '--machine' ? [args[i + 1]] : []));
if (named.some(m => !m || m.startsWith('--'))) { console.error('--machine needs a machine name'); process.exit(1); }
const isGhost = named.length ? m => named.includes(m) : m => /^test-/.test(m); // test-*: dead integration-test daemons
const label = named.length ? `named machines (${named.join(', ')})` : 'test-* machines';

if (!url) { console.error('No CORAL_BROKER_URL in .env or env'); process.exit(1); }

const client = await mqtt.connectAsync(url, { username, password, protocolVersion: 5, connectTimeout: 5000 });

const retained = new Map(); // topic -> payload
client.on('message', (topic, payload, packet) => { if (packet.retain) retained.set(topic, payload.toString()); });
await client.subscribeAsync('coral/v2/#', { qos: 1 });
await new Promise((r) => setTimeout(r, 4000)); // settle window for retained delivery

const online = new Set();
for (const [topic, val] of retained) {
  const p = topic.split('/');
  if (p[2] === 'presence' && val === 'online') online.add(p[3]);
}

const targets = [];
const byMachine = new Map();
for (const topic of retained.keys()) {
  const machine = topic.split('/')[3];
  if (machine && isGhost(machine) && !online.has(machine)) {
    targets.push(topic);
    byMachine.set(machine, (byMachine.get(machine) ?? 0) + 1);
  }
}

console.log(`retained topics on bus: ${retained.size}`);
console.log(`online machines (never touched): ${[...online].sort().join(', ') || '(none)'}`);
console.log(`ghost ${label}: ${byMachine.size}; retained topics to clear: ${targets.length}`);
for (const [m, n] of [...byMachine].sort((a, b) => a[0].localeCompare(b[0]))) console.log(`  ${m}  (${n})`);

if (DRY) {
  console.log('\nDRY RUN — nothing cleared.');
} else {
  for (const topic of targets) await client.publishAsync(topic, '', { retain: true, qos: 1 });
  console.log(`\nCleared ${targets.length} retained topics across ${byMachine.size} ghost machines.`);
}
await client.endAsync();
