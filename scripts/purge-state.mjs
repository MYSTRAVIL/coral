#!/usr/bin/env node
// Deliberate admin cleanup of a corald state dir (default ~/.coral): dead state left by retired
// protocol versions and by test daemons that once wrote to the production dir.
//
// Removes:
//   - spool files of `claude:*` targets (Claude Code integration is retired)
//   - spool items whose envelope kind is `ask`, `reply` or `message` (protocol v1); a spool file
//     left with no items and no terminal tombstones is removed with them
//   - outbox records whose sender or target machine starts with `test-`
//   - request-outbox.json.migrated (the one-time legacy migration backup)
//   - empty corald.log.2026092* files
//
// Dry run by default: lists what it would do and changes nothing. `--apply` performs it, and
// refuses while corald answers /healthz (stop corald first: it holds the spool and outbox in
// memory and would write the purged state back).
//
// Usage:  node scripts/purge-state.mjs [--state-dir <dir>] [--apply] [--health-url <url>]
import { existsSync, readFileSync, readdirSync, renameSync, rmSync, statSync, writeFileSync } from 'node:fs';
import { homedir } from 'node:os';
import { join } from 'node:path';
import { fileURLToPath } from 'node:url';

const LEGACY_KINDS = new Set(['ask', 'reply', 'message']);
const DEFAULT_HEALTH_URL = 'http://127.0.0.1:7370/healthz';

function parseArgs(argv) {
  const opts = { stateDir: join(homedir(), '.coral'), apply: false, healthUrl: DEFAULT_HEALTH_URL };
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg === '--apply') opts.apply = true;
    else if (arg === '--state-dir' || arg === '--health-url') {
      const value = argv[i + 1];
      if (!value) throw new Error(`${arg} needs a value`);
      i += 1;
      if (arg === '--state-dir') opts.stateDir = value;
      else opts.healthUrl = value;
    } else throw new Error(`unknown argument: ${arg}`);
  }
  return opts;
}

async function coraldAnswers(healthUrl) {
  try {
    await fetch(healthUrl, { signal: AbortSignal.timeout(2000) });
    return true;
  } catch {
    return false;
  }
}

function safeParse(text) {
  try {
    return JSON.parse(text);
  } catch {
    return undefined;
  }
}

function readJson(path) {
  try {
    return safeParse(readFileSync(path, 'utf8'));
  } catch {
    return undefined;
  }
}

function planSpool(stateDir, plan) {
  const dir = join(stateDir, 'spool');
  if (!existsSync(dir)) return;
  for (const name of readdirSync(dir)) {
    if (!name.endsWith('.json')) continue;
    const path = join(dir, name);
    const spool = readJson(path);
    if (!spool || !Array.isArray(spool.items)) {
      console.warn(`skipping unreadable spool file ${path}`);
      continue;
    }
    const targetKey = typeof spool.targetKey === 'string' ? spool.targetKey : undefined;
    if (targetKey ? targetKey.startsWith('claude:') : name.startsWith('claude_')) {
      plan.push({ text: `remove spool file ${path} (claude target, ${spool.items.length} item(s))`, run: () => rmSync(path) });
      continue;
    }
    const kept = spool.items.filter(item => !LEGACY_KINDS.has(item?.envelope?.kind));
    const dropped = spool.items.length - kept.length;
    if (dropped === 0) continue;
    if (kept.length === 0 && Object.keys(spool.terminalRequests ?? {}).length === 0) {
      plan.push({ text: `remove spool file ${path} (only ${dropped} legacy ask/reply/message item(s))`, run: () => rmSync(path) });
      continue;
    }
    plan.push({
      text: `remove ${dropped} legacy ask/reply/message item(s) from spool file ${path}`,
      run: () => {
        writeFileSync(`${path}.tmp`, JSON.stringify({ ...spool, items: kept }, null, 2));
        renameSync(`${path}.tmp`, path);
      },
    });
  }
}

function planOutbox(stateDir, plan) {
  const path = join(stateDir, 'request-outbox.jsonl');
  if (!existsSync(path)) return;
  const lines = readFileSync(path, 'utf8').split('\n').filter(line => line.trim());
  const parsed = lines.map(safeParse);
  // The last line per requestId is the current record; a request is purged as a whole.
  const last = new Map();
  for (const record of parsed) if (record?.requestId) last.set(record.requestId, record);
  const doomed = new Set();
  for (const [requestId, record] of last) {
    const machines = [record.from?.machine, record.to?.machine];
    if (machines.some(machine => typeof machine === 'string' && machine.startsWith('test-'))) doomed.add(requestId);
  }
  if (doomed.size === 0) return;
  for (const requestId of doomed) {
    const record = last.get(requestId);
    plan.push({ text: `remove outbox record ${requestId} (${record.from?.machine} -> ${record.to?.machine}, ${record.phase})` });
  }
  plan.push({
    text: `rewrite ${path} without ${doomed.size} test-* record(s)`,
    run: () => {
      const keep = lines.filter((_, i) => !(parsed[i]?.requestId && doomed.has(parsed[i].requestId)));
      writeFileSync(`${path}.tmp`, keep.length > 0 ? `${keep.join('\n')}\n` : '');
      renameSync(`${path}.tmp`, path);
    },
  });
}

function planFiles(stateDir, plan) {
  const migrated = join(stateDir, 'request-outbox.json.migrated');
  if (existsSync(migrated)) plan.push({ text: `remove ${migrated}`, run: () => rmSync(migrated) });
  if (!existsSync(stateDir)) return;
  for (const name of readdirSync(stateDir)) {
    if (!name.startsWith('corald.log.2026092')) continue;
    const path = join(stateDir, name);
    if (statSync(path).isFile() && statSync(path).size === 0) {
      plan.push({ text: `remove empty log ${path}`, run: () => rmSync(path) });
    }
  }
}

async function main() {
  const opts = parseArgs(process.argv.slice(2));
  if (!existsSync(opts.stateDir)) throw new Error(`state dir not found: ${opts.stateDir}`);
  if (opts.apply && await coraldAnswers(opts.healthUrl)) {
    console.error(`refusing --apply: corald answers ${opts.healthUrl}. Stop corald first.`);
    process.exit(2);
  }

  const plan = [];
  planSpool(opts.stateDir, plan);
  planOutbox(opts.stateDir, plan);
  planFiles(opts.stateDir, plan);

  console.log(`${opts.apply ? 'Applying' : 'Dry run'} against ${opts.stateDir}: ${plan.length} action(s)`);
  for (const { text } of plan) console.log(`${opts.apply ? 'removing' : 'would'}: ${text}`);
  if (opts.apply) for (const { run } of plan) run?.();
  else if (plan.length > 0) console.log('Nothing changed. Re-run with --apply (corald stopped) to perform these.');
}

if (process.argv[1] === fileURLToPath(import.meta.url)) {
  main().catch(error => {
    console.error(error instanceof Error ? error.message : String(error));
    process.exit(1);
  });
}
