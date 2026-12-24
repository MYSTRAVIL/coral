import { readFileSync, existsSync } from 'node:fs';
import { homedir } from 'node:os';
import { join, dirname } from 'node:path';
import { fileURLToPath } from 'node:url';

export interface CoralConfig {
  machine: string; brokerUrl: string; brokerUser: string; brokerPass: string;
  httpPort: number; roots: string[]; ignore: string[]; stateDir: string;
  // Home directory that holds `.omp/agent/sessions`; tests point it at a temp dir.
  home: string;
  // Terminal request records older than this many days are dropped at startup compaction.
  retentionDays: number;
  requestReceiptTimeoutMs: number; requestAcceptanceTimeoutMs: number;
  sessionRequestCompletionTimeoutMs: number; personaRequestCompletionTimeoutMs: number;
  personaRuntimeTimeoutMs: number;
  hermesHome: string;
  // Warm authenticated Hermes API — the ONLY persona/interactive surface (no cold-start CLI).
  hermesApiUrl?: string; hermesApiKey?: string; hermesApiModel: string;
  // Per-origin persona lifetime bounds (context growth is never unbounded).
  hermesPersonaInactivityMs: number; hermesPersonaContextThreshold: number; hermesHandoffOnRecycle: boolean;
  // How often corald reconciles live interactive sessions as a safety net (events do real-time).
  hermesSessionSyncMs: number;
  // An open (non-ended) session shows in the graph if active within this window, or if busy now.
  hermesSessionLiveMs: number;
  ompCmd?: string[]; ompModel?: string;
}

export function parseEnvFile(text: string): Record<string, string> {
  const out: Record<string, string> = {};
  for (const line of text.split(/\r?\n/)) {
    const t = line.trim();
    if (!t || t.startsWith('#')) continue;
    const i = t.indexOf('=');
    if (i > 0) out[t.slice(0, i)] = t.slice(i + 1);
  }
  return out;
}

function parseUserConfig(path: string): Record<string, unknown> {
  try {
    return JSON.parse(readFileSync(path, 'utf8'));
  } catch (err) {
    throw new Error(`Failed to parse ${path}: ${err instanceof Error ? err.message : String(err)}`);
  }
}

export function isStringArray(val: unknown): val is string[] {
  return Array.isArray(val) && val.every(item => typeof item === 'string');
}

export function validatePort(port: number): void {
  if (!Number.isInteger(port) || port < 1 || port > 65535) {
    throw new Error(`Invalid HTTP port: ${port} (must be integer in 1-65535)`);
  }
}

const home = homedir();
const DEFAULT_ROOTS = [
  join(home, 'Documents', 'Programming', 'Projects'),
  join(home, 'Documents', 'Projects'),
];

function findRepoRoot(): string {
  let dir = dirname(fileURLToPath(import.meta.url));
  while (dir !== dirname(dir)) {
    if (existsSync(join(dir, 'package.json'))) return dir;
    dir = dirname(dir);
  }
  throw new Error('Could not find repo root (package.json not found)');
}

export function loadConfig(): CoralConfig {
  const repoRoot = findRepoRoot();
  const envPath = join(repoRoot, '.env');
  const env = { ...(existsSync(envPath) ? parseEnvFile(readFileSync(envPath, 'utf8')) : {}), ...process.env };
  const userCfgPath = join(home, '.coral', 'config.json');
  const userCfg = existsSync(userCfgPath) ? parseUserConfig(userCfgPath) : {};
  const machine = env.CORAL_MACHINE;
  if (!machine) throw new Error('CORAL_MACHINE is not set (in .env or environment)');

  const roots = userCfg.roots ?? DEFAULT_ROOTS;
  if (!isStringArray(roots)) {
    throw new Error(`Invalid config in ${userCfgPath}: roots must be an array of strings`);
  }

  const ignore = userCfg.ignore ?? ['node_modules', '.git'];
  if (!isStringArray(ignore)) {
    throw new Error(`Invalid config in ${userCfgPath}: ignore must be an array of strings`);
  }

  const httpPort = Number(env.CORAL_HTTP_PORT ?? 7370);
  validatePort(httpPort);

  // A NaN or non-positive window would make startup compaction drop every terminal record.
  const retentionDays = Number(env.CORAL_RETENTION_DAYS ?? 30);
  if (!Number.isFinite(retentionDays) || retentionDays <= 0) {
    throw new Error(`Invalid CORAL_RETENTION_DAYS: ${env.CORAL_RETENTION_DAYS} (must be a positive number)`);
  }

  return {
    machine,
    brokerUrl: env.CORAL_BROKER_URL ?? 'mqtt://127.0.0.1:1883',
    brokerUser: env.CORAL_BROKER_USER ?? '',
    brokerPass: env.CORAL_BROKER_PASS ?? '',
    httpPort,
    roots,
    ignore,
    stateDir: join(home, '.coral'),
    home,
    retentionDays,
    // The sender expects an explicit target-corald receipt, then an explicit hook/persona
    // acceptance. These daemon-owned deadlines are never exposed as request arguments.
    requestReceiptTimeoutMs: Number(env.CORAL_REQUEST_RECEIPT_TIMEOUT_MS ?? 60_000),
    requestAcceptanceTimeoutMs: Number(env.CORAL_REQUEST_ACCEPTANCE_TIMEOUT_MS ?? 3_600_000),
    // Live sessions may finish much later than they accept. Persona completion is bounded
    // separately from the target-side process runtime, even though both default to four hours.
    sessionRequestCompletionTimeoutMs: Number(env.CORAL_SESSION_REQUEST_COMPLETION_TIMEOUT_MS ?? 86_400_000),
    personaRequestCompletionTimeoutMs: Number(env.CORAL_PERSONA_REQUEST_COMPLETION_TIMEOUT_MS ?? 14_400_000),
    personaRuntimeTimeoutMs: Number(env.CORAL_PERSONA_RUNTIME_TIMEOUT_MS ?? 14_400_000),
    // Hermes home holding the profiles (named profiles live in <home>/profiles/<name>; the
    // `default` profile is the home root itself). Only scanned on a node that hosts Hermes.
    hermesHome: env.CORAL_HERMES_HOME ?? join(home, '.hermes'),
    // Warm authenticated Hermes API (POST /v1/chat/completions + X-Hermes-Session-Id). The ONLY
    // Hermes persona + interactive surface: set both to host Hermes on this node. No cold-start
    // CLI fallback exists — unset ⇒ this node does not spawn Hermes personas.
    hermesApiUrl: env.CORAL_HERMES_API_URL,
    hermesApiKey: env.CORAL_HERMES_API_KEY,
    hermesApiModel: env.CORAL_HERMES_API_MODEL ?? 'hermes',
    // Bound each per-origin persona: recycle after this idle window (default 30 min) or once
    // the running context estimate (chars) crosses the threshold (default ~24k). Recycling
    // mints a fresh Hermes session; with handoff on, a compact summary seeds the new session.
    hermesPersonaInactivityMs: Number(env.CORAL_HERMES_PERSONA_INACTIVITY_MS ?? 1_800_000),
    hermesPersonaContextThreshold: Number(env.CORAL_HERMES_PERSONA_CONTEXT_THRESHOLD ?? 24_000),
    hermesHandoffOnRecycle: (env.CORAL_HERMES_HANDOFF ?? '1') !== '0',
    // Graph discovery of live interactive sessions is event-driven (Hermes post_llm_call/reset/
    // finalize shell-hooks → /hermes-session-event); this poll is the reconciler that both heals
    // missed events and bounds worst-case discovery latency (default 90 s; 0 disables). Only
    // active on a node with the authenticated Hermes API.
    hermesSessionSyncMs: Number(env.CORAL_HERMES_SESSION_SYNC_MS ?? 90_000),
    // Recency window for graph visibility of open interactive sessions (default 15 min).
    hermesSessionLiveMs: Number(env.CORAL_HERMES_SESSION_LIVE_MS ?? 900_000),
    // Set on a node that hosts omp (the desktop) to enable omp personas; unset elsewhere.
    ompCmd: env.CORAL_OMP_CMD ? env.CORAL_OMP_CMD.split(/\s+/).filter(Boolean) : undefined,
    // Optional model override for omp personas and spawns. Unset = omp's own default role.
    ompModel: env.CORAL_OMP_MODEL || undefined,
    // Persona runtimes use personaRuntimeTimeoutMs. Spawned sessions run detached and end on their own.
  };
}
