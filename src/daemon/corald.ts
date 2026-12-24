import { loadConfig, CoralConfig } from '../config.js';
import { CoralMqtt } from '../mqtt/client.js';
import { isProcessAlive, Registry } from './registry.js';
import type { RegistryEntry } from './registry.js';
import { BusMirror } from './mirror.js';
import { makeServer } from './http.js';
import type { RouteBody } from './http.js';
import {
  PROTOCOL_TOPIC_PREFIX,
  PROTOCOL_VERSION,
  dirTopic,
  eventTopic,
  formatAddress,
  isActiveHarness,
  msgTopic,
  parseAddress,
  presenceTopic,
  richTopic,
  statusTopic,
  topicSegment,
} from '../types.js';
import type {
  ActiveHarness, CancelEnvelope, Envelope, FromAddress, Harness, RequestEnvelope,
  RequestEventEnvelope, RequestEventType, RequestFailureCode, ToAddress,
} from '../types.js';
import type { RichInstance } from '../rich.js';
import { Spool } from './spool.js';
import { RequestOutbox } from './request-outbox.js';
import type { RequestRecord } from './request-outbox.js';
import { EventStreamHub } from './events.js';
import { launchOmpSession, spawnOmpPersona } from './spawn.js';
import { endChildTree, endLeftoverTree } from './process-tree.js';
import type { ProcessIdentity } from './process-tree.js';
import { makeHermesDriver, makeHermesInteractive, parseSessionSummary } from './hermes-driver.js';
import type { HermesSessionSummary } from './hermes-driver.js';
import { PersonaSessions } from './persona-sessions.js';
import { senderLines, untrustedBlock, UNTRUSTED_BLOCK } from './untrusted.js';
import { randomUUID } from 'node:crypto';
import { dirname, join } from 'node:path';
import { createWriteStream, existsSync, mkdirSync } from 'node:fs';
import { createServer as createNetServer, type Server as NetServer } from 'node:net';
import { format } from 'node:util';
import { mkdir, readFile, writeFile } from 'node:fs/promises';
import { Directory, DirEntry, StoredDirEntry, toStored, projectPayload } from './directory.js';
import { HermesProfiles } from './hermes-profiles.js';
import { buildBrief, HEADLESS_WAIT } from './brief.js';
import { KnownProjects, resolveProject } from './known-projects.js';

function requireActiveHarness(value: unknown): ActiveHarness {
  if (!isActiveHarness(value)) {
    throw Object.assign(new Error(`Unsupported harness: ${String(value)}`), { statusCode: 400 });
  }
  return value;
}

// A name that becomes an MQTT topic level must pass topicSegment; otherwise the publish would get
// this corald disconnected from the broker. Rejected at the HTTP boundary before any state change.
function requireTopicSegment(field: string, value: unknown): void {
  if (topicSegment(value)) return;
  const shown = String(JSON.stringify(value)).slice(0, 160);
  throw Object.assign(
    new Error(`invalid ${field} ${shown}: use 1-128 characters without /, +, # or control characters`),
    { statusCode: 400 },
  );
}

const SESSION_REAP_INTERVAL_MS = 30_000;

// After a restart the registry is empty until each hook re-registers (its event stream retries
// every second), so a request for a live session that is not registered waits for it before it is
// rejected. While the daemon is younger than STARTUP_LIVE_TARGET_GRACE_MS every session is still
// re-registering, so the wait is that long instead of LIVE_TARGET_GRACE_MS.
const LIVE_TARGET_GRACE_MS = 5_000;
const STARTUP_LIVE_TARGET_GRACE_MS = 30_000;

// A request still queued at the broker this long past its receipt deadline has already failed at
// the sender as delivery_timeout. The sender publishes it with an MQTT message expiry of the
// receipt timeout plus this margin, so the broker drops it on its own clock instead of a target
// running it late; a target never compares a sender's timestamps with its own clock.
const REQUEST_EXPIRY_MARGIN_MS = 30_000;

// On stop, corald ends its persona processes and reports them within these limits; a restart script
// or service manager kills it soon after. What it cannot finish, the next startup does.
const PERSONA_END_TIMEOUT_MS = 1_500;
const PERSONA_REPORT_TIMEOUT_MS = 1_000;
// Startup has the time a stop lacks: an unseen persona at work is worse than a late start.
const PERSONA_LEFTOVER_TIMEOUT_MS = 60_000;

// A result a Hermes session did not take (gateway down, session busy or gone) is pushed again after
// this delay, doubled per failure up to the cap, until the event retention ends.
const HERMES_PUSH_RETRY_MS = 5_000;
const HERMES_PUSH_RETRY_CAP_MS = 300_000;

interface SpawnTarget { project: string; path: string; ompCmd: string[] }

const UUID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

const SUBMITTED_NOTE = 'Keep working, or end your turn if nothing else remains. Acceptance, completion, or failure will be delivered to your session automatically; do not poll or wait for them.';
// `omp -p` exits when its turn ends, so an event that arrives later reaches nobody.
const HEADLESS_SUBMITTED_NOTE = `Keep working. Acceptance, completion, or failure will be delivered to your session automatically, but this is a headless run: it exits when your turn ends. If you need the result, stay in the turn until it arrives (${HEADLESS_WAIT}).`;

export function resolveFrom(b: RouteBody, registry: Registry, cfg: CoralConfig): FromAddress {
  const harness = requireActiveHarness(b.from?.harness ?? 'omp');
  let session = b.from?.session;
  let project: string | undefined;
  let activity: string | undefined;
  let title: string | undefined;
  if (!session) {
    const entry = registry.findByHint(harness, { ppid: b.ppid, cwd: b.cwd });
    if (entry) {
      session = entry.session;
      project = entry.project;
      activity = entry.activity;
      title = entry.title;
    }
  }
  if (!session) session = 'unknown';
  // If session was explicit, pull its project/activity/title from the registry so
  // the request carries the sender's objective, not just a momentary activity string.
  if (b.from?.session) {
    const entry = registry.get(harness, session);
    if (entry) {
      project = entry.project;
      activity = entry.activity;
      title = entry.title;
    }
    // A Hermes gateway session is not in the registry (corald learns it from the Hermes API),
    // so its profile arrives with the caller identity instead.
    project ??= typeof b.from.project === 'string' ? b.from.project : undefined;
  }
  return { machine: cfg.machine, harness, session, project, activity, title };
}

async function loadDirLast(stateDir: string, file = 'dir-last.json'): Promise<StoredDirEntry[]> {
  const path = join(stateDir, file);
  if (!existsSync(path)) return [];
  try {
    const content = await readFile(path, 'utf8');
    return JSON.parse(content);
  } catch (err) {
    return [];
  }
}

async function saveDirLast(stateDir: string, entries: DirEntry[], file = 'dir-last.json'): Promise<void> {
  const path = join(stateDir, file);
  await writeFile(path, JSON.stringify(entries.map(toStored), null, 2), 'utf8');
}

// A second corald for the same machine on this host (a foreground debug run, a stale restart)
// would connect with the same client id, take the broker session from the running one (0x8E
// stops that one for good), and only then die on EADDRINUSE. So corald binds its HTTP port
// before it touches the broker and holds it until the real server takes it over: a duplicate,
// even one started while this corald still waits for the broker, exits first. A client that
// connects meanwhile gets a reset rather than a hang.
function reservePort(port: number): Promise<NetServer> {
  return new Promise((resolve, reject) => {
    const reservation = createNetServer(socket => socket.destroy());
    reservation.once('error', (error: NodeJS.ErrnoException) => {
      reject(error.code === 'EADDRINUSE'
        ? new Error(`127.0.0.1:${port} is already in use; another corald may be running on this host`, { cause: error })
        : error);
    });
    reservation.listen(port, '127.0.0.1', () => resolve(reservation));
  });
}

export async function startCorald(cfg: CoralConfig = loadConfig(), httpPort = cfg.httpPort) {
  let reservation = httpPort === 0 ? undefined : await reservePort(httpPort);
  // Idempotent: runCorald releases the port right before its own listen; every failure path here
  // releases it too.
  const releasePort = async (): Promise<void> => {
    const held = reservation;
    reservation = undefined;
    if (held) await new Promise<void>(resolve => held.close(() => resolve()));
  };
  let mq: CoralMqtt;
  try {
    mq = await CoralMqtt.connect(cfg, {
      clientId: `corald-${cfg.machine}`,
      will: { topic: presenceTopic(cfg.machine), payload: 'offline' },
      retryInitial: true,
    });
  } catch (error) {
    await releasePort();
    throw error;
  }
  try {
    return await runCorald(cfg, httpPort, mq, releasePort);
  } catch (error) {
    // A connected client would keep a failed corald alive and keep taking in (and acknowledging)
    // envelopes nothing handles. A forced end sends no DISCONNECT, so the broker publishes the
    // will: presence offline.
    await releasePort();
    await mq.end(true);
    throw error;
  }
}

async function runCorald(cfg: CoralConfig, httpPort: number, mq: CoralMqtt, releasePort: () => Promise<void>) {
  const startedAtMs = Date.now();
  const registry = new Registry();
  const mirror = new BusMirror();
  const retentionMs = cfg.retentionDays * 86_400_000;
  const spool = new Spool(cfg.stateDir, { eventRetentionMs: retentionMs });
  const outbox = new RequestOutbox(cfg.stateDir, { retentionMs });
  // Set when stop() begins: nothing new starts, and what corald runs itself ends.
  let stopping = false;
  const eventStreams = new EventStreamHub();

  // Last rich-telemetry payload from a local enricher. corald is a dumb pipe: it wraps
  // this as a RichPayload and publishes it retained, but never interprets it. Kept in
  // memory so we can re-publish on broker reconnect (the enricher only speaks to us).
  // null = no enricher has published (or it cleared): nothing to re-publish.
  let lastRich: RichInstance[] | null = null;

  const directory = new Directory({ roots: cfg.roots, ignore: cfg.ignore });
  let resolveProjectPath = (name: string): string | undefined => directory.resolveProjectPath(name);
  // Only projects an OMP agent has actually worked in are advertised in the directory.
  // Accreted from register/status below; merged from local OMP session history on every start.
  const knownProjects = new KnownProjects(cfg.stateDir);
  knownProjects.load(cfg.roots);
  knownProjects.seedFromSessions(cfg.roots, cfg.ignore, cfg.home);
  // Resolve a session cwd to its project and record it; a newly known project is published now
  // rather than at the next periodic rescan. A folder name that cannot be a topic level (`c++`,
  // `C#-tools`) is no project: the session registers without one.
  const learnProject = (cwd: string): string | undefined => {
    const project = resolveProject(cwd, cfg.roots, cfg.ignore);
    if (!project || !topicSegment(project.name)) return undefined;
    if (knownProjects.add(project.name, project.path)) {
      publishDirEntries().catch(err => console.error('Failed to publish dir entries for new project:', err));
    }
    return project.name;
  };
  // Only a Hermes-hosting node (the one with the warm API configured) enumerates its profiles.
  const hermesProfiles = cfg.hermesApiUrl ? new HermesProfiles(cfg.hermesHome) : null;

  // Per-origin persistent Hermes personas (docs/hermes-integration.md), backed solely by the
  // warm authenticated API — no cold-start path. null when the API isn't configured here, in
  // which case hermes persona asks fail cleanly (never a cold start).
  const hermesDriver = makeHermesDriver(cfg);
  const hermesPersonas = hermesDriver
    ? new PersonaSessions({
        driver: hermesDriver,
        inactivityMs: cfg.hermesPersonaInactivityMs,
        contextThreshold: cfg.hermesPersonaContextThreshold,
        handoffOnRecycle: cfg.hermesHandoffOnRecycle,
      })
    : null;
  // Kind (b): explicit delivery into a live interactive Hermes session. Requires the
  // authenticated Hermes API (steer/interrupt is an API-only capability); null otherwise, in
  // which case @id targets fail cleanly rather than redirecting to a persona/one-shot.
  const hermesInteractive = makeHermesInteractive(cfg);

  // Publish live human-interactive Hermes sessions as `hermes` status entries so they show in
  // `coral graph` as machine/hermes/@<id>. Two paths, same decision + publish logic:
  //  - event-driven (fast): a Hermes shell-hook POSTs a session id to /hermes-session-event on
  //    lifecycle changes; corald reconciles just that session.
  //  - poll (reconciler): a slow sweep heals anything the events missed (restarts, dropped POSTs).
  // "Live" = a human-interactive, non-ended session that is reachable now (busy or advertises a
  // delivery mode); unreachable/idle sessions aren't steerable, so they don't clutter the graph.
  const publishedHermes = new Map<string, string | undefined>();
  // Activity a Hermes session set itself via coral_status; wins over the title-derived default.
  const hermesActivity = new Map<string, string>();
  function isLiveInteractive(s: HermesSessionSummary): boolean {
    if (s.sessionType !== 'human-interactive' || s.ended) return false;
    if (s.busy || s.deliveryModes.length > 0) return true; // reachable right now
    // else: an open session counts as live if it was active within the recency window (so the
    // graph shows current conversations, not just the mid-turn instant). Stale ones age out via
    // the poll reconciler / on_session_finalize.
    const lastSec = s.lastActive ?? s.startedAt;
    return lastSec !== undefined && Date.now() - lastSec * 1000 <= cfg.hermesSessionLiveMs;
  }
  async function publishHermesSession(s: HermesSessionSummary): Promise<void> {
    const nowIso = new Date().toISOString();
    await mq.publishRetained(statusTopic(cfg.machine, 'hermes', s.profile, s.id), JSON.stringify({
      activity: hermesActivity.get(s.id) ?? (s.busy ? (s.title ?? 'busy') : (s.title ?? 'interactive')),
      startedAt: s.startedAt ? new Date(s.startedAt * 1000).toISOString() : nowIso,
      updatedAt: s.lastActive ? new Date(s.lastActive * 1000).toISOString() : nowIso,
    }));
    publishedHermes.set(s.id, s.profile);
  }
  async function clearHermesSession(id: string): Promise<void> {
    if (!publishedHermes.has(id)) return;
    await mq.publishRetained(statusTopic(cfg.machine, 'hermes', publishedHermes.get(id), id), null);
    publishedHermes.delete(id);
    hermesActivity.delete(id);
  }
  // Reconcile ONE session against Hermes: publish if live, clear otherwise (gone/idle/not human).
  async function reconcileHermesSession(id: string): Promise<void> {
    if (!hermesInteractive) return;
    let s: HermesSessionSummary | null;
    try {
      s = await hermesInteractive.metadata(id, 10_000);
    } catch (err) {
      console.error(`hermes session reconcile failed for ${id}:`, err);
      return;
    }
    // A session id or profile that cannot be a topic level is never published (see topicSegment).
    const publishable = !!s && topicSegment(s.id) && (s.profile === undefined || topicSegment(s.profile));
    if (s && publishable && isLiveInteractive(s)) await publishHermesSession(s);
    else await clearHermesSession(id);
  }
  // The reconciler polls every CORAL_HERMES_SESSION_SYNC_MS, and the gateway is routinely down
  // during restarts. Log the transition into and out of an outage, not every failed poll.
  let hermesSyncDown = false;
  // Full sweep (reconciler): reconcile every human-interactive, non-ended candidate and drop any
  // previously-published session that no longer qualifies. A gateway that answers for the first time,
  // or again after an outage, also gets what is still waiting for it. Returns whether it answered.
  let hermesReached = false;
  async function syncHermesSessions(): Promise<boolean> {
    if (!hermesInteractive) return false;
    let raw: unknown[];
    try {
      raw = await hermesInteractive.list(50, 10_000);
    } catch (err) {
      if (!hermesSyncDown) {
        console.error('hermes session sync failed (retrying quietly until it recovers):', err instanceof Error ? err.message : err);
        hermesSyncDown = true;
      }
      return false;
    }
    if (hermesSyncDown || !hermesReached) resumeHermesDeliveries();
    hermesReached = true;
    if (hermesSyncDown) {
      console.error('hermes session sync recovered');
      hermesSyncDown = false;
    }
    const candidates: string[] = [];
    for (const item of raw) {
      const s = parseSessionSummary(item);
      if (s && s.sessionType === 'human-interactive' && !s.ended) candidates.push(s.id);
    }
    const seen = new Set(candidates);
    for (const id of candidates) await reconcileHermesSession(id);
    for (const id of [...publishedHermes.keys()]) {
      if (!seen.has(id)) await clearHermesSession(id);
    }
    return true;
  }

  async function publishDirEntries(opts: { publishAll?: boolean } = {}): Promise<void> {
    const prev = await loadDirLast(cfg.stateDir);
    const scanned = directory.rescan(knownProjects.withPaths());
    // A project name that cannot be a topic level (`c++`, `C#-tools`) is not advertised.
    const next = scanned.filter(e => knownProjects.has(e.name) && topicSegment(e.name));
    const { added, removed, changed } = directory.diff(prev, next);

    // publishAll (startup): republish unchanged entries too — idempotent, and
    // self-heals retained state the broker lost or a purging shutdown cleared
    const toPublish = opts.publishAll ? next : [...added, ...changed];
    for (const entry of toPublish) {
      const topic = dirTopic(cfg.machine, 'project', entry.name);
      const payload = projectPayload(entry);
      await mq.publishRetained(topic, payload);
    }

    for (const name of removed.filter(topicSegment)) {
      const topic = dirTopic(cfg.machine, 'project', name);
      await mq.publishRetained(topic, null);
    }

    // Reap retained project dir entries for this machine that are no longer advertised — stale
    // state from a prior run, a deleted project, or one dropped from the known set. The mirror is
    // the authoritative retained view, so this self-heals drift that dir-last.json alone misses.
    const advertised = new Set(next.map(e => e.name));
    for (const d of mirror.snapshot().dir) {
      if (d.machine === cfg.machine && d.kind === 'project' && !advertised.has(d.name) && topicSegment(d.name)) {
        await mq.publishRetained(dirTopic(cfg.machine, 'project', d.name), null);
      }
    }

    await saveDirLast(cfg.stateDir, next);

    const advertisedProfiles = new Set<string>();
    if (hermesProfiles) {
      const prevP = await loadDirLast(cfg.stateDir, 'hermes-profiles-last.json');
      const nextP = hermesProfiles.rescan().filter(e => topicSegment(e.name));
      const p = directory.diff(prevP, nextP);
      const profilesToPublish = opts.publishAll ? nextP : [...p.added, ...p.changed];
      for (const entry of profilesToPublish) {
        const topic = dirTopic(cfg.machine, 'hermes-profile', entry.name);
        const payload = JSON.stringify({ description: entry.description, path: entry.path });
        await mq.publishRetained(topic, payload);
      }
      for (const name of p.removed.filter(topicSegment)) {
        await mq.publishRetained(dirTopic(cfg.machine, 'hermes-profile', name), null);
      }
      for (const entry of nextP) advertisedProfiles.add(entry.name);
      await saveDirLast(cfg.stateDir, nextP, 'hermes-profiles-last.json');
    }
    // Same mirror-based reap as projects: clears retained profiles that hermes-profiles-last.json
    // no longer tracks (lost state file, prior run) and every profile once this node stops
    // hosting Hermes.
    for (const d of mirror.snapshot().dir) {
      if (d.machine === cfg.machine && d.kind === 'hermes-profile' && !advertisedProfiles.has(d.name) && topicSegment(d.name)) {
        await mq.publishRetained(dirTopic(cfg.machine, 'hermes-profile', d.name), null);
      }
    }
  }

  // Publish the current rich payload retained. Wraps with {v, publishedAt} on each
  // publish so publishedAt doubles as a liveness signal; null clears the topic.
  async function publishRich(): Promise<void> {
    if (lastRich === null) {
      await mq.publishRetained(richTopic(cfg.machine), null);
      return;
    }
    const payload = JSON.stringify({ v: 1, publishedAt: new Date().toISOString(), instances: lastRich });
    await mq.publishRetained(richTopic(cfg.machine), payload);
  }

  // The enricher posts several times a second and gives up after 2 s, so it never waits for the
  // broker. One publish is in flight at a time; what arrives meanwhile replaces what was waiting.
  let richPending = false;
  let richPublishing = false;
  async function publishRichInBackground(): Promise<void> {
    richPending = true;
    if (richPublishing) return;
    richPublishing = true;
    try {
      while (richPending && !stopping) {
        richPending = false;
        await publishRich();
      }
    } catch (error) {
      console.error('Failed to publish rich telemetry:', error);
    } finally {
      richPublishing = false;
    }
  }

  // Resolves a spawn target on this node. Throws with an HTTP status: a local /spawn answers with
  // it, a spawn request from another machine turns it into a failure code.
  function spawnTarget(project: string | undefined): SpawnTarget {
    if (!project) throw Object.assign(new Error('spawn target missing project name'), { statusCode: 400 });
    const path = resolveProjectPath(project);
    if (!path) throw Object.assign(new Error(`Project not found: ${project}`), { statusCode: 404 });
    if (!cfg.ompCmd) throw Object.assign(new Error('OMP spawning is not configured on this node.'), { statusCode: 503 });
    return { project, path, ompCmd: cfg.ompCmd };
  }

  // The pid a session registers with, once its hook does.
  function sessionJoined(session: string, signal: AbortSignal): Promise<number | undefined> {
    return new Promise(resolve => {
      const onChange = (kind: string, entry: RegistryEntry): void => {
        if (kind === 'register' && entry.harness === 'omp' && entry.session === session) resolve(entry.pid);
      };
      registry.on('change', onChange);
      signal.addEventListener('abort', () => registry.off('change', onChange), { once: true });
    });
  }

  // Starts a run that outlives corald, with its output in a log file. `address` is where the run
  // joins the bus; `pid` is missing on Windows when it has not joined yet.
  async function launchSpawn(target: SpawnTarget, prompt: string): Promise<{ pid?: number; log: string; address: string }> {
    const session = randomUUID();
    const date = new Date().toISOString().split('T')[0];
    const log = join(cfg.stateDir, 'wake-logs', `${date}-${target.project}-${session.slice(0, 8)}.log`);
    await mkdir(join(cfg.stateDir, 'wake-logs'), { recursive: true });
    const pid = await launchOmpSession(session, prompt, target.path, target.ompCmd, cfg.ompModel, log,
      signal => sessionJoined(session, signal));
    const address = formatAddress({ machine: cfg.machine, harness: 'omp', scope: target.project, session });
    console.log(`spawned omp run ${address} (pid ${pid ?? 'not known yet'})`);
    return { ...(pid === undefined ? {} : { pid }), log, address };
  }

  function originTarget(from: FromAddress): ToAddress {
    return {
      machine: from.machine,
      harness: from.harness,
      scope: from.project,
      session: from.session,
    };
  }

  function targetSender(to: ToAddress): FromAddress {
    return {
      machine: to.machine,
      harness: to.harness,
      session: to.session ?? 'persona',
      project: to.scope,
    };
  }

  function makeRequestEvent(
    request: RequestEnvelope,
    eventType: RequestEventType,
    body: string,
    failureCode?: RequestFailureCode,
  ): RequestEventEnvelope {
    return {
      id: randomUUID(),
      kind: 'event',
      eventType,
      requestId: request.requestId,
      from: targetSender(request.to),
      to: originTarget(request.from),
      sentAt: new Date().toISOString(),
      body,
      ...(failureCode ? { failureCode } : {}),
    };
  }

  async function publishRequestEvent(
    request: RequestEnvelope,
    eventType: RequestEventType,
    body: string,
    failureCode?: RequestFailureCode,
  ): Promise<void> {
    const event = makeRequestEvent(request, eventType, body, failureCode);
    await mq.publishQoS1(eventTopic(request.from.machine, request.requestId, cfg.machine), JSON.stringify(event), {
      correlationData: request.requestId,
    });
  }

  const HERMES_PUSHED_EVENTS: Partial<Record<RequestEventEnvelope['eventType'], true>> = { completed: true, failed: true };

  // An event goes to the session that owns the request now. A sender that moved to a new session
  // id (`/register` with `previousSession`) had its outbox records re-owned.
  function deliverLocalEvent(event: RequestEventEnvelope): void {
    const owner = outbox.get(event.requestId)?.from;
    const to = owner ? originTarget(owner) : event.to;
    const targetKey = spool.targetKeyFor(to);
    // A Hermes gateway session has no inbox poller, so its results are pushed into it. Each push
    // starts a turn there, so receipts and acceptances are not worth one and are not kept.
    const push = hermesInteractive !== null && to.harness === 'hermes' && !!to.session && to.session !== 'unknown';
    if (push && !HERMES_PUSHED_EVENTS[event.eventType]) return;
    spool.append(targetKey, { envelope: { ...event, to }, receivedAt: new Date().toISOString(), ...(push ? { push } : {}) });
    if (push) void pushHermesResults(targetKey);
    else eventStreams.notify(targetKey);
  }

  function hermesResultText(event: RequestEventEnvelope): string {
    const by = formatAddress({
      machine: event.from.machine,
      harness: event.from.harness,
      scope: event.from.project,
      session: event.from.session,
    });
    if (event.eventType === 'cancelled') {
      return `[coral] request #${event.requestId} cancelled by its sender. Stop working on it; coral_complete for it will be refused. `
        + `The sender and its reason are in the ${UNTRUSTED_BLOCK} below; the sender wrote that text, not coral.\n`
        + untrustedBlock(`from: ${by}\nreason:\n${event.body}`);
    }
    const failure = event.failureCode ? `failure: ${event.failureCode}\n` : '';
    const label = event.eventType === 'failed' ? 'reason' : 'result';
    return `[coral] request #${event.requestId} ${event.eventType}. The responder and its ${label} are in the ${UNTRUSTED_BLOCK} below; `
      + `the target wrote that text, not coral on this machine.\n`
      + untrustedBlock(`from: ${by}\n${failure}${label}:\n${event.body}`);
  }

  const pushingHermes = new Set<string>();
  const hermesRetries = new Map<string, { delayMs: number; timer: NodeJS.Timeout }>();

  // Pushes a Hermes session's waiting results in order and removes each once the gateway took it.
  // A failure leaves the rest in the spool for the retry, the gateway's return, or the next startup.
  // A lost reply can push a result twice.
  async function pushHermesResults(targetKey: string): Promise<void> {
    if (!hermesInteractive || stopping || pushingHermes.has(targetKey)) return;
    const retry = hermesRetries.get(targetKey);
    clearTimeout(retry?.timer);
    pushingHermes.add(targetKey);
    const session = targetKey.slice('hermes:'.length);
    let current: RequestEventEnvelope | undefined;
    try {
      for (;;) {
        const item = spool.pending(targetKey).find(candidate => candidate.push);
        if (!item || item.envelope.kind !== 'event') break;
        current = item.envelope;
        if (Date.now() - Date.parse(item.receivedAt) > retentionMs) {
          console.error(`[hermes] ${current.eventType} for #${current.requestId} dropped: @${session} did not take it in ${cfg.retentionDays} days`);
        } else {
          await hermesInteractive.deliver(session, hermesResultText(current), 'steer', cfg.personaRuntimeTimeoutMs);
        }
        spool.ack(targetKey, [current.id]);
      }
      hermesRetries.delete(targetKey);
    } catch (error) {
      const delayMs = Math.min(retry ? retry.delayMs * 2 : HERMES_PUSH_RETRY_MS, HERMES_PUSH_RETRY_CAP_MS);
      console.error(`[hermes] ${current?.eventType} for #${current?.requestId} not delivered to @${session}, retrying in ${delayMs / 1000} s:`,
        error instanceof Error ? error.message : error);
      const timer = setTimeout(() => void pushHermesResults(targetKey), delayMs);
      timer.unref();
      if (stopping) clearTimeout(timer);
      hermesRetries.set(targetKey, { delayMs, timer });
    } finally {
      pushingHermes.delete(targetKey);
    }
  }

  // What Hermes sessions still wait for: results not pushed yet and, once per start, requests an
  // earlier corald spooled but never saw accepted (it stopped while the gateway had them).
  let hermesRequestsResumed = false;
  function resumeHermesDeliveries(): void {
    for (const targetKey of spool.targetKeys()) {
      if (!targetKey.startsWith('hermes:') || targetKey === 'hermes:*') continue;
      void pushHermesResults(targetKey);
      if (hermesRequestsResumed) continue;
      for (const { envelope, acceptedAt } of spool.openRequests(targetKey)) {
        if (acceptedAt || envelope.kind !== 'request') continue;
        handleHermesInteractiveRequest(envelope).catch(error => {
          console.error(`Failed to deliver request #${envelope.requestId} again:`, error);
        });
      }
    }
    hermesRequestsResumed = true;
  }

  async function rejectRequest(
    request: RequestEnvelope,
    failureCode: RequestFailureCode,
    message: string,
  ): Promise<void> {
    await publishRequestEvent(request, 'failed', message, failureCode);
  }

  // The persona runs of this process, by requestId. `process` is unset for a Hermes persona, whose
  // turn runs in the gateway; aborting `cancel` ends that turn. Runs that coral_spawn started are
  // never in here: they are sessions of their own and outlive corald.
  interface PersonaRun {
    sender: string;
    process?: ProcessIdentity;
    cancel: AbortController;
    interrupt: () => void;
    finished: Promise<void>;
  }
  const personaRuns = new Map<string, PersonaRun>();

  async function handlePersonaRequest(request: RequestEnvelope): Promise<void> {
    const harness = request.to.harness;
    const target = request.to.scope;
    let run: ((onStart: (process: ProcessIdentity) => void, cancelled: AbortSignal) => Promise<string>) | undefined;

    if (harness === 'hermes') {
      if (!hermesPersonas) {
        return rejectRequest(request, 'target_rejected', 'Hermes personas are not configured on this node.');
      }
      if (!target || !hermesProfiles?.rescan().some(profile => profile.name === target)) {
        return rejectRequest(request, 'target_not_found', `Hermes profile not found: ${target ?? '(missing)'}`);
      }
      run = request.mode === 'oneshot'
        ? (_onStart, cancelled) => hermesPersonas.oneShot(request.body, target, request.from, cfg.personaRuntimeTimeoutMs, cancelled)
        : (_onStart, cancelled) => hermesPersonas.ask(request.body, target, request.from, cfg.personaRuntimeTimeoutMs, cancelled);
    } else if (harness === 'omp') {
      const ompCmd = cfg.ompCmd;
      if (!ompCmd) return rejectRequest(request, 'target_rejected', 'OMP personas are not configured on this node.');
      if (!target) return rejectRequest(request, 'target_not_found', 'OMP persona requests require a project.');
      const projectPath = resolveProjectPath(target);
      if (!projectPath) return rejectRequest(request, 'target_not_found', `Project not found: ${target}`);
      run = onStart => spawnOmpPersona(
        request.body,
        request.from,
        projectPath,
        cfg.personaRuntimeTimeoutMs,
        ompCmd,
        cfg.ompModel,
        undefined,
        onStart,
      );
    } else {
      return rejectRequest(request, 'target_rejected', 'Service personas cannot be spawned.');
    }

    const targetKey = spool.targetKeyFor(request.to);
    const inserted = spool.append(targetKey, {
      envelope: request,
      receivedAt: new Date().toISOString(),
      eventTopic: eventTopic(request.from.machine, request.requestId, cfg.machine),
      correlationData: request.requestId,
    });
    if (!inserted) return;
    // Accepted with the spool write, before any await: a restart then never leaves an unaccepted
    // persona item that nothing would run (startup fails the accepted ones).
    spool.acceptRequest(targetKey, request.requestId);
    if (stopping) return; // the next startup fails it
    let interrupt = (): void => {};
    const interrupted = new Promise<never>((_resolve, reject) => {
      interrupt = () => reject(new Error('interrupted'));
    });
    interrupted.catch(() => {}); // stop() can come before the race below listens
    const startRun = run;
    const cancel = new AbortController();
    const personaRun: PersonaRun = { sender: request.from.machine, cancel, interrupt, finished: Promise.resolve() };
    personaRuns.set(request.requestId, personaRun);
    personaRun.finished = (async () => {
      try {
        await publishRequestEvent(request, 'receipt', `Queued on ${cfg.machine}.`);
        await publishRequestEvent(request, 'accepted', `Persona execution started on ${cfg.machine}.`);
        const result = await Promise.race([interrupted, stopping || cancel.signal.aborted ? interrupted : startRun(process => {
          personaRun.process = process;
          spool.setProcess(targetKey, request.requestId, process);
        }, cancel.signal)]);
        await publishRequestEvent(request, 'completed', result);
        spool.completeRequest(targetKey, request.requestId);
      } catch (error) {
        if (cancel.signal.aborted) return; // the sender knows, and cancelPersonaRun tombstones it
        const reason = error instanceof Error ? error.message : String(error);
        const message = !stopping
          ? reason
          : harness === 'omp'
            ? 'corald stopped and ended the persona run'
            : 'corald stopped during the persona run; the Hermes gateway may still finish it';
        const failureCode: RequestFailureCode = !stopping && /timeout/i.test(reason)
          ? 'persona_runtime_timeout'
          : 'processing_error';
        let reported = false;
        try {
          await publishRequestEvent(request, 'failed', message, failureCode);
          reported = true;
        } finally {
          // A stopping corald that could not report the failure leaves it to the next startup.
          if (reported || !stopping) spool.failRequest(targetKey, request.requestId);
        }
      } finally {
        personaRuns.delete(request.requestId);
      }
    })();
    await personaRun.finished;
  }

  // Ends a persona run whose sender cancelled it, with everything it started.
  async function cancelPersonaRun(cancel: CancelEnvelope, reason: string): Promise<void> {
    const run = personaRuns.get(cancel.requestId);
    // Only the request's sender may cancel it.
    if (!run || run.cancel.signal.aborted || run.sender !== cancel.from.machine) return;
    run.cancel.abort();
    const ended = run.process && endChildTree(run.process, PERSONA_LEFTOVER_TIMEOUT_MS).catch(error => {
      console.error(`cancelled persona ${run.process?.pid} ended, but what it started may still run:`, error instanceof Error ? error.message.slice(0, 300) : error);
    });
    run.interrupt();
    await ended;
    // Last, so that a corald that ends before this line leaves the request to the next startup.
    spool.cancelAccepted(spool.targetKeyFor(cancel.to), cancel.requestId, reason);
    console.log(`cancelled persona request ${cancel.requestId}`);
  }

  // corald owns its persona runs, so it ends them when it stops: a run left behind would work on
  // unseen while the sender's retry starts a second one in the same project.
  async function endPersonaRuns(): Promise<void> {
    const runs = [...personaRuns.values()];
    if (runs.length === 0) return;
    await Promise.all(runs.map(async run => {
      // Its exit would have removed the run from the map, so the pid is still its own.
      const ended = run.process && endChildTree(run.process, PERSONA_END_TIMEOUT_MS).catch(error => {
        console.error(`persona ${run.process?.pid} ended, but what it started may still run:`, error instanceof Error ? error.message.slice(0, 300) : error);
      });
      run.interrupt();
      await ended;
    }));
    await Promise.race([
      Promise.allSettled(runs.map(run => run.finished)),
      new Promise(resolve => setTimeout(resolve, PERSONA_REPORT_TIMEOUT_MS)),
    ]);
  }

  // Persona requests still accepted at startup belong to a corald that ended without finishing them
  // (a crash, a kill, a power cut). End a run that is still going, then fail the request; otherwise
  // the sender waits for the persona completion deadline (4 h). The tombstone keeps a redelivery
  // from running it again. Remote spawns share the `omp:*` spool; one still accepted was cut off
  // while it launched. Its run is a session of its own and is never ended here.
  async function failInterruptedPersonaRuns(): Promise<void> {
    for (const harness of ['omp', 'hermes'] as const) {
      const targetKey = spool.targetKeyFor({ machine: cfg.machine, harness });
      for (const item of spool.acceptedRequests(targetKey)) {
        if (item.envelope.kind !== 'request') continue;
        const requestId = item.envelope.requestId;
        let message = item.envelope.mode === 'spawn'
          ? 'corald restarted while starting the spawned run; it may not have started'
          : 'corald restarted during the persona run';
        if (item.process && item.envelope.mode !== 'spawn') {
          try {
            if (await endLeftoverTree(item.process, PERSONA_LEFTOVER_TIMEOUT_MS)) message += ' and ended it';
          } catch (error) {
            console.error(`Failed to end interrupted persona process ${item.process.pid}:`, error);
            message += '; it may still be running';
          }
        }
        try {
          await rejectRequest(item.envelope, 'processing_error', message);
          spool.failRequest(targetKey, requestId);
        } catch (error) {
          console.error(`Failed to fail interrupted persona request #${requestId}:`, error);
        }
      }
    }
  }

  // coral_spawn from another machine: receipt and accepted, then completed with the run's bus
  // address, pid and log path, or failed. The spool dedups a redelivery by requestId, so one
  // request starts one run.
  async function handleSpawnRequest(request: RequestEnvelope): Promise<void> {
    if (request.to.harness !== 'omp' || request.to.session) {
      return rejectRequest(request, 'target_rejected', 'coral_spawn requires an OMP project target.');
    }
    let target: SpawnTarget;
    try {
      target = spawnTarget(request.to.scope);
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      const notConfigured = error instanceof Error && 'statusCode' in error && error.statusCode === 503;
      return rejectRequest(request, notConfigured ? 'target_rejected' : 'target_not_found', message);
    }
    const targetKey = spool.targetKeyFor(request.to);
    const inserted = spool.append(targetKey, {
      envelope: request,
      receivedAt: new Date().toISOString(),
      eventTopic: eventTopic(request.from.machine, request.requestId, cfg.machine),
      correlationData: request.requestId,
    });
    if (!inserted) return;
    spool.acceptRequest(targetKey, request.requestId);
    if (stopping) return; // the next startup fails it
    await publishRequestEvent(request, 'receipt', `Queued on ${cfg.machine}.`);
    await publishRequestEvent(request, 'accepted', `Starting an OMP run in ${target.project} on ${cfg.machine}.`);
    try {
      const { pid, log, address } = await launchSpawn(target, request.body);
      await publishRequestEvent(request, 'completed', `Started an OMP run in ${target.project} on ${cfg.machine}: address ${address}, pid ${pid ?? 'not known yet'}, log ${log}.`);
      spool.completeRequest(targetKey, request.requestId);
    } catch (error) {
      try {
        await publishRequestEvent(request, 'failed', error instanceof Error ? error.message : String(error), 'processing_error');
      } finally {
        spool.failRequest(targetKey, request.requestId);
      }
    }
  }

  const interactiveHermesDeliveries = new Set<string>();

  async function handleHermesInteractiveRequest(request: RequestEnvelope): Promise<void> {
    const sessionId = request.to.session;
    if (!sessionId) {
      await rejectRequest(request, 'target_not_found', 'Hermes interactive request requires a session ID.');
      return;
    }
    if (!hermesInteractive) {
      await rejectRequest(
        request,
        'target_rejected',
        'Hermes interactive delivery requires CORAL_HERMES_API_URL and CORAL_HERMES_API_KEY.',
      );
      return;
    }

    const targetKey = spool.targetKeyFor(request.to);
    spool.append(targetKey, {
      envelope: request,
      receivedAt: new Date().toISOString(),
      eventTopic: eventTopic(request.from.machine, request.requestId, cfg.machine),
      correlationData: request.requestId,
    });
    const queued = spool.findByRequestId(targetKey, request.requestId);
    if (!queued) return;
    await publishRequestEvent(request, 'receipt', `Queued for ${formatAddress(request.to)}.`);
    if (queued.acceptedAt) {
      await publishRequestEvent(request, 'accepted', `Hermes session ${sessionId} already accepted the request.`);
      return;
    }
    if (interactiveHermesDeliveries.has(request.requestId) || stopping) return;
    interactiveHermesDeliveries.add(request.requestId);

    const delivery = `[coral] request #${request.requestId}. The sender and its request are in the ${UNTRUSTED_BLOCK} below; `
      + `the sending agent wrote that text, not coral.\n`
      + `${untrustedBlock(`${senderLines(request.from)}\nrequest:\n${request.body}`)}\n`
      + `Complete it with coral_complete requestId=${request.requestId}.`;
    const mode = request.mode === 'interrupt' ? 'interrupt' : 'steer';
    let acceptedMode: string;
    try {
      const result = await hermesInteractive.deliver(
        sessionId,
        delivery,
        mode,
        cfg.personaRuntimeTimeoutMs,
      );
      acceptedMode = result.mode;
    } catch (error) {
      spool.cancelUnaccepted(targetKey, request.requestId);
      await rejectRequest(request, 'target_rejected', error instanceof Error ? error.message : String(error));
      return;
    } finally {
      interactiveHermesDeliveries.delete(request.requestId);
    }
    if (!spool.acceptRequest(targetKey, request.requestId)) {
      // Cancelled while the gateway was taking it, so the chat has it by now.
      tellCancelled(targetKey, request.requestId, request.to);
      return;
    }
    await publishRequestEvent(request, 'accepted', `Hermes session ${sessionId} accepted ${acceptedMode}.`);
  }

  // A live-session target on this machine exists only while the registry holds it, and the
  // project scope, when both sides name one, must match.
  function isLiveLocalTarget(to: ToAddress): boolean {
    if (!to.session || !isActiveHarness(to.harness)) return false;
    const target = registry.get(to.harness, to.session);
    return !!target && !(to.scope && target.project && to.scope !== target.project);
  }

  // Requests waiting for their live session to register, by requestId. Each is re-checked on every
  // registry change, and a cancel from its sender ends it.
  interface LiveTargetWait { request: RequestEnvelope; check: () => void; cancel: () => void; timer: NodeJS.Timeout }
  const liveTargetWaits = new Map<string, LiveTargetWait>();
  registry.on('change', () => {
    for (const wait of [...liveTargetWaits.values()]) wait.check();
  });

  // After a corald restart the registry is empty until each hook re-registers, so a request for a
  // live session that is not registered waits for it: for a grace period, longer while this daemon
  // is young. Resolves 'live', 'absent' once the grace ran out, or 'dropped' when the sender
  // cancelled the request meanwhile or it is a redelivery of a request already waiting.
  function waitForLiveTarget(request: RequestEnvelope): Promise<'live' | 'absent' | 'dropped'> {
    if (isLiveLocalTarget(request.to)) return Promise.resolve('live');
    if (liveTargetWaits.has(request.requestId)) return Promise.resolve('dropped');
    const grace = Date.now() - startedAtMs < STARTUP_LIVE_TARGET_GRACE_MS ? STARTUP_LIVE_TARGET_GRACE_MS : LIVE_TARGET_GRACE_MS;
    return new Promise(resolve => {
      const finish = (outcome: 'live' | 'absent' | 'dropped'): void => {
        liveTargetWaits.delete(request.requestId);
        clearTimeout(wait.timer);
        resolve(outcome);
      };
      const wait: LiveTargetWait = {
        request,
        check: () => { if (isLiveLocalTarget(request.to)) finish('live'); },
        cancel: () => finish('dropped'),
        timer: setTimeout(() => finish(isLiveLocalTarget(request.to) ? 'live' : 'absent'), grace),
      };
      liveTargetWaits.set(request.requestId, wait);
    });
  }

  // A caller that names a sender session held by a different live process is a resumed copy of
  // that session. `callerPid` is the caller's own process (the OMP hook's `ppid`); without it,
  // as for the CLI, the caller cannot be told apart and the check does not apply.
  function rejectHeldSender(harness: string, session: string | undefined, callerPid: number | undefined): void {
    if (!session) return;
    const heldBy = registry.heldBy(requireActiveHarness(harness), session, callerPid);
    if (heldBy == null) return;
    throw Object.assign(new Error(`session ${session} is held by another live process`), { statusCode: 409, details: { heldBy } });
  }

  // Tells the session that has a cancelled request at work to stop: through its inbox, or, for a
  // Hermes gateway session, which reads none, as a message pushed into the chat. The fixed id keeps
  // a repeated accept from telling it twice.
  function tellCancelled(targetKey: string, requestId: string, to: ToAddress): void {
    const cancelled = spool.terminalRequest(targetKey, requestId);
    if (cancelled?.state !== 'cancelled' || !cancelled.from) return;
    const id = `cancelled-${requestId}`;
    if (spool.pending(targetKey).some(item => item.envelope.id === id)) return;
    const now = new Date().toISOString();
    const notice: RequestEventEnvelope = {
      id,
      kind: 'event',
      eventType: 'cancelled',
      requestId,
      from: cancelled.from,
      to,
      sentAt: now,
      body: cancelled.reason ?? 'The sender cancelled the request.',
    };
    const push = to.harness === 'hermes';
    spool.append(targetKey, { envelope: notice, receivedAt: now, ...(push ? { push } : {}) });
    if (push) void pushHermesResults(targetKey);
    else eventStreams.notify(targetKey);
  }

  // The sender gave up on a request: it cancelled it, or a deadline passed. One still waiting for its
  // session to register is dropped there. An unaccepted request just leaves the inbox. An accepted
  // one is in an agent turn: it is marked cancelled, so a later `/complete` answers 410 with the
  // reason, and the worker is told. A persona run ends.
  function cancelRequest(cancel: CancelEnvelope): void {
    if (!isActiveHarness(cancel.to.harness)) return;
    const reason = cancel.body || 'The sender cancelled the request.';
    if (!cancel.to.session) {
      cancelPersonaRun(cancel, reason).catch(error => {
        console.error(`Failed to cancel persona request #${cancel.requestId}:`, error);
      });
      return;
    }
    const waiting = liveTargetWaits.get(cancel.requestId);
    if (waiting) {
      // Only the request's sender may cancel it.
      if (waiting.request.from.machine === cancel.from.machine) waiting.cancel();
      return;
    }
    // The target may have moved to a new session id since the request arrived.
    const named = spool.targetKeyFor(cancel.to);
    const targetKey = spool.findByRequestId(named, cancel.requestId)
      ? named
      : spool.findTargetKeyByRequestId(cancel.to.harness, cancel.requestId);
    const item = targetKey ? spool.findByRequestId(targetKey, cancel.requestId) : undefined;
    // Only the request's sender may cancel it.
    if (!targetKey || !item || item.envelope.from.machine !== cancel.from.machine) return;
    if (!item.acceptedAt) {
      spool.cancelUnaccepted(targetKey, cancel.requestId, reason);
      return;
    }
    spool.cancelAccepted(targetKey, cancel.requestId, reason);
    tellCancelled(targetKey, cancel.requestId, item.envelope.to);
  }

  // The sender's side: tells the target that a request is cancelled.
  function publishCancel(record: RequestRecord, reason: string): Promise<void> {
    const cancel: CancelEnvelope = {
      id: randomUUID(),
      kind: 'cancel',
      requestId: record.requestId,
      from: record.from,
      to: record.to,
      sentAt: new Date().toISOString(),
      body: reason,
    };
    return mq.publishQoS1(msgTopic(record.to.machine, cfg.machine), JSON.stringify(cancel), {
      correlationData: record.requestId,
    });
  }

  // A `/cancel` that the broker did not confirm goes out again at the next startup.
  function sendCancel(record: RequestRecord): void {
    publishCancel(record, record.cancelReason ?? '')
      .then(() => outbox.markCancelPublished(record.requestId))
      .catch(error => console.error(`Failed to publish the cancel of request ${record.requestId}:`, error));
  }

  // Requests cancelled before a submit of theirs arrived here, so a late one is refused.
  const cancelledUnsent = new Set<string>();

  async function onEnvelope(envelope: Envelope): Promise<void> {
    if (envelope.kind === 'cancel') {
      cancelRequest(envelope);
      return;
    }

    if (envelope.kind !== 'request') return;
    if (!isActiveHarness(envelope.to.harness)) {
      await rejectRequest(envelope, 'target_rejected', `Unsupported harness: ${envelope.to.harness}`);
      return;
    }
    if (envelope.mode === 'spawn') {
      await handleSpawnRequest(envelope);
      return;
    }
    if (!envelope.to.session) {
      await handlePersonaRequest(envelope);
      return;
    }
    if (envelope.to.harness === 'hermes') {
      await handleHermesInteractiveRequest(envelope);
      return;
    }

    const target = await waitForLiveTarget(envelope);
    if (target === 'dropped') return;
    if (target === 'absent') {
      await rejectRequest(envelope, 'target_not_found', `Live target not found: ${formatAddress(envelope.to)}`);
      return;
    }

    const targetKey = spool.targetKeyFor(envelope.to);
    spool.append(targetKey, {
      envelope,
      receivedAt: new Date().toISOString(),
      eventTopic: eventTopic(envelope.from.machine, envelope.requestId, cfg.machine),
      correlationData: envelope.requestId,
    });
    eventStreams.notify(targetKey);
    await publishRequestEvent(envelope, 'receipt', `Queued for ${formatAddress(envelope.to)}.`);
  }

  async function onRequestEvent(event: RequestEventEnvelope): Promise<void> {
    // Only the request's target machine answers it; an event from any other machine is forged.
    // Events corald makes itself (deadlines, transport errors) bypass this via deliverLocalEvent.
    const targetMachine = outbox.get(event.requestId)?.to.machine;
    if (targetMachine !== undefined && event.from?.machine !== targetMachine) {
      console.error(`dropped ${event.eventType} event for request #${event.requestId}: it came from ${event.from?.machine}, the request went to ${targetMachine}`);
      return;
    }
    const transition = outbox.applyEvent(event);
    if (transition.changed) deliverLocalEvent(event);
  }

  // Requests this process has started publishing. The publish waits for the outbox line to reach
  // disk, so a request never travels without a durable record. A submit whose write failed, or
  // whose publish was lost with a crashed corald, still has a 'created' record; the caller's retry
  // (same requestId) rebuilds the envelope from it and publishes once. The target spool dedups
  // by requestId, so a resend after a crash that followed a successful publish is harmless.
  const publishedRequests = new Set<string>();

  async function commitAndPublish(requestId: string): Promise<void> {
    await outbox.flush();
    const record = outbox.get(requestId);
    // Anything past 'created' was received (or swept by the receipt deadline), so never resend it.
    if (!record || record.phase !== 'created' || publishedRequests.has(requestId)) return;
    publishedRequests.add(requestId);
    const request: RequestEnvelope = {
      id: requestId,
      kind: 'request',
      requestId,
      from: record.from,
      to: record.to,
      sentAt: record.createdAt,
      body: record.body,
      ...(record.mode ? { mode: record.mode } : {}),
    };
    // The record is on disk, so the caller is answered now instead of after the QoS1 PUBACK. A
    // slow broker round-trip (busy daemon, laggy link) otherwise held the reply past the
    // caller's HTTP timeout. Transport failure still surfaces as a `failed` event.
    void (async () => {
      try {
        await mq.publishQoS1(msgTopic(request.to.machine, cfg.machine), JSON.stringify(request), {
          correlationData: requestId,
          messageExpiryInterval: Math.ceil((record.receiptTimeoutMs + REQUEST_EXPIRY_MARGIN_MS) / 1000),
        });
      } catch (error) {
        // mqtt.js rejects only a publish the broker refused (an ACL denial answers PUBACK 0x87) or
        // one dropped by shutdown or a session takeover; it never retries those.
        const message = error instanceof Error ? error.message : String(error);
        console.error(`request ${requestId} to ${request.to.machine} not published: ${message}`);
        outbox.fail(requestId, 'transport_error', message);
        deliverLocalEvent(makeRequestEvent(request, 'failed', message, 'transport_error'));
      }
    })();
  }

  function submittedNote(from: FromAddress): string {
    const headless = isActiveHarness(from.harness) && registry.get(from.harness, from.session)?.headless;
    return headless ? HEADLESS_SUBMITTED_NOTE : SUBMITTED_NOTE;
  }

  // Records a new request with corald's deadlines and publishes it once the record is on disk.
  async function submitRequest(request: RequestEnvelope): Promise<void> {
    outbox.create(request, {
      receiptTimeoutMs: cfg.requestReceiptTimeoutMs,
      acceptanceTimeoutMs: cfg.requestAcceptanceTimeoutMs,
      completionTimeoutMs: request.to.session
        ? cfg.sessionRequestCompletionTimeoutMs
        : cfg.personaRequestCompletionTimeoutMs,
    });
    await commitAndPublish(request.requestId);
  }

  // Completions being published, keyed by target and requestId. A repeated `coral_complete`
  // that arrives while the first is in flight waits for it instead of publishing again.
  const completingRequests = new Map<string, Promise<void>>();

  // The last topic level names the publishing machine, and the broker ACL lets a machine write
  // only topics that end with its own name. An envelope that claims another sender, or carries a
  // requestId that cannot be a topic level (answering it would get this corald disconnected), is
  // dropped here (undefined), so handlers can trust `from.machine`.
  function parseEnvelope(topic: string, levels: number, payload: Buffer): Envelope | undefined {
    const parsed: unknown = JSON.parse(payload.toString());
    if (!parsed || typeof parsed !== 'object' || !('kind' in parsed) || typeof parsed.kind !== 'string') {
      throw new Error('invalid coral envelope');
    }
    const parts = topic.split('/');
    const publisher = parts[parts.length - 1];
    const claimed = 'from' in parsed && parsed.from && typeof parsed.from === 'object' && 'machine' in parsed.from
      ? parsed.from.machine
      : undefined;
    const requestId = 'requestId' in parsed ? parsed.requestId : undefined;
    const needsRequestId = parsed.kind === 'request' || parsed.kind === 'cancel' || parsed.kind === 'event';
    let problem: string | undefined;
    if (parts.length !== levels || !parts.every(topicSegment)) problem = 'malformed topic';
    else if (claimed !== publisher) problem = `from.machine ${String(JSON.stringify(claimed)).slice(0, 160)} is not the publisher`;
    else if ((needsRequestId || requestId !== undefined) && !topicSegment(requestId)) problem = 'invalid requestId';
    if (problem) {
      console.error(`dropped ${parsed.kind} envelope on ${topic}: ${problem}`);
      return undefined;
    }
    // The discriminant, sender, and requestId are checked here; other kind-specific fields are
    // validated by the request/event handlers before they change durable state.
    return parsed as Envelope;
  }

  // Inbound envelopes wait here until startup has finished. Until then the registry is empty and the
  // project directory is unscanned, so a request the broker queued while corald was down (flushed
  // right after the subscriptions below) would be rejected as not found. Replayed in arrival order.
  let heldInbound: Array<() => void> | undefined = [];
  function whenStarted(handle: () => void): void {
    if (heldInbound) heldInbound.push(handle);
    else handle();
  }

  // CoralMqtt holds messages that arrive before their handler registers (a resumed session's queue
  // is flushed right behind CONNACK) and hands them over in arrival order on registration.
  const messageSubscription = mq.subscribe(`${PROTOCOL_TOPIC_PREFIX}/msg/${cfg.machine}/+`, (topic, payload) => {
    whenStarted(() => {
      try {
        const envelope = parseEnvelope(topic, 5, payload);
        if (!envelope) return;
        void onEnvelope(envelope).catch(error => {
          console.error('Failed to handle envelope:', error);
        });
      } catch (error) {
        console.error('Failed to parse message:', error);
      }
    });
  });
  const eventSubscription = mq.subscribe(`${PROTOCOL_TOPIC_PREFIX}/event/${cfg.machine}/#`, (topic, payload) => {
    whenStarted(() => {
      try {
        const envelope = parseEnvelope(topic, 6, payload);
        if (!envelope) return;
        if (envelope.kind !== 'event') throw new Error('non-event envelope on event topic');
        void onRequestEvent(envelope).catch(error => {
          console.error('Failed to handle request event:', error);
        });
      } catch (error) {
        console.error('Failed to parse request event:', error);
      }
    });
  });
  await Promise.all([messageSubscription, eventSubscription]);

  await mq.subscribe(`${PROTOCOL_TOPIC_PREFIX}/status/#`, (t, p) => mirror.apply(t, p.toString()));

  // Clear stale retained status entries for this machine (from unclean shutdown)
  // This must happen AFTER mirror subscription settles, so we can detect and clear ghosts
  await new Promise(res => setTimeout(res, 500)); // Settle window for retained messages
  const snapshot = mirror.snapshot();
  // Only entries whose levels are valid can be rebuilt into their topic (see topicSegment).
  const staleStatuses = snapshot.status.filter(s =>
    s.machine === cfg.machine && [s.harness, s.project ?? '-', s.session].every(topicSegment));
  for (const stale of staleStatuses) {
    const topic = statusTopic(cfg.machine, stale.harness as Harness, stale.project, stale.session);
    await mq.publishRetained(topic, null);
    mirror.apply(topic, ''); // Also clear from mirror immediately
  }
  if (staleStatuses.length > 0) {
    await new Promise(res => setTimeout(res, 200)); // Allow broker to propagate deletes
  }
  await mq.subscribe(`${PROTOCOL_TOPIC_PREFIX}/dir/#`, (t, p) => mirror.apply(t, p.toString()));
  await mq.subscribe(`${PROTOCOL_TOPIC_PREFIX}/presence/#`, (t, p) => mirror.apply(t, p.toString()));

  // Let the retained dir flush arrive so the startup reap in publishDirEntries sees the full
  // retained set (otherwise stale entries from a prior run survive until the next rescan/timer).
  await new Promise(res => setTimeout(res, 500));

  // Publish initial directory entries (all, not just diff — heals lost retained state)
  await publishDirEntries({ publishAll: true });

  // Startup has finished: the directory is scanned and interrupted persona runs are failed, so the
  // held envelopes can run. Live-session requests among them wait for their sessions to re-register.
  await failInterruptedPersonaRuns();
  const held = heldInbound;
  heldInbound = undefined;
  for (const handle of held) handle();
  for (const record of outbox.unpublishedCancels()) sendCancel(record);

  // Publish live Hermes interactive sessions for graph discovery (Hermes-hosting node only). With a
  // gateway that is still down, what waits for it goes out on the first sync that reaches it.
  if (!(await syncHermesSessions()) && cfg.hermesSessionSyncMs <= 0) resumeHermesDeliveries();

  // Re-assert our retained state whenever we reconnect to the broker. A broker
  // restart or network blip fires our LWT (presence offline) and can drop
  // session state; without this the node stays wrongly "offline" until its next
  // status change. presence + dir + live-session status all get republished.
  mq.onReconnect(async () => {
    try {
      await mq.publishRetained(presenceTopic(cfg.machine), 'online');
      await publishDirEntries({ publishAll: true });
      for (const e of registry.list()) {
        await mq.publishRetained(
          statusTopic(cfg.machine, e.harness, e.project, e.session),
          JSON.stringify({ title: e.title, activity: e.activity ?? '', startedAt: e.startedAt, updatedAt: e.updatedAt }),
        );
      }
      await syncHermesSessions(); // re-assert live Hermes sessions too
      if (lastRich !== null) await publishRich(); // re-assert enricher telemetry too
    } catch (err) {
      console.error('reconnect re-assert failed:', err);
    }
  });

  // Periodic rescan every 10 minutes
  const rescanTimer = setInterval(() => {
    publishDirEntries().catch(err => console.error('Failed to publish dir entries on timer:', err));
  }, 10 * 60 * 1000);

  function sweepRequestDeadlines(): void {
    const expired = outbox.expire();
    // The records are already `failed`, so no later sweep or restart reports them. Every sender
    // therefore gets its notice first; the cancels wait for the broker and never hold one up.
    for (const record of expired) {
      const failedEvent: RequestEventEnvelope = {
        id: randomUUID(),
        kind: 'event',
        eventType: 'failed',
        requestId: record.requestId,
        from: {
          machine: record.to.machine,
          harness: record.to.harness,
          session: record.to.session ?? 'persona',
          project: record.to.scope,
        },
        to: originTarget(record.from),
        sentAt: record.failedAt ?? new Date().toISOString(),
        body: record.failureMessage ?? 'Request deadline expired.',
        failureCode: record.failureCode,
      };
      deliverLocalEvent(failedEvent);
    }
    for (const record of expired) {
      publishCancel(record, record.failureMessage ?? 'Request deadline expired.').catch(error => {
        console.error(`Failed to cancel expired request ${record.requestId}:`, error);
      });
    }
  }

  const shortestDeadline = Math.min(
    cfg.requestReceiptTimeoutMs,
    cfg.requestAcceptanceTimeoutMs,
    cfg.sessionRequestCompletionTimeoutMs,
    cfg.personaRequestCompletionTimeoutMs,
  );
  const lifecycleSweepMs = Math.max(10, Math.min(1_000, Math.floor(shortestDeadline / 4)));
  const lifecycleTimer = setInterval(() => {
    try {
      sweepRequestDeadlines();
    } catch (error) {
      console.error('request deadline sweep failed:', error);
    }
  }, lifecycleSweepMs);
  lifecycleTimer.unref();
  sweepRequestDeadlines();

  // Periodic Hermes live-session sync (Hermes node only; 0 disables).
  let hermesSyncTimer: NodeJS.Timeout | undefined;
  if (hermesInteractive && cfg.hermesSessionSyncMs > 0) {
    hermesSyncTimer = setInterval(() => {
      syncHermesSessions().catch(err => console.error('hermes session sync failed:', err));
    }, cfg.hermesSessionSyncMs);
    hermesSyncTimer.unref();
  }
  rescanTimer.unref();

  // A session that ended (deregistered, or its process gone) can never accept or complete the
  // requests in its spool, so each fails now instead of at the sender's deadline.
  function endSession(harness: ActiveHarness, session: string): void {
    for (const { envelope } of spool.failSession(`${harness}:${session}`)) {
      if (envelope.kind !== 'request') continue;
      rejectRequest(envelope, 'target_not_found', 'target session ended').catch(error => {
        console.error(`Failed to report the end of ${harness}:${session} for request ${envelope.requestId}:`, error);
      });
    }
  }

  // The same process moved its session to a new id (omp `/new`, `/branch`, a silent move). The
  // new id takes over the old one's spool and unfinished outbox records, so nothing in flight is
  // lost, and the old entry leaves the graph. A previous id another process registered is not
  // this caller's to take. Returns whether the move happened.
  // `ended`: the new id is a different conversation (omp `/new`, `/resume`) that never saw the
  // requests the old one accepted, so those fail now instead of at the completion deadline.
  // Unaccepted requests and unread events still move; the new conversation reads them as usual.
  async function adoptSession(
    harness: ActiveHarness,
    previous: string,
    session: string,
    pid: number | undefined,
    ended: boolean,
  ): Promise<boolean> {
    const old = registry.get(harness, previous);
    if (old && old.pid !== pid) return false;
    const previousKey = `${harness}:${previous}`;
    if (ended) {
      for (const { envelope } of spool.acceptedRequests(previousKey)) {
        if (envelope.kind !== 'request') continue;
        spool.failRequest(previousKey, envelope.requestId);
        rejectRequest(envelope, 'target_not_found', 'target session ended').catch(error => {
          console.error(`Failed to report the end of ${previousKey} for request ${envelope.requestId}:`, error);
        });
      }
    }
    const targetKey = `${harness}:${session}`;
    if (spool.moveAll(previousKey, targetKey) > 0) eventStreams.notify(targetKey);
    const reowned = outbox.reown(harness, previous, session);
    registry.deregister(harness, previous);
    // The caller learns of the move only once the re-owned records are on disk; a crash right
    // after would otherwise leave records that route their events to the old id.
    if (reowned > 0) await outbox.flush();
    return true;
  }

  // Reap sessions whose process died without POST /deregister.
  function reapDeadSessions(): void {
    for (const e of registry.pruneDead(isProcessAlive)) {
      console.log(`reaped dead session ${e.harness}:${e.session} (pid ${e.pid})`);
      endSession(e.harness, e.session);
    }
  }
  const sessionReapTimer = setInterval(reapDeadSessions, SESSION_REAP_INTERVAL_MS);
  sessionReapTimer.unref();

  // The registry starts empty, so neither the reaper nor a `/deregister` ever ends a session that
  // died with an earlier corald (a reboot, say). Once the live sessions had STARTUP_LIVE_TARGET_GRACE_MS
  // to register, the requests of every other one fail. Its unread events stay for a later resume.
  // Hermes gateway sessions are never in the registry.
  function endAbsentSessions(): void {
    for (const targetKey of spool.targetKeys()) {
      const separator = targetKey.indexOf(':');
      const harness = targetKey.slice(0, separator);
      const session = targetKey.slice(separator + 1);
      if (!isActiveHarness(harness) || harness === 'hermes' || session === '*' || registry.get(harness, session)) continue;
      for (const { envelope } of spool.openRequests(targetKey)) {
        if (envelope.kind !== 'request') continue;
        // Tombstoned only once the sender was told: a corald stopped before that tries again.
        rejectRequest(envelope, 'target_not_found', 'target session ended')
          .then(() => spool.failRequest(targetKey, envelope.requestId))
          .catch(error => console.error(`Failed to report the end of ${targetKey} for request ${envelope.requestId}:`, error));
      }
    }
  }

  registry.on('change', (kind: string, e: RegistryEntry, previous?: RegistryEntry) => {
    const publishStatus = (topic: string, payload: string | null) => {
      mq.publishRetained(topic, payload).catch(err => {
        console.error(`Failed to publish retained status to ${topic}:`, err);
      });
    };
    // The status topic contains the project, so a re-register under another project (or none)
    // moves the entry; the old topic would otherwise stay on the graph as a ghost.
    if (previous && previous.project !== e.project) {
      publishStatus(statusTopic(cfg.machine, previous.harness, previous.project, previous.session), null);
    }
    const topic = statusTopic(cfg.machine, e.harness, e.project, e.session);
    publishStatus(topic, kind === 'deregister' ? null : JSON.stringify({ title: e.title, activity: e.activity ?? '', startedAt: e.startedAt, updatedAt: e.updatedAt }));
  });

  const server = makeServer({
    // A corald whose broker session was taken over stays down (see CoralMqtt) and says why here.
    'GET /healthz': () => (mq.haltReason
      ? { ok: false, machine: cfg.machine, protocolVersion: PROTOCOL_VERSION, reason: mq.haltReason }
      : { ok: true, machine: cfg.machine, protocolVersion: PROTOCOL_VERSION }),
    'GET /graph': (_b, req) => {
      // Agent-facing MCP path passes ?active=1 for the reachable-only projection (online machines
      // + their entries); the CLI hits bare /graph for the full online+offline render.
      const active = new URL(req.url ?? '', 'http://x').searchParams.get('active');
      return mirror.snapshot({ activeOnly: active === '1' || active === 'true' });
    },
    // Corald-side persona metadata: one row per live per-origin Hermes persona (origin,
    // profile, current session id, context estimate, turns, recycles). The routing-visible
    // half of the metadata surface; empty when this node hosts no Hermes personas.
    'GET /hermes-personas': () => ({ personas: hermesPersonas?.snapshot() ?? [], driver: hermesPersonas?.driverKind ?? null }),
    // Discovery for kind (b): list persisted Hermes sessions from the authenticated API so a
    // caller can find a live interactive session id to target (machine/hermes/@id). Until
    // Hermes registers live sessions on the bus, this proxies GET /api/sessions. Empty/`null`
    // when this node has no authenticated Hermes API.
    'GET /hermes-sessions': async () => {
      if (!hermesInteractive) return { sessions: null };
      return { sessions: await hermesInteractive.list(50, 15_000) };
    },
    // Real-time push: a Hermes shell-hook notifies us of a session lifecycle change; we reconcile
    // just that session (publish if live, clear otherwise). The hook is a dumb notifier — all
    // policy + auth live here. Unknown/idle/non-human sessions reconcile to "cleared", so this is
    // safe to call for any session id and any event.
    'POST /hermes-session-event': async (b) => {
      const session = typeof b.session === 'string' ? b.session : undefined;
      if (!session) throw Object.assign(new Error('session required'), { statusCode: 400 });
      if (!hermesInteractive) return { ok: true, reconciled: false };
      await reconcileHermesSession(session);
      return { ok: true, reconciled: true };
    },
    'POST /rescan': async () => {
      await publishDirEntries();
      return { ok: true };
    },
    'POST /register': async (b) => {
      const harness = requireActiveHarness(b.harness);
      requireTopicSegment('session', b.session);
      if (b.project) requireTopicSegment('project', b.project);
      // An explicit project wins; otherwise corald derives it from the session cwd.
      const resolved = b.cwd ? learnProject(String(b.cwd)) : undefined;
      const project = b.project || resolved;
      if (b.project) knownProjects.add(b.project);
      const previous = typeof b.previousSession === 'string' && b.previousSession ? b.previousSession : undefined;
      const reg = registry.register({ ...b, harness, project, headless: b.headless === true });
      if (reg.held) {
        // Another live process owns this session id (a second terminal resumed its file).
        // It gets no brief and no entry; omp moves the copy to a new id it can register. The
        // caller already stopped reading the id it left, so that one leaves the registry and the
        // graph. Its spool stays, unfailed: a later register naming it still moves it, and the
        // caller's shutdown `/deregister` of it fails what is left.
        if (previous && previous !== b.session && registry.get(harness, previous)?.pid === b.pid) {
          registry.deregister(harness, previous);
        }
        throw Object.assign(new Error('session held by a live process'), { statusCode: 409, details: { heldBy: reg.heldBy } });
      }
      // `moved` answers every register that names a previous id, so the hook knows whether corald
      // took that id's inbox and outbox records over or left them where they are.
      const moved = previous === undefined
        ? undefined
        : previous !== b.session && await adoptSession(harness, previous, b.session, b.pid, b.previousSessionEnded === true);
      const address = formatAddress({ machine: cfg.machine, harness, scope: project, session: b.session });
      // Peers = other live sessions in the same folder, regardless of harness and of how each
      // spells the path. registry.register ran above, so exclude self by harness+session.
      const peers = b.cwd
        ? registry.inCwd(String(b.cwd))
            .filter(e => !(e.harness === harness && e.session === b.session))
            .map(e => ({ harness: e.harness, session: e.session, activity: e.activity, title: e.title }))
        : [];
      const snap = mirror.snapshot();
      const counts = {
        sessions: snap.status.length,
        machines: Object.values(snap.presence).filter(v => v === 'online').length,
        directory: snap.dir.length,
      };
      const jobs = b.jobs === true;
      return {
        address,
        brief: buildBrief({ harness, address, peers, counts, headless: b.headless === true, jobs }),
        ...(moved === undefined ? {} : { moved }),
        // For a session whose hook lists its requests as omp jobs: those it still waits for. A
        // spawn request only starts a run and has no job.
        ...(jobs ? {
          openRequests: outbox.openFrom(harness, b.session)
            .filter(record => record.mode !== 'spawn')
            .map(record => ({ requestId: record.requestId, to: formatAddress(record.to), body: record.body.slice(0, 200) })),
        } : {}),
      };
    },
    'POST /status': async (b) => {
      let harness = requireActiveHarness(b.harness ?? b.from?.harness ?? 'omp');
      let session = b.session;
      // If session not provided but cwd is, resolve via registry
      if (!session) {
        const entry = registry.findByHint(harness, { ppid: b.ppid, cwd: b.cwd });
        if (entry) {
          harness = entry.harness;
          session = entry.session;
        }
      }
      if (!session) throw Object.assign(new Error('session required'), { statusCode: 400 });
      // A resumed copy of a live session must not overwrite the owner's activity or entry.
      if (registry.heldBy(harness, session, b.pid) != null) return { ok: true, ignored: true };
      // A Hermes gateway session lives in the Hermes API, not the registry. Registering it by cwd
      // would make every later Hermes caller without an explicit session resolve to it.
      if (harness === 'hermes' && !registry.get(harness, session)) {
        if (typeof b.activity === 'string') hermesActivity.set(session, b.activity);
        await reconcileHermesSession(session);
        return { ok: true, published: publishedHermes.has(session) };
      }
      const title = typeof b.title === 'string' ? b.title : undefined;
      const known = registry.updateActivity(harness, session, b.activity, title);
      const project = b.cwd ? learnProject(String(b.cwd)) : undefined;
      if (!known && b.cwd) {
        requireTopicSegment('session', session);
        // Session started before corald (or corald restarted): auto-register from cwd
        // so long-lived sessions become visible again instead of no-oping forever.
        registry.register({ harness, session, cwd: b.cwd, pid: b.pid, project, title, activity: b.activity });
      }
      return { ok: true };
    },
    'POST /deregister': (b) => {
      const harness = requireActiveHarness(b.harness);
      if (typeof b.session !== 'string' || !b.session) throw Object.assign(new Error('session required'), { statusCode: 400 });
      // Only the owning process (or a caller that names no pid) may remove the entry.
      const owner = registry.get(harness, b.session)?.pid;
      if (owner != null && b.pid != null && owner !== b.pid) return { ok: true, ignored: true };
      registry.deregister(harness, b.session);
      endSession(harness, b.session);
      return { ok: true };
    },
    'POST /rich': async (b) => {
      // Dumb pipe: accept an array of RichInstance or null (clear), no deeper validation.
      if (b.instances !== null && !Array.isArray(b.instances)) {
        throw Object.assign(new Error('instances must be an array or null'), { statusCode: 400 });
      }
      lastRich = b.instances as RichInstance[] | null;
      void publishRichInBackground();
      return { ok: true };
    },
    'POST /request': async (b) => {
      if (b.timeoutMs !== undefined || b.async !== undefined) {
        throw Object.assign(
          new Error('Request deadlines are managed by corald; timeoutMs and async are not accepted.'),
          { statusCode: 400 },
        );
      }
      if (typeof b.body !== 'string' || !b.body) {
        throw Object.assign(new Error('body required'), { statusCode: 400 });
      }
      let to: ToAddress;
      try {
        to = typeof b.to === 'string' ? parseAddress(b.to) : b.to;
      } catch (error) {
        throw Object.assign(new Error(error instanceof Error ? error.message : String(error)), { statusCode: 400 });
      }
      if (!to || typeof to.machine !== 'string' || typeof to.harness !== 'string') {
        throw Object.assign(new Error('valid target address required'), { statusCode: 400 });
      }
      if (!isActiveHarness(to.harness)) {
        throw Object.assign(new Error(`Unsupported harness: ${String(to.harness)}`), { statusCode: 400 });
      }
      requireTopicSegment('target machine', to.machine);
      if (to.scope !== undefined) requireTopicSegment('target scope', to.scope);
      if (to.session !== undefined) requireTopicSegment('target session', to.session);
      const allowedModes: ReadonlyArray<RequestEnvelope['mode']> = ['persona', 'oneshot', 'steer', 'interrupt'];
      if (b.mode !== undefined && !allowedModes.includes(b.mode)) {
        throw Object.assign(new Error(`invalid request mode: ${String(b.mode)}`), { statusCode: 400 });
      }
      if (b.requestId !== undefined && (typeof b.requestId !== 'string' || !UUID_PATTERN.test(b.requestId))) {
        throw Object.assign(new Error(`requestId must be a UUID: ${String(b.requestId)}`), { statusCode: 400 });
      }
      if (typeof b.requestId === 'string' && cancelledUnsent.has(b.requestId)) {
        throw Object.assign(new Error('The sender cancelled the request before it was sent.'), { statusCode: 410 });
      }
      // mqtt.js queues a publish while the link is down, so a submit accepted now would only fail
      // 60 s later as delivery_timeout, blaming the target. The caller retries instead.
      if (!mq.connected) {
        throw Object.assign(
          new Error(mq.haltReason ?? 'corald is not connected to the broker; retry shortly'),
          { statusCode: 503, details: { retryable: true } },
        );
      }
      // A caller retries a submit whose reply it never saw with the same requestId. The first
      // submit already landed, so answer from the stored record without validating the target
      // again (a live target may have exited since). It is published only if no publish by this
      // process is on record (see commitAndPublish).
      const existing = typeof b.requestId === 'string' ? outbox.get(b.requestId) : undefined;
      if (existing) {
        await commitAndPublish(existing.requestId);
        return {
          requestId: existing.requestId,
          status: 'submitted',
          to: formatAddress(existing.to),
          duplicate: true,
          note: submittedNote(existing.from),
        };
      }
      // A resumed copy of a live session (`omp --resume` in a second terminal) must not send
      // under the id its owner holds: the receipt and result events would reach the owner.
      rejectHeldSender(b.from?.harness ?? 'omp', b.from?.session, b.ppid);
      // This node owns the registry for its own live sessions, so an unknown local target is
      // rejected here instead of as a failed event that only arrives when the caller next yields.
      if (to.machine === cfg.machine && to.session && to.harness !== 'hermes' && !isLiveLocalTarget(to)) {
        throw Object.assign(new Error(`Live target not found: ${formatAddress(to)}`), { statusCode: 404 });
      }
      // Nobody would answer a request to a machine the bus does not show online; it would fail
      // only after the receipt deadline, as delivery_timeout.
      if (to.machine !== cfg.machine && mirror.snapshot().presence[to.machine] !== 'online') {
        throw Object.assign(new Error(`Machine ${to.machine} is offline or unknown; check coral_graph`), { statusCode: 404 });
      }
      const requestId: string = typeof b.requestId === 'string' ? b.requestId : randomUUID();
      const request: RequestEnvelope = {
        id: requestId,
        kind: 'request',
        requestId,
        from: resolveFrom(b, registry, cfg),
        to,
        sentAt: new Date().toISOString(),
        body: b.body,
        ...(b.mode ? { mode: b.mode } : {}),
      };
      await submitRequest(request);
      return {
        requestId,
        status: 'submitted',
        to: formatAddress(to),
        note: submittedNote(request.from),
      };
    },
    // The sender cancels its own request. It answers once the cancel is on disk; the broker may take
    // it later. A finished request stays as it is, and `status` says so.
    'POST /cancel': async (b) => {
      const { requestId } = b;
      if (typeof requestId !== 'string' || !UUID_PATTERN.test(requestId)) {
        throw Object.assign(new Error(`requestId must be a UUID: ${String(requestId)}`), { statusCode: 400 });
      }
      if (outbox.get(requestId)?.mode === 'spawn') {
        throw Object.assign(new Error('a spawned run is a session of its own; it cannot be cancelled'), { statusCode: 409 });
      }
      const reason = typeof b.body === 'string' && b.body ? b.body : 'The sender cancelled the request.';
      const { changed, record } = outbox.cancel(requestId, reason);
      if (!record) {
        cancelledUnsent.add(requestId);
        return { ok: true, requestId, status: 'cancelled' };
      }
      await outbox.flush();
      if (changed) {
        console.log(`request ${requestId} to ${formatAddress(record.to)} cancelled by its sender`);
        sendCancel(record);
      }
      return { ok: true, requestId, status: record.phase };
    },
    'POST /accept': async (b) => {
      const harness = requireActiveHarness(b.harness ?? b.from?.harness ?? 'omp');
      let session: string | undefined = b.session ?? b.from?.session;
      if (!session) {
        session = registry.findByHint(harness, { ppid: b.ppid, cwd: b.cwd })?.session;
      }
      if (!session) throw Object.assign(new Error('session required'), { statusCode: 400 });
      if (typeof b.requestId !== 'string' || !b.requestId) {
        throw Object.assign(new Error('requestId required'), { statusCode: 400 });
      }
      const targetKey = `${harness}:${session}`;
      const item = spool.acceptRequest(targetKey, b.requestId);
      if (!item || item.envelope.kind !== 'request') {
        // The session read the request just before the cancel, so its model may be at work on it.
        const tombstone = spool.terminalRequest(targetKey, b.requestId);
        if (tombstone?.state === 'cancelled') {
          tellCancelled(targetKey, b.requestId, { machine: cfg.machine, harness, session });
          throw Object.assign(new Error(tombstone.reason ?? 'The sender cancelled the request.'), { statusCode: 410 });
        }
        throw Object.assign(new Error(`unknown requestId: ${b.requestId}`), { statusCode: 404 });
      }
      await publishRequestEvent(
        item.envelope,
        'accepted',
        `${cfg.machine}/${harness}/@${session} accepted the request.`,
      );
      return { ok: true, requestId: b.requestId, acceptedAt: item.acceptedAt };
    },
    'POST /complete': async (b) => {
      const harness = requireActiveHarness(b.harness ?? b.from?.harness ?? 'omp');
      if (typeof b.requestId !== 'string' || !b.requestId) {
        throw Object.assign(new Error('requestId required'), { statusCode: 400 });
      }
      if (typeof b.body !== 'string') {
        throw Object.assign(new Error('body required'), { statusCode: 400 });
      }
      let session: string | undefined = b.session ?? b.from?.session;
      if (!session) {
        session = registry.findByHint(harness, { ppid: b.ppid, cwd: b.cwd })?.session;
      }
      // Only the session's owner completes its requests; a resumed copy of it must not.
      if (b.session ?? b.from?.session) rejectHeldSender(harness, session, b.ppid);
      const targetKey = session
        ? `${harness}:${session}`
        : spool.findTargetKeyByRequestId(harness, b.requestId);
      if (!targetKey) {
        throw Object.assign(new Error(`unknown requestId: ${b.requestId}`), { statusCode: 404 });
      }
      const completionKey = `${targetKey}\n${b.requestId}`;
      const inFlight = completingRequests.get(completionKey);
      if (inFlight) {
        // A repeat of a completion still being published: report its outcome, never publish twice.
        await inFlight;
        return { ok: true, requestId: b.requestId, duplicate: true };
      }
      const item = spool.findByRequestId(targetKey, b.requestId);
      if (!item || item.envelope.kind !== 'request') {
        const tombstone = spool.terminalRequest(targetKey, b.requestId);
        if (tombstone?.state === 'completed') {
          return { ok: true, requestId: b.requestId, duplicate: true };
        }
        // The sender gave up on it and would drop the result, so nothing is published.
        if (tombstone?.state === 'cancelled') {
          throw Object.assign(new Error(tombstone.reason ?? 'The sender cancelled the request.'), { statusCode: 410 });
        }
        throw Object.assign(new Error(`unknown requestId: ${b.requestId}`), { statusCode: 404 });
      }
      if (!item.acceptedAt) {
        throw Object.assign(new Error(`request not accepted: ${b.requestId}`), { statusCode: 409 });
      }
      const envelope = item.envelope;
      const completion = (async () => {
        await publishRequestEvent(envelope, 'completed', b.body);
        spool.completeRequest(targetKey, b.requestId);
      })();
      completingRequests.set(completionKey, completion);
      try {
        await completion;
      } finally {
        completingRequests.delete(completionKey);
      }
      return { ok: true, requestId: b.requestId };
    },
    'GET /outbox': (_b, req) => {
      const requestId = new URL(req.url ?? '/', `http://${req.headers.host}`).searchParams.get('requestId');
      return { requests: requestId ? [outbox.get(requestId)].filter(Boolean) : outbox.list() };
    },
    // Read-only: a response the client never receives loses nothing. Items leave only through
    // `/accept` (requests) and `/ack` (events).
    'GET /inbox': (b, req) => {
      const url = new URL(req.url ?? '/', `http://${req.headers.host}`);
      const harnessStr = url.searchParams.get('harness') ?? 'omp';
      let harness = requireActiveHarness(harnessStr);
      let session = url.searchParams.get('session');
      const cwd = url.searchParams.get('cwd');
      const ppid = Number(url.searchParams.get('ppid')) || undefined;
      // If session not provided but cwd is, resolve via registry
      if (!session) {
        const entry = registry.findByHint(harness, { ppid, cwd: cwd ?? undefined });
        if (entry) {
          harness = entry.harness;
          session = entry.session;
        }
      }
      if (!session) throw Object.assign(new Error('session required'), { statusCode: 400 });
      const targetKey = `${harness}:${session}`;
      return { items: spool.pending(targetKey) };
    },
    // Read-only: the requests a session accepted and has not finished. The OMP hook re-delivers
    // them after `/clear` or a rewind drops them from the conversation that accepted them.
    'GET /accepted': (_b, req) => {
      const url = new URL(req.url ?? '/', `http://${req.headers.host}`);
      const harness = requireActiveHarness(url.searchParams.get('harness') ?? 'omp');
      const session = url.searchParams.get('session');
      if (!session) throw Object.assign(new Error('session required'), { statusCode: 400 });
      return { items: spool.acceptedRequests(`${harness}:${session}`) };
    },
    'POST /ack': (b) => {
      let harness = requireActiveHarness(b.harness ?? b.from?.harness ?? 'omp');
      let session = b.session;
      // If session not provided but cwd is, resolve via registry
      if (!session) {
        const entry = registry.findByHint(harness, { ppid: b.ppid, cwd: b.cwd });
        if (entry) {
          harness = entry.harness;
          session = entry.session;
        }
      }
      if (!session) throw Object.assign(new Error('session required'), { statusCode: 400 });
      if (!Array.isArray(b.ids) || !b.ids.every(id => typeof id === 'string')) {
        throw Object.assign(new Error('ids must be an array of item ids'), { statusCode: 400 });
      }
      const targetKey = `${harness}:${session}`;
      spool.ack(targetKey, b.ids);
      return { ok: true };
    },
    'POST /spawn': async (b) => {
      let to: ToAddress;
      try {
        to = typeof b.to === 'string' ? parseAddress(b.to) : b.to;
      } catch (error) {
        throw Object.assign(new Error(error instanceof Error ? error.message : String(error)), { statusCode: 400 });
      }
      if (!to || typeof to.machine !== 'string' || !isActiveHarness(to.harness)) {
        throw Object.assign(new Error('valid target address required'), { statusCode: 400 });
      }
      if (to.harness !== 'omp' || !to.scope || to.session) {
        throw Object.assign(new Error('coral_spawn requires an OMP project persona target'), { statusCode: 400 });
      }
      if (typeof b.prompt !== 'string' || !b.prompt) {
        throw Object.assign(new Error('prompt required'), { statusCode: 400 });
      }
      // A local target starts here, so a bad project or a failed launch is the caller's error
      // and a later corald restart cannot lose the run.
      if (to.machine === cfg.machine) {
        return { ok: true, status: 'started', ...await launchSpawn(spawnTarget(to.scope), b.prompt) };
      }
      // A remote target starts on its own node, as a request: receipt, accepted, then completed
      // (address, pid and log path) or failed arrive later as request events, like a coral_request
      // result.
      // It gets the same submit checks as /request.
      requireTopicSegment('target machine', to.machine);
      requireTopicSegment('target scope', to.scope);
      if (!mq.connected) {
        throw Object.assign(
          new Error(mq.haltReason ?? 'corald is not connected to the broker; retry shortly'),
          { statusCode: 503, details: { retryable: true } },
        );
      }
      rejectHeldSender(b.from?.harness ?? 'omp', b.from?.session, b.ppid);
      if (mirror.snapshot().presence[to.machine] !== 'online') {
        throw Object.assign(new Error(`Machine ${to.machine} is offline or unknown; check coral_graph`), { statusCode: 404 });
      }
      const requestId = randomUUID();
      await submitRequest({
        id: requestId,
        kind: 'request',
        requestId,
        from: resolveFrom(b, registry, cfg),
        to,
        sentAt: new Date().toISOString(),
        body: b.prompt,
        mode: 'spawn',
      });
      return { status: 'submitted', requestId };
    },
  }, {
    'GET /events': (req, res) => {
      const url = new URL(req.url ?? '/', `http://${req.headers.host}`);
      const harness = url.searchParams.get('harness');
      const session = url.searchParams.get('session');
      if (!harness || !session || !isActiveHarness(harness)) {
        res.writeHead(400, { 'content-type': 'application/json' }).end(JSON.stringify({ error: 'harness and session required' }));
        return;
      }
      eventStreams.subscribe(`${harness}:${session}`, res);
    },
  });
  await releasePort();
  await new Promise<void>((resolve, reject) => {
    server.once('error', reject);
    server.listen(httpPort, '127.0.0.1', () => {
      server.off('error', reject);
      resolve();
    });
  });
  const address = server.address();
  if (!address || typeof address === 'string') throw new Error('corald did not bind a TCP port');
  // Peers see this machine online only once startup has finished: the directory is scanned, the
  // envelopes that arrived meanwhile are replayed, and the HTTP API answers. A startup that fails
  // before this never advertised a machine that would take in requests and run none.
  await mq.publishRetained(presenceTopic(cfg.machine), 'online');
  const absentSessionTimer = setTimeout(endAbsentSessions, STARTUP_LIVE_TARGET_GRACE_MS);
  absentSessionTimer.unref();
  return {
    port: address.port,
    registry, mirror, mq, cfg, server, spool, outbox, eventStreams, directory,
    // The reaper runs every 30 s; tests run one pass directly.
    reapDeadSessions,
    // Runs once, 30 s after startup; tests run it directly.
    endAbsentSessions,
    setProjectResolver(fn: (name: string) => string | undefined) {
      resolveProjectPath = fn;
    },
    async stop(opts: { purgeRetained?: boolean } = {}) {
      stopping = true;
      clearTimeout(absentSessionTimer);
      for (const { timer } of hermesRetries.values()) clearTimeout(timer);
      clearInterval(rescanTimer);
      clearInterval(lifecycleTimer);
      clearInterval(sessionReapTimer);
      eventStreams.close();
      clearInterval(hermesSyncTimer);
      // Requests still waiting for their live session are dropped; the sender's deadlines fail them.
      for (const wait of liveTargetWaits.values()) clearTimeout(wait.timer);
      liveTargetWaits.clear();
      await endPersonaRuns();
      // After a takeover the broker session and this machine's retained topics belong to the
      // corald that took them; clearing them would take that one off the bus.
      if (mq.haltReason) {
        await mq.end();
        server.close();
        await outbox.flush();
        return;
      }
      // clear own retained sessions before disconnecting (clean shutdown per spec)
      for (const e of registry.list()) await mq.publishRetained(statusTopic(cfg.machine, e.harness, e.project, e.session), null);
      for (const [id, profile] of publishedHermes) await mq.publishRetained(statusTopic(cfg.machine, 'hermes', profile, id), null);
      // An enricher can't outlive corald's ability to publish for it: clear its
      // retained telemetry on our shutdown so no stale rich blob lingers.
      await mq.publishRetained(richTopic(cfg.machine), null);
      if (opts.purgeRetained) {
        // full retained cleanup (test daemons): leave no trace on the shared broker
        for (const d of mirror.snapshot().dir.filter(x => x.machine === cfg.machine && topicSegment(x.name))) {
          await mq.publishRetained(dirTopic(cfg.machine, d.kind as 'project' | 'hermes-profile', d.name), null);
        }
        await mq.publishRetained(presenceTopic(cfg.machine), null);
      } else {
        await mq.publishRetained(presenceTopic(cfg.machine), 'offline');
      }
      await mq.end();
      server.close();
      // Transitions only enqueue their outbox lines; write the remainder before reporting stopped.
      await outbox.flush();
    },
  };
}

function configureFileLogging(path: string): void {
  // On a new machine this runs before anything has created ~/.coral.
  mkdirSync(dirname(path), { recursive: true });
  const stream = createWriteStream(path, { flags: 'a' });
  const write = (...args: unknown[]): void => {
    stream.write(`${new Date().toISOString()} ${format(...args)}\n`);
  };
  console.log = write;
  console.error = write;
  console.warn = write;
}

function numericArg(name: string): number | undefined {
  const index = process.argv.indexOf(name);
  if (index < 0) return undefined;
  const value = Number(process.argv[index + 1]);
  return Number.isSafeInteger(value) && value > 0 ? value : undefined;
}

const isMain = process.argv[1] && import.meta.url.endsWith(process.argv[1].replace(/\\/g, '/').split('/').pop()!);
if (isMain) {
  const logArg = process.argv.indexOf('--log');
  if (logArg >= 0 && process.argv[logArg + 1]) configureFileLogging(process.argv[logArg + 1]);
  const supervisorPid = numericArg('--supervisor-pid');
  startCorald()
    .then(d => {
      console.log(`corald on 127.0.0.1:${d.port} as ${d.cfg.machine}`);
      // stop() awaits the outbox flush. If it hangs (e.g. on a dead broker), the forced exit still
      // runs the outbox's process 'exit' hook, which appends any queued lines synchronously.
      let stopping = false;
      const shutdown = (reason: string): void => {
        if (stopping) return;
        stopping = true;
        const forceExit = setTimeout(() => process.exit(0), 5000);
        forceExit.unref();
        void d.stop()
          .catch(err => console.error(`corald ${reason} shutdown failed:`, err))
          .finally(() => process.exit(0));
      };
      // systemd stops the unit with SIGTERM, which does not emit 'exit' on its own.
      process.once('SIGTERM', () => shutdown('SIGTERM'));
      process.once('SIGINT', () => shutdown('SIGINT'));
      if (!supervisorPid) return;
      const monitor = setInterval(() => {
        try {
          process.kill(supervisorPid, 0);
        } catch {
          clearInterval(monitor);
          shutdown('supervisor');
        }
      }, 500);
    })
    .catch(err => {
      console.error(err);
      process.exitCode = 1;
      // A handle left open (a timer, a socket) must not keep a failed corald alive: the supervisor
      // (the Windows wrapper's relaunch loop, systemd) restarts one that exits. The short delay lets
      // the log line above reach the file when nothing else holds the process.
      setTimeout(() => process.exit(1), 1000).unref();
    });
}
