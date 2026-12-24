#!/usr/bin/env node
import { formatAddress } from './types.js';

const args = process.argv.slice(2);
const baseUrl = process.env.CORAL_HTTP || 'http://127.0.0.1:7370';

// Flags that never take a value, so `outbox --all <id>` keeps <id> positional.
const BOOLEAN_FLAGS: Record<string, true> = { all: true, json: true, help: true };

const USAGE = `Usage: coral <verb> [arguments] [flags]

Verbs:
  graph                            machines, projects, and live sessions (short id, title, activity)
  request <address> <body...>      submit a request; prints its requestId   [--mode persona|oneshot|steer|interrupt]
  accept <requestId>               accept a request delivered to this identity
  complete <requestId> <body...>   finish a request; corald finds the worker by requestId unless
                                   --harness/--session are given
  outbox [requestId]               requests you sent that are still open, one line each
                                   --all: include finished ones   --json: raw JSON
  spawn <machine/project/omp> <prompt...>
                                   start an omp session; local: prints its bus address, pid and log path,
                                   remote: prints a requestId (follow it with 'coral outbox <requestId>')
  status <activity...>             set this identity's activity line
  inbox [--peek]                   print this identity's pending items as JSON lines
  recv [--wait <seconds>]          print the first pending item and take it (accept a request, ack an
                                   event); exit 2 when there is none
  ack <ids...>                     acknowledge inbox items
  rescan                           republish the project directory
  help                             this text

Addresses: <machine>/<project>/omp, <machine>/<project>/omp/@<session>, <machine>/hermes/<profile>
Identity:  verbs that act as a session use --harness (default: omp, the corald default) and
           --session (default: cli)
Environment: CORAL_HTTP (default http://127.0.0.1:7370)
Exit codes:  0 ok, 1 error, 2 recv found nothing, 3 corald unreachable
`;

const sessionLabel = (s: { session: string; title?: string; activity?: string }) =>
  [`@${s.session.slice(0, 8)}`, s.title ? `"${s.title}"` : '', s.activity || ''].filter(Boolean).join(' ');

function parseArgs(argv: string[]): {
  verb: string;
  positional: string[];
  flags: Record<string, string | boolean>;
} {
  const verb = argv[0] || '';
  const positional: string[] = [];
  const flags: Record<string, string | boolean> = {};
  let i = 1;
  while (i < argv.length) {
    const arg = argv[i];
    if (arg.startsWith('--')) {
      const key = arg.slice(2);
      if (!Object.hasOwn(BOOLEAN_FLAGS, key) && i + 1 < argv.length && !argv[i + 1].startsWith('--')) {
        flags[key] = argv[i + 1];
        i += 2;
      } else {
        flags[key] = true;
        i += 1;
      }
    } else {
      positional.push(arg);
      i += 1;
    }
  }
  return { verb, positional, flags };
}

async function handleError(err: unknown) {
  if (err instanceof Error && 'cause' in err && err.cause instanceof Error) {
    if (err.cause.message.includes('ECONNREFUSED')) {
      console.error('Error: corald unreachable (connection refused)');
      process.exit(3);
    }
  }
  console.error(`Error: ${err instanceof Error ? err.message : String(err)}`);
  process.exit(1);
}

async function fetchJson(path: string, opts?: RequestInit): Promise<any> {
  const res = await fetch(`${baseUrl}${path}`, opts);
  const json = await res.json();
  if (!res.ok) {
    throw new Error(json.error || `HTTP ${res.status}`);
  }
  return json;
}

// Reading the inbox does not consume it. Items are taken only once printed: requests are
// accepted and events acknowledged, so a read that fails midway loses nothing.
async function takeItems(harness: string, session: string, items: Array<{ envelope: { kind: string; id: string; requestId?: string } }>) {
  const ids: string[] = [];
  for (const item of items) {
    if (item.envelope.kind !== 'request') {
      ids.push(item.envelope.id);
      continue;
    }
    await fetchJson('/accept', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ harness, session, requestId: item.envelope.requestId }),
    });
  }
  if (ids.length > 0) {
    await fetchJson('/ack', {
      method: 'POST',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ harness, session, ids }),
    });
  }
}

async function main() {
  const { verb, positional, flags } = parseArgs(args);
  const harness = (flags.harness as string) || 'omp';
  const session = (flags.session as string) || 'cli';

  if (['', 'help', '--help', '-h'].includes(verb) || flags.help) {
    process.stdout.write(USAGE);
    return;
  }

  try {
    switch (verb) {
      case 'graph': {
        const data = await fetchJson('/graph');
        // Render tree: machine (● online / ○ offline) → project → harness → @session.
        // Hermes is the exception (profile is harness-owned): machine → hermes → profile → @session.
        type StatusEntry = { machine: string; harness: string; project?: string; session: string; activity?: string; title?: string };
        type DirEntry = { machine: string; kind: string; name: string; description?: string };
        const machines = new Set<string>();
        for (const key in data.presence) machines.add(key);
        for (const entry of data.status) machines.add(entry.machine);
        for (const entry of data.dir) machines.add(entry.machine);

        const machineList = Array.from(machines).sort();
        for (const machine of machineList) {
          const online = data.presence[machine] === 'online';
          const indicator = online ? '●' : '○';
          console.log(`${machine} ${indicator} ${online ? 'online' : 'offline'}`);

          const statuses: StatusEntry[] = data.status ?? [];
          const machineStatuses = statuses.filter(s => s.machine === machine);

          // Dir entries for this machine, keyed kind/name.
          const dirEntries: DirEntry[] = data.dir ?? [];
          const dirByKindName = new Map<string, DirEntry>();
          for (const d of dirEntries) {
            if (d.machine === machine) dirByKindName.set(`${d.kind}/${d.name}`, d);
          }

          // Code harnesses: machine → project → harness → @session.
          const byProject = new Map<string, StatusEntry[]>();
          for (const s of machineStatuses) {
            if (s.harness === 'hermes') continue;
            const proj = s.project || '-';
            if (!byProject.has(proj)) byProject.set(proj, []);
            byProject.get(proj)!.push(s);
          }
          for (const proj of Array.from(byProject.keys()).sort()) {
            const byHarness = new Map<string, StatusEntry[]>();
            for (const s of byProject.get(proj)!) {
              if (!byHarness.has(s.harness)) byHarness.set(s.harness, []);
              byHarness.get(s.harness)!.push(s);
            }
            if (proj === '-') {
              // Project-less: harness sits directly under the machine.
              for (const h of Array.from(byHarness.keys()).sort()) {
                console.log(`  ${h}`);
                for (const s of byHarness.get(h)!) console.log(`    ${sessionLabel(s)}`);
              }
              continue;
            }
            const desc = dirByKindName.get(`project/${proj}`)?.description;
            console.log(desc ? `  ${proj} ${desc}` : `  ${proj}`);
            for (const h of Array.from(byHarness.keys()).sort()) {
              console.log(`    ${h}`);
              for (const s of byHarness.get(h)!) console.log(`      ${sessionLabel(s)}`);
            }
          }

          // Hermes exception: machine → hermes → profile → @session (profile carried in `project`).
          const hermesSessions = machineStatuses.filter(s => s.harness === 'hermes');
          if (hermesSessions.length > 0) {
            console.log('  hermes');
            const byProfile = new Map<string, StatusEntry[]>();
            for (const s of hermesSessions) {
              const prof = s.project || '-';
              if (!byProfile.has(prof)) byProfile.set(prof, []);
              byProfile.get(prof)!.push(s);
            }
            for (const prof of Array.from(byProfile.keys()).sort()) {
              console.log(`    ${prof}`);
              for (const s of byProfile.get(prof)!) console.log(`      ${sessionLabel(s)}`);
            }
          }

          // Dormant projects (dir entries with no live session).
          for (const [, d] of dirByKindName) {
            if (d.kind === 'project') {
              const hasSession = machineStatuses.some(s => s.project === d.name);
              if (!hasSession && d.description) console.log(`  ${d.name} ${d.description}`);
            }
          }
        }
        break;
      }

      case 'request': {
        const [to, ...bodyParts] = positional;
        if (!to) throw new Error('request requires <address> <body...>');
        const body = bodyParts.join(' ');
        const allowedModes = new Set(['persona', 'oneshot', 'steer', 'interrupt']);
        const mode = typeof flags.mode === 'string' && allowedModes.has(flags.mode) ? flags.mode : undefined;
        const response = await fetchJson('/request', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ to, body, mode, from: { harness, session } }),
        });
        console.log(JSON.stringify(response, null, 2));
        break;
      }

      case 'inbox': {
        const h = (flags.harness as string) || harness;
        const s = (flags.session as string) || session;
        const params = new URLSearchParams({ harness: h, session: s });
        const res = await fetchJson(`/inbox?${params}`);
        for (const item of res.items) {
          console.log(JSON.stringify(item.envelope));
        }
        if (!flags.peek) await takeItems(h, s, res.items);
        break;
      }

      case 'ack': {
        const ids = positional;
        if (ids.length === 0) throw new Error('ack requires <ids...>');
        const h = (flags.harness as string) || harness;
        const s = (flags.session as string) || session;
        await fetchJson('/ack', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ harness: h, session: s, ids }),
        });
        break;
      }

      case 'status': {
        const activity = positional.join(' ');
        const h = (flags.harness as string) || harness;
        const s = (flags.session as string) || session;
        await fetchJson('/status', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ harness: h, session: s, activity }),
        });
        break;
      }

      case 'accept': {
        const [requestId] = positional;
        if (!requestId) throw new Error('accept requires <requestId>');
        const response = await fetchJson('/accept', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ harness, session, requestId }),
        });
        console.log(JSON.stringify(response, null, 2));
        break;
      }

      case 'complete': {
        const [requestId, ...bodyParts] = positional;
        if (!requestId) throw new Error('complete requires <requestId> <body...>');
        // Identity flags are optional: without them corald resolves the worker by requestId.
        const identity: { harness?: string; session?: string } = {};
        if (typeof flags.harness === 'string') identity.harness = flags.harness;
        if (typeof flags.session === 'string') identity.session = flags.session;
        const response = await fetchJson('/complete', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify({ ...identity, requestId, body: bodyParts.join(' ') }),
        });
        console.log(JSON.stringify(response, null, 2));
        break;
      }

      case 'outbox': {
        const [requestId] = positional;
        const params = new URLSearchParams();
        if (requestId) params.set('requestId', requestId);
        const response = await fetchJson(`/outbox?${params}`);
        type OutboxRecord = {
          requestId: string; phase: string; createdAt: string; body: string;
          from: Parameters<typeof formatAddress>[0]; to: Parameters<typeof formatAddress>[0];
        };
        const finished = ['completed', 'failed', 'cancelled'];
        const records: OutboxRecord[] = response.requests ?? [];
        // A requestId names one record; otherwise the default view is the open ones.
        const shown = requestId || flags.all ? records : records.filter(r => !finished.includes(r.phase));
        if (flags.json || requestId) {
          console.log(JSON.stringify({ requests: shown }, null, 2));
        } else {
          for (const r of shown) {
            const from = formatAddress({ ...r.from, session: r.from.session?.slice(0, 8) });
            const body = r.body.replace(/\s+/g, ' ');
            console.log(`${r.requestId} ${r.phase.padEnd(9)} ${r.createdAt.slice(0, 19)} ${from} -> ${formatAddress(r.to)} ${body.length > 60 ? `${body.slice(0, 59)}…` : body}`);
          }
          if (shown.length === 0) console.log(flags.all ? 'no requests' : 'no open requests (--all shows finished ones)');
        }
        break;
      }

      case 'rescan': {
        await fetchJson('/rescan', { method: 'POST', headers: { 'Content-Type': 'application/json' } });
        break;
      }

      case 'recv': {
        let waitSeconds = 0;
        if (flags.wait) {
          waitSeconds = Number(flags.wait);
          if (isNaN(waitSeconds)) {
            console.error('Error: --wait must be numeric');
            process.exit(1);
          }
        }
        const endTime = Date.now() + waitSeconds * 1000;
        while (true) {
          const params = new URLSearchParams({ harness, session });
          const res = await fetchJson(`/inbox?${params}`);
          if (res.items.length > 0) {
            console.log(JSON.stringify(res.items[0].envelope));
            // Like `inbox`, so a `recv --wait` loop moves on to the next item.
            await takeItems(harness, session, [res.items[0]]);
            process.exit(0);
          }
          if (waitSeconds > 0 && Date.now() >= endTime) {
            process.exit(2);
          }
          if (waitSeconds === 0) {
            process.exit(2);
          }
          await new Promise(r => setTimeout(r, 1000));
        }
      }

      case 'spawn': {
        const [to, ...promptParts] = positional;
        if (!to) throw new Error('spawn requires <address> <prompt...>');
        const prompt = promptParts.join(' ');
        const res = await fetchJson('/spawn', {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          // A remote spawn's lifecycle events go to this identity, as for `request`.
          body: JSON.stringify({ to, prompt, from: { harness, session } }),
        });
        if (res.requestId) console.log(`submitted requestId=${res.requestId} (follow it with: coral outbox ${res.requestId})`);
        else if (res.address) console.log(`started address=${res.address} pid=${res.pid ?? 'unknown'} log=${res.log}`);
        else console.log(JSON.stringify(res));
        break;
      }

      default:
        console.error(`Unknown verb: ${verb}\n`);
        console.error(USAGE);
        process.exit(1);
    }
  } catch (err) {
    await handleError(err);
  }
}

main();
