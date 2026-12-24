#!/usr/bin/env node
import { Server } from '@modelcontextprotocol/sdk/server/index.js';
import { StdioServerTransport } from '@modelcontextprotocol/sdk/server/stdio.js';
import {
  CallToolRequestSchema,
  ListToolsRequestSchema,
} from '@modelcontextprotocol/sdk/types.js';
import { z } from 'zod';

const CORAL_HTTP = process.env.CORAL_HTTP ?? 'http://127.0.0.1:7370';
// No default: a missing or misplaced env (e.g. `--env` swallowed into argv by `hermes mcp add
// --args`) used to fall back to 'omp', silently hiding coral_request/coral_complete and
// mislabeling the caller. Fail loudly so `<harness> mcp test coral` shows the misconfiguration.
const KNOWN_HARNESSES = ['omp', 'hermes'];
const CORAL_HARNESS = process.env.CORAL_HARNESS ?? '';
if (!KNOWN_HARNESSES.includes(CORAL_HARNESS)) {
  console.error(
    `coral mcp: CORAL_HARNESS must be set in the server's environment to one of ${KNOWN_HARNESSES.join(', ')} ` +
    `(got ${CORAL_HARNESS ? `'${CORAL_HARNESS}'` : 'nothing'}). Pass it as env, not as an argument.`,
  );
  process.exit(1);
}
const IS_OMP = CORAL_HARNESS === 'omp';

interface ToolResult {
  content: Array<{ type: 'text'; text: string }>;
  isError?: boolean;
  [key: string]: unknown;
}

const GraphSnapshot = z.object({
  presence: z.record(z.string(), z.string()),
  status: z.array(z.object({
    machine: z.string(),
    harness: z.string(),
    project: z.string().optional(),
    session: z.string(),
    activity: z.string().optional(),
    title: z.string().optional(),
  })),
  dir: z.array(z.object({
    machine: z.string(),
    kind: z.enum(['project', 'hermes-profile']),
    name: z.string(),
    description: z.string().optional(),
  })),
});

type CompactSession = string | { title: string; activity: string };

type CompactMachine = {
  live?: Record<string, Record<string, Record<string, CompactSession>>>;
  projects?: Record<string, string | null>;
  personas?: Record<string, string | null>;
  hermes?: Record<string, Record<string, CompactSession>>;
};

function compactGraph(data: unknown): { machines: Record<string, CompactMachine> } {
  const snapshot = GraphSnapshot.parse(data);
  const machines: Record<string, CompactMachine> = {};
  const machine = (name: string) => (machines[name] ??= {});

  for (const name of Object.keys(snapshot.presence)) machine(name);

  for (const status of snapshot.status) {
    const compactSession: CompactSession = status.title
      ? { title: status.title, activity: status.activity ?? 'active' }
      : status.activity ?? 'active';
    const target = machine(status.machine);
    if (status.harness === 'hermes') {
      const profile = status.project ?? '_';
      const sessions = (target.hermes ??= {})[profile] ??= {};
      sessions[status.session] = compactSession;
      continue;
    }

    const scope = status.project ?? '_';
    const sessions = ((target.live ??= {})[scope] ??= {})[status.harness] ??= {};
    sessions[status.session] = compactSession;
  }

  for (const entry of snapshot.dir) {
    const target = machine(entry.machine);
    if (entry.kind === 'project') (target.projects ??= {})[entry.name] = entry.description ?? null;
    else (target.personas ??= {})[entry.name] = entry.description ?? null;
  }

  return { machines };
}

async function coralFetch(
  path: string,
  options?: RequestInit,
  transform?: (data: unknown) => unknown,
): Promise<ToolResult> {
  try {
    const res = await fetch(`${CORAL_HTTP}${path}`, options);
    const data = await res.json();

    if (!res.ok) {
      return {
        content: [{ type: 'text', text: data.error ?? `HTTP ${res.status}` }],
        isError: true,
      };
    }

    return {
      content: [{ type: 'text', text: JSON.stringify(transform ? transform(data) : data, null, 2) }],
    };
  } catch (err) {
    return {
      content: [{ type: 'text', text: `corald unreachable at ${CORAL_HTTP}: ${err instanceof Error ? err.message : String(err)}` }],
      isError: true,
    };
  }
}

// The Hermes gateway shares one coral MCP process across all its sessions, so ppid/cwd cannot
// tell callers apart. With `forward_session: true` it names the calling session in each
// tools/call `_meta` instead; that identity overrides corald's ppid/cwd lookup.
const HermesSessionMeta = z.object({ id: z.string().min(1), profile: z.string().min(1).optional() });

function hermesSession(meta: unknown): z.infer<typeof HermesSessionMeta> | undefined {
  if (CORAL_HARNESS !== 'hermes' || !meta || typeof meta !== 'object') return undefined;
  const parsed = HermesSessionMeta.safeParse((meta as Record<string, unknown>)['hermes/session']);
  return parsed.success ? parsed.data : undefined;
}

function makeRequestBody(args: Record<string, unknown>, meta?: unknown): Record<string, unknown> {
  const caller = hermesSession(meta);
  return {
    ...args,
    cwd: process.cwd(),
    ppid: process.ppid,
    ...(caller ? { harness: CORAL_HARNESS, session: caller.id } : {}),
    from: caller
      ? { harness: CORAL_HARNESS, session: caller.id, ...(caller.profile ? { project: caller.profile } : {}) }
      : { harness: CORAL_HARNESS },
  };
}

const allTools = [
  {
    name: 'coral_graph',
    description: 'See every agent, machine, project and persona reachable on the Coral bus. Call this before choosing a request target.',
    inputSchema: {
      type: 'object',
      properties: {},
      additionalProperties: false,
    },
  },
  {
    name: 'coral_request',
    description: 'Submit work or a question to another live session or persona. Use it to ask another agent for something only it can provide, or to hand a live session work or news that belongs in its task; if your own tools can do it, do it yourself. Returns a requestId immediately. Delivery, acceptance, completion, and failure arrive as separate automatic events. Keep working after submission; do not poll. Lead with your objective and the exact files or topic when coordinating overlapping work.',
    inputSchema: {
      type: 'object',
      properties: {
        to: { type: 'string', description: 'Target: machine/project/harness/@session, or persona machine/project/harness' },
        body: { type: 'string', description: 'The requested work or question' },
        mode: {
          type: 'string',
          enum: ['persona', 'oneshot', 'steer', 'interrupt'],
          description: "Hermes profile: 'persona' (default) or 'oneshot'. Interactive session: 'steer' (default) or 'interrupt'.",
        },
      },
      required: ['to', 'body'],
      additionalProperties: false,
    },
  },
  {
    name: 'coral_complete',
    description: 'Complete a Coral request after doing its work. Use the requestId from the delivered request and put the final result in body.',
    inputSchema: {
      type: 'object',
      properties: {
        requestId: { type: 'string', description: 'The requestId from the delivered request' },
        body: { type: 'string', description: 'The final result for the requester' },
      },
      required: ['requestId', 'body'],
      additionalProperties: false,
    },
  },
  {
    name: 'coral_status',
    description: 'Update your one-line activity on the bus graph.',
    inputSchema: {
      type: 'object',
      properties: {
        activity: { type: 'string', description: 'Activity status string' },
      },
      required: ['activity'],
      additionalProperties: false,
    },
  },
  {
    name: 'coral_spawn',
    description: 'Start a fresh headless OMP run in a project. This creates a new run; it does not wake or revive an existing session. On this machine the reply comes once the run is up (at most about 10 s) and names its bus address, pid and log, so you can send it coral_request; a run that cannot start is an error with its reason. On another machine the reply is a requestId only: receipt, acceptance, and then the result (address, pid and log path) or a failure (for example target_not_found for an unknown project) arrive later as automatic request events, like a coral_request result. Do not poll or retry; a repeat starts a second run.',
    inputSchema: {
      type: 'object',
      properties: {
        to: { type: 'string', description: 'OMP project persona target: machine/project/omp' },
        prompt: { type: 'string', description: 'Prompt for the headless run' },
      },
      required: ['to', 'prompt'],
      additionalProperties: false,
    },
  },
];

const OMP_NATIVE_TOOLS: Record<string, true> = { coral_request: true, coral_complete: true };
const tools = IS_OMP ? allTools.filter(tool => !OMP_NATIVE_TOOLS[tool.name]) : allTools;

const server = new Server(
  {
    name: 'coral',
    version: '0.1.0',
  },
  {
    capabilities: {
      tools: {},
    },
  }
);

server.setRequestHandler(ListToolsRequestSchema, async () => {
  return { tools };
});

server.setRequestHandler(CallToolRequestSchema, async (request) => {
  const { name, arguments: args, _meta: meta } = request.params;

  switch (name) {
    case 'coral_graph':
      return coralFetch('/graph?active=1', undefined, compactGraph);

    case 'coral_request':
      return coralFetch('/request', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(makeRequestBody(args ?? {}, meta)),
      });

    case 'coral_complete':
      return coralFetch('/complete', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(makeRequestBody(args ?? {}, meta)),
      });
    case 'coral_status':
      return coralFetch('/status', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(makeRequestBody(args ?? {}, meta)),
      });

    case 'coral_spawn':
      return coralFetch('/spawn', {
        method: 'POST',
        headers: { 'content-type': 'application/json' },
        body: JSON.stringify(makeRequestBody(args ?? {}, meta)),
      });

    default:
      return {
        content: [{ type: 'text', text: `Unknown tool: ${name}` }],
        isError: true,
      };
  }
});

async function main() {
  const transport = new StdioServerTransport();
  await server.connect(transport);
}

main().catch((err) => {
  console.error('MCP server error:', err);
  process.exit(1);
});
