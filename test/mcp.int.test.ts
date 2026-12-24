import { describe, it, expect, beforeAll, vi } from 'vitest';
import { describeInt } from './helpers/broker.js';
import { startDaemon } from './helpers/daemon.js';
import { buildFor } from './helpers/build.js';
import { Client } from '@modelcontextprotocol/sdk/client/index.js';
import { StdioClientTransport } from '@modelcontextprotocol/sdk/client/stdio.js';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { mkdtemp, mkdir, rm, writeFile } from 'node:fs/promises';
import { CoralMqtt } from '../src/mqtt/client.js';
import { dirTopic, statusTopic } from '../src/types.js';

const post = (port: number, path: string, body: unknown) =>
  fetch(`http://127.0.0.1:${port}${path}`, { method: 'POST', headers: { 'content-type': 'application/json' }, body: JSON.stringify(body) });

describeInt('MCP server', () => {
  let tempCwd: string;
  let mcpServer: string;

  beforeAll(async () => {
    mcpServer = join(await buildFor('mcp'), 'mcp.js');

    // Create temp directory for test session cwd
    tempCwd = await mkdtemp(join(tmpdir(), 'coral-mcp-test-'));

    return async () => {
      await rm(tempCwd, { recursive: true, force: true });
    };
  }, 120_000);

  it('lists only the five public agent tools with strict request schemas', async () => {
    const d = await startDaemon();
    const transport = new StdioClientTransport({
      command: process.execPath,
      args: [mcpServer],
      env: { ...process.env, CORAL_HARNESS: 'hermes', CORAL_HTTP: `http://127.0.0.1:${d.port}` },
      cwd: tempCwd,
    });
    const client = new Client({ name: 'test-client', version: '1.0.0' }, { capabilities: {} });
    await client.connect(transport);

    const { tools } = await client.listTools();
    expect(tools.map(tool => tool.name).sort()).toEqual([
      'coral_complete',
      'coral_graph',
      'coral_request',
      'coral_spawn',
      'coral_status',
    ]);
    for (const tool of tools) expect(tool.description).toBeTruthy();

    const request = tools.find(tool => tool.name === 'coral_request');
    expect(request?.inputSchema).toMatchObject({
      additionalProperties: false,
      required: ['to', 'body'],
      properties: {
        to: { type: 'string' },
        body: { type: 'string' },
        mode: { enum: ['persona', 'oneshot', 'steer', 'interrupt'] },
      },
    });
    expect(request?.inputSchema.properties).not.toHaveProperty('timeoutMs');
    expect(request?.inputSchema.properties).not.toHaveProperty('async');

    const complete = tools.find(tool => tool.name === 'coral_complete');
    expect(complete?.inputSchema).toMatchObject({
      additionalProperties: false,
      required: ['requestId', 'body'],
      properties: { requestId: { type: 'string' }, body: { type: 'string' } },
    });

    await client.close();
    await d.stop();
  });

  it('omits native request and complete tools from the OMP MCP surface', async () => {
    const d = await startDaemon();
    const transport = new StdioClientTransport({
      command: process.execPath,
      args: [mcpServer],
      env: { ...process.env, CORAL_HARNESS: 'omp', CORAL_HTTP: `http://127.0.0.1:${d.port}` },
      cwd: tempCwd,
    });
    const client = new Client({ name: 'test-client-omp', version: '1.0.0' }, { capabilities: {} });
    await client.connect(transport);

    const { tools } = await client.listTools();
    expect(tools.map(tool => tool.name).sort()).toEqual(['coral_graph', 'coral_spawn', 'coral_status']);

    await client.close();
    await d.stop();
  });

  it('coral_request returns immediately and delivers an explicit acceptance failure', async () => {
    const d = await startDaemon(undefined, { requestAcceptanceTimeoutMs: 500 });
    await post(d.port, '/register', {
      harness: 'omp',
      session: 'silent',
      cwd: tempCwd,
    });
    const transport = new StdioClientTransport({
      command: process.execPath,
      args: [mcpServer],
      env: { ...process.env, CORAL_HARNESS: 'omp', CORAL_HTTP: `http://127.0.0.1:${d.port}` },
      cwd: tempCwd,
    });
    const client = new Client({ name: 'test-client', version: '1.0.0' }, { capabilities: {} });
    await client.connect(transport);

    const result = await client.callTool({
      name: 'coral_request',
      arguments: {
        to: `${d.cfg.machine}/omp/@silent`,
        body: 'anyone?',
      },
    });
    expect(result.isError).toBeFalsy();
    const [content] = result.content;
    if (!content || content.type !== 'text') throw new Error('coral_request did not return text');
    const submitted = JSON.parse(content.text) as { requestId?: string; status?: string };
    expect(submitted.status).toBe('submitted');
    expect(submitted.requestId).toBeTruthy();

    await vi.waitFor(async () => {
      const inbox = await fetch(`http://127.0.0.1:${d.port}/inbox?harness=omp&session=silent`).then(
        response => response.json() as Promise<{ items: Array<{ envelope: Record<string, unknown> }> }>,
      );
      const failure = inbox.items.find(item =>
        item.envelope.kind === 'event'
        && item.envelope.requestId === submitted.requestId
        && item.envelope.eventType === 'failed');
      expect(failure?.envelope.failureCode).toBe('acceptance_timeout');
    }, { timeout: 5_000, interval: 20 });

    await client.close();
    await d.stop();
  });

  it('identifies a Hermes caller by the session the gateway forwards in _meta', async () => {
    const d = await startDaemon();
    await post(d.port, '/register', { harness: 'omp', session: 'listener', cwd: tempCwd });
    const transport = new StdioClientTransport({
      command: process.execPath,
      args: [mcpServer],
      env: { ...process.env, CORAL_HARNESS: 'hermes', CORAL_HTTP: `http://127.0.0.1:${d.port}` },
      cwd: tempCwd,
    });
    const client = new Client({ name: 'test-client-hermes', version: '1.0.0' }, { capabilities: {} });
    await client.connect(transport);

    const to = `${d.cfg.machine}/omp/@listener`;
    await client.callTool({
      name: 'coral_request',
      arguments: { to, body: 'with session' },
      _meta: { 'hermes/session': { id: 'HS-42', profile: 'default', platform: 'discord' } },
    });
    await client.callTool({ name: 'coral_request', arguments: { to, body: 'without session' } });

    const requests = await vi.waitFor(async () => {
      const inbox = await fetch(`http://127.0.0.1:${d.port}/inbox?harness=omp&session=listener`).then(
        response => response.json() as Promise<{ items: Array<{ envelope: { kind: string; body: string; from: Record<string, unknown> } }> }>,
      );
      const found = inbox.items.filter(item => item.envelope.kind === 'request');
      expect(found).toHaveLength(2);
      return found;
    }, { timeout: 5_000, interval: 20 });
    const [withSession, withoutSession] = ['with session', 'without session']
      .map(body => requests.find(item => item.envelope.body === body)!.envelope.from);
    expect(withSession).toMatchObject({ harness: 'hermes', session: 'HS-42', project: 'default' });
    expect(withoutSession).toMatchObject({ harness: 'hermes', session: 'unknown' });

    await client.close();
    await d.stop();
  });

  it('coral_graph returns a compact hierarchy for agents', async () => {
    const fixtureRoot = await mkdtemp(join(tmpdir(), 'coral-mcp-graph-'));
    const stateDir = await mkdtemp(join(tmpdir(), 'coral-mcp-state-'));
    const projectCwd = join(fixtureRoot, 'active-project');
    await mkdir(projectCwd);
    await writeFile(
      join(projectCwd, '.coral.json'),
      JSON.stringify({ description: 'An active project for graph discovery.' }),
    );
    const d = await startDaemon(undefined, { roots: [fixtureRoot], stateDir });
    let client: Client | undefined;

    try {

      await post(d.port, '/register', {
        harness: 'service', session: 'worker-1', project: 'active-project', cwd: projectCwd, activity: 'editing',
      });
      await post(d.port, '/register', {
        harness: 'omp',
        session: 'omp-1',
        project: 'active-project',
        cwd: projectCwd,
        title: 'Original task title',
        activity: 'idle',
      });
      await post(d.port, '/register', {
        harness: 'service', session: 'monitor', activity: 'watching',
      });
      // Rescan first: this daemon hosts no Hermes, so a rescan reaps its machine's profile entries.
      await post(d.port, '/rescan', {});
      const raw = await CoralMqtt.connect(d.cfg, { clientId: `mcp-graph-${Date.now()}` });
      await raw.publishRetained(
        dirTopic(d.cfg.machine, 'hermes-profile', 'assistant'),
        JSON.stringify({ description: 'A test persona.', path: '/not/for/agents' }),
      );
      await raw.publishRetained(
        statusTopic(d.cfg.machine, 'hermes', 'assistant', 'interactive-1'),
        JSON.stringify({ activity: 'chatting', startedAt: '2026-01-01T00:00:00Z' }),
      );
      await raw.end();
      // MQTT retained updates have no test-visible completion signal; wait for the broker mirror.
      const { promise, resolve } = Promise.withResolvers<void>();
      setTimeout(resolve, 300);
      await promise;

      const transport = new StdioClientTransport({
        command: process.execPath,
        args: [mcpServer],
        env: { ...process.env, CORAL_HARNESS: 'omp', CORAL_HTTP: `http://127.0.0.1:${d.port}` },
        cwd: tempCwd,
      });
      client = new Client({ name: 'test-client', version: '1.0.0' }, { capabilities: {} });
      await client.connect(transport);

      const result = await client.callTool({ name: 'coral_graph', arguments: {} });
      expect(result.isError).toBeFalsy();
      const [content] = result.content;
      if (!content || content.type !== 'text') throw new Error('coral_graph did not return text');
      const graph: unknown = JSON.parse(content.text);
      expect(graph).toMatchObject({
        machines: {
          [d.cfg.machine]: {
            live: {
              'active-project': {
                service: { 'worker-1': 'editing' },
                omp: { 'omp-1': { title: 'Original task title', activity: 'idle' } },
              },
              _: {
                service: { monitor: 'watching' },
              },
            },
            projects: {
              'active-project': 'An active project for graph discovery.',
            },
            personas: {
              assistant: 'A test persona.',
            },
            hermes: {
              assistant: { 'interactive-1': 'chatting' },
            },
          },
        },
      });
      expect(JSON.stringify(graph)).not.toMatch(/"(?:path|startedAt|updatedAt|presence|status|dir)":/);
    } finally {
      await client?.close();
      await d.stop();
      await rm(fixtureRoot, { recursive: true, force: true });
      await rm(stateDir, { recursive: true, force: true });
    }
  });
});
