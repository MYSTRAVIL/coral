// Installs Coral into oh-my-pi (omp), on any platform:
//   1. the Coral hook, bundled, into omp's `extensions` folder: registers sessions, delivers
//      requests, and provides coral_request and coral_complete
//   2. the Coral MCP server in omp's `mcp.json`: coral_graph, coral_status, coral_spawn
//   3. the two omp settings the hook needs (docs/omp-integration.md, "Settings the hook needs")
// Run `npm run build` first. Needs omp and bun on PATH. A second run updates the install; other
// MCP servers and settings stay as they are.
// Usage: node scripts/install-omp.mjs
import { spawnSync } from 'node:child_process';
import { copyFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } from 'node:fs';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { bundleOmpHook } from './bundle-omp-hook.mjs';

const SETTINGS = { 'task.workerThreads': 0, 'mcp.shared': false };

function omp(...args) {
  // On Windows omp can be a .cmd shim, which only a shell can start.
  const result = process.platform === 'win32'
    ? spawnSync(['omp', ...args].join(' '), { shell: true, encoding: 'utf8' })
    : spawnSync('omp', args, { encoding: 'utf8' });
  if (result.status !== 0) {
    throw new Error(`omp ${args.join(' ')} failed; is omp on PATH? ${result.error?.message ?? `${result.stderr}${result.stdout}`.trim()}`);
  }
  return result.stdout.trim();
}

const repoRoot = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const mcpServer = join(repoRoot, 'dist', 'mcp.js');
if (!existsSync(mcpServer)) throw new Error(`${mcpServer} not found; run npm run build first`);

// Everything that can fail on a missing tool or a broken file comes before the first change.
const agentDir = omp('config', 'path');
const bundle = bundleOmpHook();
const mcpPath = join(agentDir, 'mcp.json');
const mcp = existsSync(mcpPath) ? JSON.parse(readFileSync(mcpPath, 'utf8')) : {};
if (mcp === null || typeof mcp !== 'object' || Array.isArray(mcp)) throw new Error(`${mcpPath} is not a JSON object`);

const extensions = join(agentDir, 'extensions');
mkdirSync(extensions, { recursive: true });
const hook = join(extensions, 'coral-omp-hook.ts');
copyFileSync(bundle, hook);
console.log(`hook: ${hook}`);

if (existsSync(mcpPath)) copyFileSync(mcpPath, `${mcpPath}.before-coral`);
mcp.mcpServers = {
  ...mcp.mcpServers,
  coral: {
    type: 'stdio',
    command: process.execPath,
    args: [mcpServer],
    env: { CORAL_HARNESS: 'omp', CORAL_HTTP: process.env.CORAL_HTTP ?? 'http://127.0.0.1:7370' },
  },
};
writeFileSync(mcpPath, `${JSON.stringify(mcp, null, 2)}\n`);
console.log(`MCP server: ${mcpPath}`);

for (const [key, value] of Object.entries(SETTINGS)) {
  const current = JSON.parse(omp('config', 'get', key, '--json')).value;
  if (current === value) continue;
  omp('config', 'set', key, String(value));
  console.log(`omp setting: ${key} = ${value} (was ${current})`);
}
console.log('Done. omp sessions that start from now on join the bus.');
