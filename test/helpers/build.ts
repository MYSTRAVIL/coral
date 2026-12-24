import { execFile } from 'node:child_process';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';

const projectRoot = resolve(dirname(fileURLToPath(import.meta.url)), '..', '..');

/**
 * Compiles `src` into a folder of the calling test file and returns it. Never into `dist/`: the live
 * corald and MCP servers run from there, and two test files that rebuild it at once break each other.
 */
export async function buildFor(name: string): Promise<string> {
  const out = join(projectRoot, 'dist-test', name);
  await promisify(execFile)(process.execPath, [join(projectRoot, 'node_modules', 'typescript', 'bin', 'tsc'), '--outDir', out],
    { cwd: projectRoot, windowsHide: true });
  return out;
}
