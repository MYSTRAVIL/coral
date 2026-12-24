// Bundles the Coral omp hook into the one file omp loads. omp loads an extension with no
// node_modules, so omp-session-core is inlined; omp provides its own @oh-my-pi/* packages, so
// those stay imports. The bundle is JavaScript under the hook's `.ts` name, the name it is
// installed as. Needs bun on PATH.
// Usage: node scripts/bundle-omp-hook.mjs [outfile]   (default dist/coral-omp-hook.ts)
import { spawnSync } from 'node:child_process';
import { dirname, join, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const repoRoot = resolve(dirname(fileURLToPath(import.meta.url)), '..');
const HOOK_SOURCE = join(repoRoot, 'hooks', 'coral-omp-hook.ts');
const HOOK_BUNDLE = join(repoRoot, 'dist', 'coral-omp-hook.ts');

/** Writes the bundle to `outfile` and returns its path. Throws when bun is missing or fails. */
export function bundleOmpHook(outfile = HOOK_BUNDLE) {
  const args = ['build', HOOK_SOURCE, '--target=bun', '--format=esm', '--external=@oh-my-pi/*', `--outfile=${outfile}`];
  // On Windows bun is often a .cmd shim, which only a shell can start.
  const result = process.platform === 'win32'
    ? spawnSync(['bun', ...args].map(arg => `"${arg}"`).join(' '), { shell: true, encoding: 'utf8' })
    : spawnSync('bun', args, { encoding: 'utf8' });
  if (result.status !== 0) {
    throw new Error(`bun build failed: ${result.error?.message ?? `${result.stderr}${result.stdout}`.trim()}`);
  }
  return outfile;
}

if (process.argv[1] && resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  console.log(bundleOmpHook(process.argv[2] ? resolve(process.argv[2]) : undefined));
}
