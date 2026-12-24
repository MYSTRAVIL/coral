// `npm test`: runs vitest from the real spelling of this folder. VS Code and omp open Windows folders
// as `c:\`, vite answers `C:\`, and vitest 4 and 5 then load themselves twice and find no tests.
// Usage: node scripts/test.mjs [vitest arguments]
import { spawnSync } from 'node:child_process';
import { realpathSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const root = realpathSync.native(join(dirname(fileURLToPath(import.meta.url)), '..'));
const vitest = join(root, 'node_modules', 'vitest', 'vitest.mjs');
const { status } = spawnSync(process.execPath, [vitest, 'run', ...process.argv.slice(2)], { cwd: root, stdio: 'inherit' });
process.exit(status ?? 1);
