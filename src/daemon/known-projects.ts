import { existsSync, readFileSync, writeFileSync, readdirSync, statSync, openSync, readSync, closeSync } from 'node:fs';
import type { Dirent } from 'node:fs';
import { basename, dirname, join, resolve } from 'node:path';
import { homedir } from 'node:os';
import { pathKey } from './path-key.js';

const FILE = 'known-projects.json';

export interface ResolvedProject {
  name: string;
  path: string;
}

// Files or folders whose presence marks a directory as a project root (resolver step 3).
const MARKERS = ['.omp', 'memory', 'AGENTS.md', 'CLAUDE.md', 'package.json', 'pyproject.toml', 'Cargo.toml'];

// Home and filesystem roots are never projects, and resolver walks stop before reaching them.
function isBoundary(dir: string, home: string): boolean {
  return dirname(dir) === dir || pathKey(dir) === pathKey(home);
}

function isInside(path: string, root: string): boolean {
  const p = pathKey(path);
  const r = pathKey(root);
  return p === r || p.startsWith(r + (process.platform === 'win32' ? '\\' : '/'));
}

// A path with a `tmp`/`temp` segment (os.tmpdir(), ad-hoc scratch dirs) that no configured root
// holds. A git clone there is as short-lived as any other folder in it.
function isScratch(path: string, roots: string[]): boolean {
  return path.split(/[\\/]+/).some(seg => /^te?mp$/i.test(seg)) && !roots.some(root => isInside(path, root));
}

function isDir(p: string): boolean {
  try { return statSync(p).isDirectory(); } catch { return false; }
}

function isFile(p: string): boolean {
  try { return statSync(p).isFile(); } catch { return false; }
}

// Walk up from `start`, excluding boundaries, and return the first directory `match` accepts.
function walkUp(start: string, home: string, match: (dir: string) => string | undefined): string | undefined {
  for (let dir = resolve(start); !isBoundary(dir, home); dir = dirname(dir)) {
    const hit = match(dir);
    if (hit) return hit;
  }
  return undefined;
}

// Git toplevel for `dir`, with worktrees mapped to their main repo. Filesystem-only (no git
// process): a `.git` directory marks the toplevel; a `.git` file points at a gitdir, and a gitdir
// carrying `commondir` is a linked worktree whose main repo owns the common `.git` directory.
function gitToplevel(dir: string): string | undefined {
  const dotGit = join(dir, '.git');
  if (isDir(dotGit)) return dir;
  if (!isFile(dotGit)) return undefined;
  try {
    const m = /^gitdir:\s*(.+)$/m.exec(readFileSync(dotGit, 'utf8'));
    if (!m) return dir;
    const gitdir = resolve(dir, m[1].trim());
    const commondirFile = join(gitdir, 'commondir');
    if (!isFile(commondirFile)) return dir; // submodule or plain gitfile: this dir is the toplevel
    const common = resolve(gitdir, readFileSync(commondirFile, 'utf8').trim());
    return basename(common).toLowerCase() === '.git' ? dirname(common) : dir;
  } catch {
    return dir;
  }
}

// Map a working directory to its project. Resolution order:
//   1. git toplevel (worktrees resolve to the main repo);
//   2. first path segment beneath a configured root;
//   3. nearest ancestor holding a project marker (MARKERS);
//   4. the cwd folder itself.
// Home, filesystem roots, configured roots themselves, and temp paths outside the configured roots
// yield no project. Step 4 also requires the cwd to exist, so a deleted scratch dir never becomes a project.
// A resolved name on the `ignore` list (config, case-insensitive) also yields no project.
export function resolveProject(cwd: string, roots: string[], ignore: string[] = [], home = homedir()): ResolvedProject | undefined {
  const project = resolveUnfiltered(cwd, roots, home);
  return project && !ignore.some(ig => ig.toLowerCase() === project.name.toLowerCase()) ? project : undefined;
}

function resolveUnfiltered(cwd: string, roots: string[], home: string): ResolvedProject | undefined {
  if (!cwd) return undefined;
  const abs = resolve(cwd);
  if (isBoundary(abs, home)) return undefined;

  if (isScratch(abs, roots)) return undefined;
  const top = walkUp(abs, home, gitToplevel);
  if (top) return { name: basename(top), path: top };

  for (const root of roots) {
    if (pathKey(abs) === pathKey(root)) return undefined; // a root is a container, not a project
    if (!isInside(abs, root)) continue;
    const first = abs.slice(resolve(root).replace(/[\\/]+$/, '').length).split(/[\\/]+/).filter(Boolean)[0];
    if (first) return { name: first, path: join(resolve(root), first) };
  }

  const marked = walkUp(abs, home, dir => (MARKERS.some(m => existsSync(join(dir, m))) ? dir : undefined));
  if (marked) return { name: basename(marked), path: marked };

  return isDir(abs) ? { name: basename(abs), path: abs } : undefined;
}

// Read the first working directory recorded in an OMP session file. Scan a bounded head
// (transcripts grow to megabytes) and return the first top-level `cwd` string found.
function firstCwd(file: string): string | undefined {
  let head: string;
  try {
    const fd = openSync(file, 'r');
    try {
      const buf = Buffer.alloc(64 * 1024);
      head = buf.toString('utf8', 0, readSync(fd, buf, 0, buf.length, 0));
    } finally { closeSync(fd); }
  } catch { return undefined; }
  let seen = 0;
  for (const line of head.split('\n')) {
    if (!line.trim()) continue;
    if (++seen > 40) break;
    try {
      const obj: unknown = JSON.parse(line);
      if (obj && typeof obj === 'object' && 'cwd' in obj) {
        const cwd = obj.cwd;
        if (typeof cwd === 'string' && cwd) return cwd;
      }
    } catch { /* skip non-JSON or truncated line */ }
  }
  return undefined;
}

// One recorded cwd per OMP session bucket under `dir`; each bucket maps to one cwd.
function bucketCwds(dir: string): string[] {
  if (!existsSync(dir)) return [];
  const out: string[] = [];
  let buckets: string[];
  try { buckets = readdirSync(dir); } catch { return out; }
  for (const bucket of buckets) {
    const bucketPath = join(dir, bucket);
    let files: Dirent[];
    try { files = readdirSync(bucketPath, { withFileTypes: true }); } catch { continue; }
    const jsonl = files.find(f => f.isFile() && f.name.endsWith('.jsonl'));
    if (!jsonl) continue;
    const cwd = firstCwd(join(bucketPath, jsonl.name));
    if (cwd) out.push(cwd);
  }
  return out;
}

// The projects an agent has actually worked in, with their paths. Populated at register/status
// time and from local OMP session history on every start. Persisted to
// <stateDir>/known-projects.json as { name: path }; a legacy name array loads with no paths
// (the root scan still supplies paths for those).
export class KnownProjects {
  private entries = new Map<string, string | undefined>();
  private readonly file: string;

  constructor(stateDir: string) {
    this.file = join(stateDir, FILE);
  }

  // Drops entries whose folder is gone or is a scratch folder: they resolve to nothing, and a dead
  // name would keep a real project from recording its path. A legacy entry without a path stays.
  load(roots: string[] = []): void {
    if (!existsSync(this.file)) return;
    try {
      const parsed: unknown = JSON.parse(readFileSync(this.file, 'utf8'));
      if (Array.isArray(parsed)) {
        for (const n of parsed) if (typeof n === 'string') this.entries.set(n, undefined);
      } else if (parsed && typeof parsed === 'object') {
        for (const [n, p] of Object.entries(parsed)) {
          this.entries.set(n, typeof p === 'string' && p ? p : undefined);
        }
      }
    } catch { /* corrupt file → start empty */ }
    let dropped = 0;
    for (const [name, path] of this.entries) {
      if (!path || (isDir(path) && !isScratch(path, roots))) continue;
      this.entries.delete(name);
      dropped += 1;
    }
    if (dropped > 0) this.persist();
  }

  get size(): number { return this.entries.size; }
  has(name: string): boolean { return this.entries.has(name); }

  // Known projects with a recorded path, for the directory scan.
  withPaths(): ResolvedProject[] {
    const out: ResolvedProject[] = [];
    for (const [name, path] of this.entries) if (path) out.push({ name, path });
    return out;
  }

  // Record a project. Returns true when the store changed: a new name, a first path for a name known
  // without one, or a new path for one whose folder is gone (it moved). While its folder exists, a
  // name keeps the path it has.
  add(name: string | undefined, path?: string): boolean {
    if (!name) return false;
    const known = this.entries.get(name);
    if (this.entries.has(name) && (!path || (known && isDir(known)))) return false;
    this.entries.set(name, path);
    this.persist();
    return true;
  }

  private persist(): void {
    const sorted = [...this.entries.keys()].sort();
    const obj = Object.fromEntries(sorted.map(n => [n, this.entries.get(n) ?? null]));
    try { writeFileSync(this.file, JSON.stringify(obj, null, 2), 'utf8'); }
    catch { /* best-effort; the in-memory map still gates this run */ }
  }

  // Merge projects from local OMP session history: resolve each session's recorded cwd and
  // keep projects whose directory still exists. Cheap enough to run on every start.
  seedFromSessions(roots: string[], ignore: string[] = [], home = homedir()): void {
    const store = join(home, '.omp', 'agent', 'sessions');
    for (const cwd of bucketCwds(store)) {
      const project = resolveProject(cwd, roots, ignore, home);
      if (project && isDir(project.path)) this.add(project.name, project.path);
    }
  }
}
