import { describe, it, expect, afterAll } from 'vitest';
import { mkdtempSync, mkdirSync, writeFileSync, readFileSync, rmSync } from 'node:fs';
import { homedir, tmpdir } from 'node:os';
import { join } from 'node:path';
import { KnownProjects, resolveProject } from '../src/daemon/known-projects.js';

// Steps 3-4 of the resolver skip temp paths, so these fixtures live outside os.tmpdir().
// `home` is the fixture base, which bounds every upward walk to the fixture tree.
const home = mkdtempSync(join(homedir(), '.coral-resolver-'));
afterAll(() => rmSync(home, { recursive: true, force: true }));

function dir(...parts: string[]): string {
  const p = join(home, ...parts);
  mkdirSync(p, { recursive: true });
  return p;
}

describe('resolveProject', () => {
  const root = dir('Projects');

  it('names a git repo by its toplevel, from any depth', () => {
    const repo = dir('dotfiles');
    dir('dotfiles', '.git');
    const nested = dir('dotfiles', 'claude', 'skills');
    expect(resolveProject(nested, [root], [], home)).toEqual({ name: 'dotfiles', path: repo });
  });

  it('maps a linked worktree to its main repo', () => {
    const main = dir('coral');
    const wtGitdir = dir('coral', '.git', 'worktrees', 'feature');
    writeFileSync(join(wtGitdir, 'commondir'), '../..\n');
    const wt = dir('coral-feature');
    writeFileSync(join(wt, '.git'), `gitdir: ${wtGitdir}\n`);
    expect(resolveProject(join(wt), [root], [], home)).toEqual({ name: 'coral', path: main });
  });

  it('treats a gitfile without commondir (submodule) as its own toplevel', () => {
    const sub = dir('super', 'vendor', 'lib');
    dir('super', '.git', 'modules', 'lib');
    writeFileSync(join(sub, '.git'), 'gitdir: ../../.git/modules/lib\n');
    expect(resolveProject(sub, [root], [], home)).toEqual({ name: 'lib', path: sub });
  });

  it('uses the first segment under a root for a non-git project', () => {
    dir('Projects', 'moodboard', 'src');
    expect(resolveProject(join(root, 'moodboard', 'src'), [root], [], home))
      .toEqual({ name: 'moodboard', path: join(root, 'moodboard') });
    expect(resolveProject(root, [root], [], home)).toBeUndefined();
  });

  it('falls back to the nearest marker ancestor, then to the folder itself', () => {
    const notes = dir('notes');
    writeFileSync(join(notes, 'AGENTS.md'), '# notes\n');
    expect(resolveProject(dir('notes', 'drafts'), [root], [], home)).toEqual({ name: 'notes', path: notes });
    const plain = dir('scratchpad');
    expect(resolveProject(plain, [root], [], home)).toEqual({ name: 'scratchpad', path: plain });
  });

  it('yields no project for home, temp paths, and missing folders', () => {
    expect(resolveProject(home, [root], [], home)).toBeUndefined();
    expect(resolveProject(dir('tmp', 'probe'), [root], [], home)).toBeUndefined();
    // A git clone in a temp folder is scratch too; a configured root inside one is not.
    dir('tmp', 'audit', 'repo', '.git');
    expect(resolveProject(join(home, 'tmp', 'audit', 'repo'), [root], [], home)).toBeUndefined();
    expect(resolveProject(join(home, 'tmp', 'audit', 'repo'), [join(home, 'tmp', 'audit')], [], home)?.name).toBe('repo');
    expect(resolveProject(join(home, 'gone'), [root], [], home)).toBeUndefined();
  });

  it('drops a project whose resolved name is on the ignore list', () => {
    dir('test-proj', '.git');
    const inner = dir('test-proj', 'src');
    expect(resolveProject(inner, [root], ['Test-Proj'], home)).toBeUndefined();
    expect(resolveProject(inner, [root], ['other'], home)?.name).toBe('test-proj');
  });
});

describe('KnownProjects', () => {
  it('persists name -> path, keeps the path while its folder exists, and fills a legacy name-only entry', () => {
    const [legacy, coral, elsewhere] = [dir('p', 'legacy'), dir('p', 'coral'), dir('elsewhere', 'coral')];
    const stateDir = mkdtempSync(join(tmpdir(), 'coral-known-'));
    writeFileSync(join(stateDir, 'known-projects.json'), JSON.stringify(['legacy']));
    const k = new KnownProjects(stateDir);
    k.load();
    expect(k.has('legacy')).toBe(true);
    expect(k.withPaths()).toEqual([]);

    expect(k.add('legacy', legacy)).toBe(true);
    expect(k.add('coral', coral)).toBe(true);
    expect(k.add('coral', elsewhere)).toBe(false);
    expect(k.add(undefined)).toBe(false);

    const reloaded = new KnownProjects(stateDir);
    reloaded.load();
    expect(reloaded.withPaths()).toEqual([
      { name: 'coral', path: coral },
      { name: 'legacy', path: legacy },
    ]);
    expect(JSON.parse(readFileSync(join(stateDir, 'known-projects.json'), 'utf8')))
      .toEqual({ coral, legacy });
  });

  it('follows a project whose folder moved, and drops entries whose folder is gone or scratch at load', () => {
    const stateDir = mkdtempSync(join(tmpdir(), 'coral-known-'));
    const old = dir('old-place', 'mover');
    const k = new KnownProjects(stateDir);
    k.add('mover', old);
    k.add('kept', dir('kept'));
    k.add('scratch', dir('tmp', 'scratch'));
    k.add('name-only');
    const moved = dir('new-place', 'mover');
    rmSync(old, { recursive: true });
    expect(k.add('mover', moved)).toBe(true);
    expect(k.withPaths()).toContainEqual({ name: 'mover', path: moved });

    rmSync(moved, { recursive: true });
    const reloaded = new KnownProjects(stateDir);
    reloaded.load();
    expect(JSON.parse(readFileSync(join(stateDir, 'known-projects.json'), 'utf8')))
      .toEqual({ kept: join(home, 'kept'), 'name-only': null });
    expect(reloaded.has('mover')).toBe(false);
  });

  it('seeds from OMP session history only, dropping folders that no longer exist', () => {
    const sessHome = mkdtempSync(join(tmpdir(), 'coral-home-'));
    const stateDir = mkdtempSync(join(tmpdir(), 'coral-state-'));
    const root = join(sessHome, 'Projects');
    mkdirSync(join(root, 'coral'), { recursive: true });
    mkdirSync(join(root, 'moodboard'), { recursive: true });

    const bucket = (name: string, lines: object[], base = join(sessHome, '.omp', 'agent', 'sessions')) => {
      mkdirSync(join(base, name), { recursive: true });
      writeFileSync(join(base, name, 's.jsonl'), lines.map(l => JSON.stringify(l)).join('\n') + '\n');
    };
    bucket('-Projects-coral', [{ type: 'title' }, { type: 'session', cwd: join(root, 'coral') }]);
    bucket('-Projects-deleted', [{ type: 'session', cwd: join(root, 'deleted') }]);
    // Retired Claude Code history must not seed active projects.
    bucket('C--Projects-moodboard', [{ cwd: join(root, 'moodboard'), type: 'user' }], join(sessHome, '.claude', 'projects'));

    const k = new KnownProjects(stateDir);
    k.seedFromSessions([root], [], sessHome);
    expect(k.withPaths()).toEqual([{ name: 'coral', path: join(root, 'coral') }]);
  });
});
