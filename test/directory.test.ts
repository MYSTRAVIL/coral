import { describe, it, expect, beforeAll, vi } from 'vitest';
import { mkdtempSync, mkdirSync, writeFileSync, utimesSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Directory } from '../src/daemon/directory.js';

let root: string;
beforeAll(() => {
  root = mkdtempSync(join(tmpdir(), 'coral-dir-'));
  mkdirSync(join(root, 'alpha'));
  writeFileSync(join(root, 'alpha', 'AGENTS.md'), '# Alpha\n\n> quote line\n\nA bus test project.\nMore text.');
  mkdirSync(join(root, 'beta'));
  writeFileSync(join(root, 'beta', '.coral.json'), JSON.stringify({ description: 'explicit wins' }));
  writeFileSync(join(root, 'beta', 'AGENTS.md'), 'should not be used');
  mkdirSync(join(root, 'gamma'));           // no docs at all
  mkdirSync(join(root, 'node_modules'));    // ignored
  mkdirSync(join(root, '.hidden'));         // ignored
});

describe('directory', () => {
  const description = (name: string) => new Directory({ roots: [root], ignore: [] }).rescan().find(e => e.name === name)?.description;

  it('extracts first substantive line, skipping headings and quotes', () => {
    expect(description('alpha')).toBe('A bus test project.');
  });
  it('.coral.json takes precedence', () => {
    expect(description('beta')).toBe('explicit wins');
  });
  it('scans top-level dirs, applies ignore list and dot-filter', () => {
    const entries = new Directory({ roots: [root], ignore: ['node_modules'] }).rescan();
    expect(entries.map(e => e.name).sort()).toEqual(['alpha', 'beta', 'gamma']);
    expect(entries.find(e => e.name === 'gamma')!.description).toBeUndefined();
  });

  it('deduplicates name collisions with first-root-wins', () => {
    const root1 = mkdtempSync(join(tmpdir(), 'coral-root1-'));
    const root2 = mkdtempSync(join(tmpdir(), 'coral-root2-'));

    mkdirSync(join(root1, 'dup'));
    writeFileSync(join(root1, 'dup', 'AGENTS.md'), 'From root1');
    mkdirSync(join(root2, 'dup'));
    writeFileSync(join(root2, 'dup', 'AGENTS.md'), 'From root2');

    const warnSpy = vi.spyOn(console, 'warn').mockImplementation(() => {});

    const dir = new Directory({ roots: [root1, root2], ignore: [] });
    const entries = dir.rescan();
    expect(entries).toEqual([{ name: 'dup', path: join(root1, 'dup'), description: 'From root1' }]);
    expect(dir.resolveProjectPath('dup')).toBe(join(root1, 'dup'));
    expect(warnSpy).toHaveBeenCalledWith(expect.stringContaining('duplicate project "dup"'));
    expect(warnSpy).toHaveBeenCalledWith(expect.stringContaining('keeping first'));

    warnSpy.mockRestore();
  });

  it('mtime cache: tracks source file, re-extracts on higher-precedence arrival', () => {
    const testRoot = mkdtempSync(join(tmpdir(), 'coral-mtime-'));
    mkdirSync(join(testRoot, 'proj'));
    writeFileSync(join(testRoot, 'proj', 'AGENTS.md'), 'From AGENTS');
    writeFileSync(join(testRoot, 'proj', 'README.md'), 'From README');

    const dir = new Directory({ roots: [testRoot], ignore: [] });
    const entries1 = dir.rescan();
    expect(entries1[0].description).toBe('From AGENTS');

    // Touch README.md (lower precedence) → should NOT re-extract
    const now = new Date();
    utimesSync(join(testRoot, 'proj', 'README.md'), now, now);
    const entries2 = dir.rescan();
    expect(entries2[0].description).toBe('From AGENTS'); // cached

    // Create .coral.json (higher precedence) → MUST re-extract
    writeFileSync(join(testRoot, 'proj', '.coral.json'), JSON.stringify({ description: 'From coral.json' }));
    const entries3 = dir.rescan();
    expect(entries3[0].description).toBe('From coral.json');
  });
});
