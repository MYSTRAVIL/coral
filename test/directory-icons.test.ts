import { describe, it, expect, beforeEach } from 'vitest';
import { mkdtempSync, mkdirSync, writeFileSync, rmSync, utimesSync, symlinkSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { Directory, projectPayload, toStored, type DirEntry } from '../src/daemon/directory.js';
import { ICON_MAX_BYTES } from '../src/daemon/project-icon.js';
import { BusMirror } from '../src/daemon/mirror.js';
import { dirTopic } from '../src/types.js';

const SVG = '<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 8 8"><rect width="8" height="8"/></svg>';
const PNG = Buffer.from('89504e470d0a1a0a0000000d49484452', 'hex'); // PNG signature + IHDR start; content is opaque to corald

let root: string;
let dir: Directory;
beforeEach(() => {
  root = mkdtempSync(join(tmpdir(), 'coral-icons-'));
  dir = new Directory({ roots: [root], ignore: [] });
});

function project(name: string): string {
  const p = join(root, name);
  mkdirSync(p);
  return p;
}
const entry = (name: string) => dir.rescan().find(e => e.name === name)!;

describe('project icons', () => {
  it('reads icon.svg as a base64 image/svg+xml icon', () => {
    writeFileSync(join(project('a'), 'icon.svg'), SVG);
    expect(entry('a').icon).toEqual({ type: 'image/svg+xml', data: Buffer.from(SVG).toString('base64') });
  });

  it('reads icon.png as a base64 image/png icon', () => {
    writeFileSync(join(project('a'), 'icon.png'), PNG);
    expect(entry('a').icon).toEqual({ type: 'image/png', data: PNG.toString('base64') });
  });

  it('prefers icon.svg over icon.png', () => {
    const p = project('a');
    writeFileSync(join(p, 'icon.png'), PNG);
    writeFileSync(join(p, 'icon.svg'), SVG);
    expect(entry('a').icon?.type).toBe('image/svg+xml');
  });

  it('has no icon when neither file exists', () => {
    project('a');
    expect(entry('a').icon).toBeUndefined();
  });

  it('skips a symlinked icon, so a link to a file elsewhere is never published', (ctx) => {
    const p = project('a');
    const secret = join(root, 'secret.txt');
    writeFileSync(secret, 'TOKEN=abc');
    try { symlinkSync(secret, join(p, 'icon.svg'), 'file'); } catch { ctx.skip(); }
    expect(entry('a').icon).toBeUndefined();
  });

  it('skips a file over 32 KB and falls back to the next candidate', () => {
    const p = project('a');
    writeFileSync(join(p, 'icon.svg'), 'x'.repeat(ICON_MAX_BYTES + 1));
    expect(entry('a').icon).toBeUndefined();
    writeFileSync(join(p, 'icon.png'), PNG);
    expect(entry('a').icon?.type).toBe('image/png');
  });

  it('accepts a file of exactly 32 KB', () => {
    writeFileSync(join(project('a'), 'icon.svg'), 'x'.repeat(ICON_MAX_BYTES));
    expect(entry('a').icon?.type).toBe('image/svg+xml');
  });

  it('serves the cached icon while mtime and size are unchanged, re-reads when they change', () => {
    const p = project('a');
    const file = join(p, 'icon.svg');
    writeFileSync(file, SVG);
    const first = entry('a').icon!;
    expect(entry('a').icon).toBe(first); // same object: no re-read

    writeFileSync(file, SVG.replace('8"/>', '9"/>'));
    utimesSync(file, new Date(), new Date(Date.now() + 5000));
    const second = entry('a').icon!;
    expect(second).not.toBe(first);
    expect(second.data).not.toBe(first.data);
  });

  it('puts the icon in the retained project payload and omits it when absent', () => {
    writeFileSync(join(project('a'), 'icon.svg'), SVG);
    project('b');
    const withIcon = JSON.parse(projectPayload(entry('a')));
    expect(withIcon.icon).toEqual({ type: 'image/svg+xml', data: Buffer.from(SVG).toString('base64') });
    expect(withIcon.path).toBe(join(root, 'a'));
    expect('icon' in JSON.parse(projectPayload(entry('b')))).toBe(false);
  });

  describe('republish diff', () => {
    // dir-last.json round trip, as corald does between rescans
    const persisted = (entries: DirEntry[]) => JSON.parse(JSON.stringify(entries.map(toStored)));

    it('stores only a fingerprint of the icon in dir-last.json', () => {
      writeFileSync(join(project('a'), 'icon.svg'), SVG);
      const stored = persisted(dir.rescan());
      expect(JSON.stringify(stored)).not.toContain(Buffer.from(SVG).toString('base64'));
      expect(stored[0].iconSha).toMatch(/^[0-9a-f]{40}$/);
    });

    it('does not report an unchanged icon as changed', () => {
      writeFileSync(join(project('a'), 'icon.svg'), SVG);
      const d = dir.diff(persisted(dir.rescan()), dir.rescan());
      expect(d).toEqual({ added: [], removed: [], changed: [] });
    });

    it('republishes when the icon changes', () => {
      const p = project('a');
      const file = join(p, 'icon.svg');
      writeFileSync(file, SVG);
      const prev = persisted(dir.rescan());
      writeFileSync(file, SVG.replace('8"/>', '9"/>'));
      utimesSync(file, new Date(), new Date(Date.now() + 5000));
      expect(dir.diff(prev, dir.rescan()).changed.map(e => e.name)).toEqual(['a']);
    });

    it('republishes when an icon is added', () => {
      const p = project('a');
      const prev = persisted(dir.rescan());
      writeFileSync(join(p, 'icon.png'), PNG);
      expect(dir.diff(prev, dir.rescan()).changed.map(e => e.name)).toEqual(['a']);
    });

    it('republishes without an icon when it is removed', () => {
      const p = project('a');
      writeFileSync(join(p, 'icon.svg'), SVG);
      const prev = persisted(dir.rescan());
      rmSync(join(p, 'icon.svg'));
      const { changed } = dir.diff(prev, dir.rescan());
      expect(changed.map(e => e.name)).toEqual(['a']);
      expect('icon' in JSON.parse(projectPayload(changed[0]))).toBe(false);
    });

    it('republishes an entry once when dir-last.json predates icons', () => {
      writeFileSync(join(project('a'), 'icon.svg'), SVG);
      const legacy = dir.rescan().map(({ icon, ...rest }) => rest); // old dir-last.json shape
      expect(dir.diff(legacy, dir.rescan()).changed.map(e => e.name)).toEqual(['a']);
    });
  });

  it('keeps the icon out of the bus graph', () => {
    const mirror = new BusMirror();
    writeFileSync(join(project('a'), 'icon.svg'), SVG);
    const topic = dirTopic('m1', 'project', 'a');
    mirror.apply(topic, projectPayload(entry('a')));
    const snap = mirror.snapshot();
    expect(snap.dir).toHaveLength(1);
    expect(snap.dir[0].name).toBe('a');
    expect(JSON.stringify(snap)).not.toContain(Buffer.from(SVG).toString('base64'));
    expect(snap.dir[0]).not.toHaveProperty('icon');
  });
});
