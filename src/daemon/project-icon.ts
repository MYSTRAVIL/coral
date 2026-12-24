import { createHash } from 'node:crypto';
import { lstatSync, readFileSync } from 'node:fs';
import { join } from 'node:path';
import type { ProjectIcon } from '../types.js';

export const ICON_MAX_BYTES = 32 * 1024;

// Project icon convention: `icon.svg` at the project root, else `icon.png`. Readers draw it in full
// colour. SVG wins over PNG; a file over ICON_MAX_BYTES (or empty) is skipped. A
// symlink is skipped too: the icon is published to every machine on the bus, so a link to a
// secret elsewhere on disk must never be read.
const CANDIDATES: { file: string; type: ProjectIcon['type'] }[] = [
  { file: 'icon.svg', type: 'image/svg+xml' },
  { file: 'icon.png', type: 'image/png' },
];

/** Short stable fingerprint of an icon; entries compare icons by this, dir-last.json stores it. */
export function iconSha(icon: ProjectIcon | undefined): string | undefined {
  if (!icon) return undefined;
  return createHash('sha1').update(icon.type).update('\0').update(icon.data).digest('hex');
}

interface CacheEntry { file: string; mtimeMs: number; size: number; icon: ProjectIcon }

/** Reads project icons, re-reading a file only when its path, mtime or size changed. */
export class IconReader {
  private cache = new Map<string, CacheEntry>();

  read(dir: string): ProjectIcon | undefined {
    for (const { file, type } of CANDIDATES) {
      const path = join(dir, file);
      let st;
      try { st = lstatSync(path); } catch { continue; }
      if (!st.isFile() || st.size === 0 || st.size > ICON_MAX_BYTES) continue;

      const cached = this.cache.get(dir);
      if (cached && cached.file === path && cached.mtimeMs === st.mtimeMs && cached.size === st.size) {
        return cached.icon;
      }
      try {
        const bytes = readFileSync(path);
        if (bytes.length === 0 || bytes.length > ICON_MAX_BYTES) continue;
        const icon: ProjectIcon = { type, data: bytes.toString('base64') };
        this.cache.set(dir, { file: path, mtimeMs: st.mtimeMs, size: st.size, icon });
        return icon;
      } catch { continue; }
    }
    this.cache.delete(dir);
    return undefined;
  }
}
