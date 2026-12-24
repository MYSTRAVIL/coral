import { readdirSync, readFileSync, statSync, existsSync } from 'node:fs';
import { join } from 'node:path';
import { iconSha, IconReader } from './project-icon.js';
import type { ProjectDirPayload, ProjectIcon } from '../types.js';

export interface DirEntry {
  name: string;
  path: string;
  description?: string;
  /** `icon.svg` / `icon.png` at the project root (see project-icon.ts); projects only. */
  icon?: ProjectIcon;
}

/** DirEntry as persisted in dir-last.json: the icon bytes are replaced by their fingerprint. */
export type StoredDirEntry = Omit<DirEntry, 'icon'> & { iconSha?: string };

export function toStored(entry: DirEntry): StoredDirEntry {
  const { icon, ...rest } = entry;
  const sha = iconSha(icon);
  return sha ? { ...rest, iconSha: sha } : rest;
}

/** Retained `dir/<machine>/project/<name>` payload. `icon` is omitted when the project has none. */
export function projectPayload(entry: DirEntry): string {
  const payload: ProjectDirPayload = { description: entry.description, path: entry.path, icon: entry.icon };
  return JSON.stringify(payload);
}

function isSubstantiveLine(line: string): boolean {
  const trimmed = line.trim();
  if (!trimmed) return false;
  if (trimmed.startsWith('#')) return false;
  if (trimmed.startsWith('>')) return false;
  if (trimmed.startsWith('---')) return false;
  if (trimmed.startsWith('|')) return false;
  if (trimmed.startsWith('[')) return false;
  if (trimmed.startsWith('!')) return false;
  if (trimmed.startsWith('<')) return false;
  return true;
}

function stripMarkdown(text: string): string {
  // Strip bold/italic markers: **text**, *text*, __text__, _text_
  return text
    .replace(/\*\*(.+?)\*\*/g, '$1')
    .replace(/\*(.+?)\*/g, '$1')
    .replace(/__(.+?)__/g, '$1')
    .replace(/_(.+?)_/g, '$1');
}

function extractFromMarkdown(filePath: string): string | undefined {
  if (!existsSync(filePath)) return undefined;

  try {
    const content = readFileSync(filePath, 'utf8');
    const lines = content.split('\n');

    for (const line of lines) {
      if (isSubstantiveLine(line)) {
        const stripped = stripMarkdown(line.trim());
        return stripped.length > 140 ? stripped.slice(0, 140) : stripped;
      }
    }
  } catch (err) {
    // ignore read errors
  }

  return undefined;
}

function extractDescriptionWithSource(dir: string): { description?: string; sourcePath?: string } {
  // Precedence: .coral.json → AGENTS.md → README.md
  const candidates = [
    join(dir, '.coral.json'),
    join(dir, 'AGENTS.md'),
    join(dir, 'README.md'),
  ];

  // Try .coral.json
  const coralJsonPath = candidates[0];
  if (existsSync(coralJsonPath)) {
    try {
      const content = readFileSync(coralJsonPath, 'utf8');
      const parsed = JSON.parse(content);
      if (parsed.description && typeof parsed.description === 'string') {
        const desc = parsed.description.trim();
        return {
          description: desc.length > 140 ? desc.slice(0, 140) : desc,
          sourcePath: coralJsonPath,
        };
      }
    } catch (err) {
      // malformed JSON → fall through
    }
  }

  // Try markdown files
  for (let i = 1; i < candidates.length; i++) {
    const filePath = candidates[i];
    const desc = extractFromMarkdown(filePath);
    if (desc) return { description: desc, sourcePath: filePath };
  }

  return {};
}

interface MtimeCache {
  [path: string]: { sourcePath: string; mtime: number; description?: string };
}

export class Directory {
  private cfg: { roots: string[]; ignore: string[] };
  private mtimeCache: MtimeCache = {};
  private icons = new IconReader();
  private lastEntries: DirEntry[] = [];

  constructor(cfg: { roots: string[]; ignore: string[] }) {
    this.cfg = cfg;
  }

  // Root children first (first-root-wins), then `extra` projects that live outside the roots
  // (known projects resolved from session cwds). An extra is kept only while its directory exists.
  rescan(extra: { name: string; path: string }[] = []): DirEntry[] {
    const seen = new Map<string, string>(); // name -> path (first-root-wins)
    const entries: DirEntry[] = [];

    for (const root of this.cfg.roots) {
      if (!existsSync(root)) continue;

      try {
        const items = readdirSync(root, { withFileTypes: true });
        for (const item of items) {
          if (!item.isDirectory()) continue;
          if (item.name.startsWith('.')) continue;
          if (this.cfg.ignore.some(ig => ig.toLowerCase() === item.name.toLowerCase())) continue;

          const dirPath = join(root, item.name);
          const existingPath = seen.get(item.name);
          if (existingPath) {
            console.warn(`coral: duplicate project "${item.name}" at ${dirPath} (already seen at ${existingPath}, keeping first)`);
            continue;
          }

          seen.set(item.name, dirPath);
          const description = this.extractDescriptionCached(dirPath);
          entries.push({ name: item.name, path: dirPath, description, icon: this.icons.read(dirPath) });
        }
      } catch (err) {
        // ignore read errors
      }
    }

    for (const { name, path } of extra) {
      if (seen.has(name) || this.cfg.ignore.some(ig => ig.toLowerCase() === name.toLowerCase())) continue;
      try { if (!statSync(path).isDirectory()) continue; } catch { continue; }
      seen.set(name, path);
      entries.push({ name, path, description: this.extractDescriptionCached(path), icon: this.icons.read(path) });
    }

    this.lastEntries = entries;
    return entries;
  }

  private extractDescriptionCached(dir: string): string | undefined {
    const { description, sourcePath } = extractDescriptionWithSource(dir);

    if (!sourcePath) {
      delete this.mtimeCache[dir];
      return undefined;
    }

    const cached = this.mtimeCache[dir];

    // Re-extract if:
    // 1. No cache entry
    // 2. Source file changed (different path or mtime)
    if (cached && cached.sourcePath === sourcePath) {
      try {
        const stats = statSync(sourcePath);
        if (cached.mtime === stats.mtimeMs) {
          return cached.description;
        }
      } catch (err) {
        // stat error → re-extract
      }
    }

    // Re-extract: either no cache, source changed, or mtime changed
    let mtime = 0;
    try {
      const stats = statSync(sourcePath);
      mtime = stats.mtimeMs;
    } catch (err) {
      // ignore stat errors
    }

    this.mtimeCache[dir] = { sourcePath, mtime, description };
    return description;
  }

  resolveProjectPath(name: string): string | undefined {
    const entry = this.lastEntries.find(e => e.name === name);
    return entry?.path;
  }

  // Entries are compared by name, path, description and icon fingerprint. `prev` may be the
  // stored form (dir-last.json keeps only the icon's sha) or full entries.
  diff(prev: (DirEntry | StoredDirEntry)[], next: DirEntry[]): { added: DirEntry[]; removed: string[]; changed: DirEntry[] } {
    const prevMap = new Map(prev.map(e => [e.name, e]));
    const nextMap = new Map(next.map(e => [e.name, e]));

    const added: DirEntry[] = [];
    const changed: DirEntry[] = [];
    const removed: string[] = [];

    for (const entry of next) {
      const prevEntry = prevMap.get(entry.name);
      if (!prevEntry) {
        added.push(entry);
      } else if (
        prevEntry.description !== entry.description ||
        prevEntry.path !== entry.path ||
        ('iconSha' in prevEntry ? prevEntry.iconSha : iconSha((prevEntry as DirEntry).icon)) !== iconSha(entry.icon)
      ) {
        changed.push(entry);
      }
    }

    for (const entry of prev) {
      if (!nextMap.has(entry.name)) {
        removed.push(entry.name);
      }
    }

    return { added, removed, changed };
  }
}
