import { readdirSync, readFileSync, existsSync } from 'node:fs';
import type { Dirent } from 'node:fs';
import { join } from 'node:path';
import type { DirEntry } from './directory.js';

/**
 * Extract the `description` scalar from a hermes `profile.yaml`. Hermes writes these
 * with `yaml.safe_dump`, so a 1-2 sentence description is a plain (optionally folded
 * across indented continuation lines) or single-quoted scalar, e.g.
 *
 *   description: Coral-style server operator for SSH-based multi-server administration,
 *     monitoring, deployments, backups, and incident response.
 *   description_auto: false
 *
 * We only need this one field, so parse it directly instead of pulling in a YAML dep:
 * take the value after `description:`, fold in any following more-indented lines, and
 * unwrap a surrounding quote. Returns undefined when absent/empty.
 */
export function extractYamlDescription(text: string): string | undefined {
  const lines = text.split(/\r?\n/);
  const start = lines.findIndex(l => /^description\s*:/.test(l));
  if (start < 0) return undefined;

  const collected = [lines[start].replace(/^description\s*:\s*/, '')];
  for (let j = start + 1; j < lines.length; j++) {
    const line = lines[j];
    if (line.trim() === '') break;   // blank line ends the scalar
    if (/^\s/.test(line)) collected.push(line.trim());   // indented continuation (folded)
    else break;                      // next top-level key
  }

  let value = collected.join(' ').replace(/\s+/g, ' ').trim();
  if (value.length >= 2) {
    const q = value[0];
    if ((q === "'" || q === '"') && value.endsWith(q)) {
      value = value.slice(1, -1);
      value = q === "'" ? value.replace(/''/g, "'") : value.replace(/\\"/g, '"');
      value = value.trim();
    }
  }
  return value || undefined;
}

/**
 * Enumerates the Hermes profiles hosted on this node so corald can publish them as
 * `hermes-profile` directory entries (discoverable in the graph, addressable as
 * `<machine>/hermes/<profile>`). Mirrors `hermes profile list`: the `default` profile is
 * the home root itself; named profiles are the immediate subdirectories of `<home>/profiles`.
 */
export class HermesProfiles {
  constructor(private home: string) {}

  rescan(): DirEntry[] {
    const entries: DirEntry[] = [
      { name: 'default', path: this.home, description: this.readDescription(this.home) },
    ];

    const profilesRoot = join(this.home, 'profiles');
    let items: Dirent[];
    try {
      items = readdirSync(profilesRoot, { withFileTypes: true });
    } catch {
      return entries;   // no profiles dir yet → just default
    }

    const named = items
      .filter(item => item.isDirectory() && !item.name.startsWith('.'))   // skip .deleted tombstones
      .map(item => item.name)
      .sort();
    for (const name of named) {
      const dir = join(profilesRoot, name);
      entries.push({ name, path: dir, description: this.readDescription(dir) });
    }
    return entries;
  }

  private readDescription(profileDir: string): string | undefined {
    const path = join(profileDir, 'profile.yaml');
    if (!existsSync(path)) return undefined;
    try {
      return extractYamlDescription(readFileSync(path, 'utf8'));
    } catch {
      return undefined;
    }
  }
}
