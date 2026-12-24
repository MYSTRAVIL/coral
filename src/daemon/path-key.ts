import { posix, win32 } from 'node:path';

// The comparison key for a folder path: resolved (`..` collapsed, and on Windows forward slashes
// turned into backslashes), with trailing separators dropped, and lowercased on Windows, whose
// filesystem ignores case. A VS Code terminal reports `c:\...` and Windows Terminal `C:\...` for
// the same folder, so two paths name the same folder when their keys are equal. Use the key only to
// compare; stored and displayed paths keep the spelling they arrived with.
export function pathKey(p: string, platform: NodeJS.Platform = process.platform): string {
  const win = platform === 'win32';
  const r = (win ? win32 : posix).resolve(p).replace(/[\\/]+$/, '');
  return win ? r.toLowerCase() : r;
}
