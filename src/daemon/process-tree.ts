import { execFile } from 'node:child_process';
import { promisify } from 'node:util';

const execFileAsync = promisify(execFile);

/** A pid plus the time just before corald started it. The OS reuses pids, so a pid alone names no process. */
export interface ProcessIdentity {
  pid: number;
  startedAt: number;
}

export interface ProcessInfo extends ProcessIdentity {
  ppid: number;
}

// How long after `startedAt` the OS may have created the process; `ps` also reports whole seconds.
const START_TOLERANCE_MS = 3_000;
// `ps` rounds down to seconds, so a child can look up to a second older than its parent.
const ROUNDING_MS = process.platform === 'win32' ? 0 : 1_000;

function parseProcesses(text: string, startedAt: (value: number) => number): ProcessInfo[] {
  const out: ProcessInfo[] = [];
  for (const line of text.split('\n')) {
    const [pid, ppid, started] = line.trim().split(/\s+/).map(Number);
    if (Number.isInteger(pid) && Number.isInteger(ppid) && Number.isFinite(started)) {
      out.push({ pid, ppid, startedAt: startedAt(started) });
    }
  }
  return out;
}

export async function listProcesses(timeoutMs: number): Promise<ProcessInfo[]> {
  const options = { windowsHide: true, timeout: timeoutMs, maxBuffer: 10 * 1024 * 1024 };
  if (process.platform === 'win32') {
    const script = 'Get-CimInstance Win32_Process -Property ProcessId,ParentProcessId,CreationDate | Where-Object CreationDate | '
      + "ForEach-Object { '{0} {1} {2}' -f $_.ProcessId, $_.ParentProcessId, ([DateTimeOffset]$_.CreationDate).ToUnixTimeMilliseconds() }";
    const { stdout } = await execFileAsync('powershell.exe', ['-NoProfile', '-NonInteractive', '-Command', script], options);
    return parseProcesses(stdout, value => value);
  }
  const now = Date.now();
  const { stdout } = await execFileAsync('ps', ['-A', '-o', 'pid=,ppid=,etimes='], options);
  return parseProcesses(stdout, seconds => now - seconds * 1000);
}

/** Whether the process `root` names is in the list, and not another one that has its pid now. */
export function isRunning(root: ProcessIdentity, processes: ProcessInfo[]): boolean {
  const found = processes.find(info => info.pid === root.pid);
  return !!found && Math.abs(found.startedAt - root.startedAt) <= START_TOLERANCE_MS;
}

/**
 * The pids of everything `root` started, directly or not, up to `until` (when `root` ended).
 * Windows keeps the parent pid of a process whose parent exited, and that pid may since belong to
 * another process. So a process counts as a child only if it started while its parent ran. Without
 * that check, a persona that got the pid of an earlier corald would own the runs corald spawned.
 */
export function descendants(root: ProcessIdentity, processes: ProcessInfo[], until = Infinity): number[] {
  const tree: ProcessIdentity[] = [root];
  const seen = new Set([root.pid]);
  for (const parent of tree) {
    for (const info of processes) {
      if (info.ppid !== parent.pid || seen.has(info.pid)) continue;
      if (info.startedAt + ROUNDING_MS < parent.startedAt || info.startedAt > until) continue;
      seen.add(info.pid);
      tree.push(info);
    }
  }
  return tree.slice(1).map(info => info.pid);
}

function kill(pid: number): void {
  try {
    process.kill(pid, 'SIGKILL');
  } catch (error) {
    // ESRCH: it ended on its own meanwhile.
    if ((error as NodeJS.ErrnoException).code !== 'ESRCH') console.error(`cannot end process ${pid}:`, error);
  }
}

/**
 * Ends a child that the caller has not seen exit, with everything it started. The child itself
 * always ends; rejects if its descendants could not be listed within `timeoutMs`.
 */
export async function endChildTree(child: ProcessIdentity, timeoutMs: number): Promise<void> {
  if (process.platform === 'win32') {
    // At once: listing takes a PowerShell start, which on a loaded machine outlasts a stopping
    // corald. The parent pids survive the kill.
    kill(child.pid);
    const until = Date.now();
    for (const pid of descendants(child, await listProcesses(timeoutMs), until)) kill(pid);
    return;
  }
  // POSIX gives orphans a new parent, so the list comes first.
  let pids: number[] = [];
  try {
    pids = descendants(child, await listProcesses(timeoutMs));
  } finally {
    kill(child.pid);
    for (const pid of pids) kill(pid);
  }
}

/** Ends a process an earlier corald started, with everything it started, if it still runs. */
export async function endLeftoverTree(root: ProcessIdentity, timeoutMs: number): Promise<boolean> {
  const processes = await listProcesses(timeoutMs);
  if (!isRunning(root, processes)) return false;
  for (const pid of [root.pid, ...descendants(root, processes)]) kill(pid);
  return true;
}
