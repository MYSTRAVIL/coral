import { spawn } from 'node:child_process';
import { describe, expect, it, vi } from 'vitest';
import { descendants, endChildTree, endLeftoverTree, isRunning } from '../src/daemon/process-tree.js';

const at = (pid: number, ppid: number, startedAt: number) => ({ pid, ppid, startedAt });
const root = { pid: 10, startedAt: 100_000 };

describe('process trees', () => {
  it('knows a process from another one that has its pid now', () => {
    expect(isRunning(root, [at(10, 1, 100_400)])).toBe(true);
    expect(isRunning(root, [at(10, 1, 900_000)])).toBe(false);
    expect(isRunning(root, [at(20, 10, 110_000)])).toBe(false);
  });

  it('lists all descendants, whatever their order', () => {
    expect(descendants(root, [at(30, 20, 120_000), at(20, 10, 110_000), at(10, 1, 100_000), at(40, 1, 100_000)])).toEqual([20, 30]);
  });

  // Windows keeps a dead parent's pid. A run that coral_spawn started under an earlier corald is
  // not the child of a persona that got that corald's pid later, nor the other way round.
  it('leaves out what started before its supposed parent or after that parent ended', () => {
    const processes = [at(20, 10, 40_000), at(21, 20, 105_000), at(22, 10, 101_000), at(23, 10, 300_000)];
    expect(descendants(root, processes, 200_000)).toEqual([22]);
  });

  function startTree() {
    const script = "const c = require('node:child_process').spawn(process.execPath, ['-e', 'setTimeout(() => {}, 60000)'], { stdio: 'ignore', windowsHide: true });"
      + 'console.log(c.pid); setTimeout(() => {}, 60000);';
    const startedAt = Date.now();
    const child = spawn(process.execPath, ['-e', script], { stdio: ['ignore', 'pipe', 'inherit'], windowsHide: true });
    const grandchild = new Promise<number>(resolve => child.stdout.once('data', data => resolve(Number(String(data)))));
    return { process: { pid: child.pid!, startedAt }, grandchild };
  }
  const alive = (pid: number): boolean => {
    try { process.kill(pid, 0); return true; } catch { return false; }
  };
  const gone = (pids: number[]) => vi.waitFor(() => expect(pids.filter(alive)).toEqual([]), { timeout: 5_000, interval: 50 });

  it('ends a real child with its own child', async () => {
    const tree = startTree();
    const grandchild = await tree.grandchild;
    await endChildTree(tree.process, 60_000);
    await gone([tree.process.pid, grandchild]);
  }, 90_000);

  it('ends a leftover tree only when the pid is still the same process', async () => {
    const tree = startTree();
    const grandchild = await tree.grandchild;
    expect(await endLeftoverTree({ pid: tree.process.pid, startedAt: tree.process.startedAt - 3_600_000 }, 60_000)).toBe(false);
    expect([tree.process.pid, grandchild].filter(alive)).toHaveLength(2);
    expect(await endLeftoverTree(tree.process, 60_000)).toBe(true);
    await gone([tree.process.pid, grandchild]);
  }, 180_000);
});
