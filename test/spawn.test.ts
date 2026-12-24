import { describe, it, expect, vi } from 'vitest';
import { mkdtemp, readFile, rm, writeFile } from 'node:fs/promises';
import { spawn } from 'node:child_process';
import { tmpdir } from 'node:os';
import { fileURLToPath } from 'node:url';
import { join } from 'node:path';
import { execRunner, independentLauncher, launchOmpSession, PERSONA_OMP_CONFIG, spawnOmpPersona } from '../src/daemon/spawn.js';


describe('spawnOmpPersona', () => {
  it('runs omp -p with --model, --no-session, --approval-mode yolo in the project dir; returns trimmed stdout', async () => {
    const calls: any[] = [];
    const fake = async (cmd: string, args: string[], opts: any) => {
      calls.push({ cmd, args, opts });
      // omp prints the answer on stdout; "Working..." goes to stderr.
      return { stdout: '  omp answer\n', stderr: 'Working...', code: 0 };
    };
    const out = await spawnOmpPersona(
      'what is 2+2?', { machine: 'desktop', harness: 'omp', session: 'abc' },
      'C:\\proj', 5000, ['C:\\omp\\omp.exe'], 'avemujica/gpt-5.6-terra', fake,
    );
    expect(out).toBe('omp answer');
    expect(calls[0].cmd).toBe('C:\\omp\\omp.exe');
    expect(calls[0].args[0]).toBe('-p');
    expect(calls[0].args).toContain('--model');
    expect(calls[0].args).toContain('avemujica/gpt-5.6-terra');
    expect(calls[0].args).toContain('--no-session');
    expect(calls[0].args).toContain('--approval-mode');
    expect(calls[0].args).toContain('yolo');
    // Lean startup so `-p` doesn't hang on LSP/skills/rules/extension discovery in a big project.
    expect(calls[0].args).toContain('--no-lsp');
    expect(calls[0].args).toContain('--no-skills');
    expect(calls[0].args).toContain('--no-rules');
    expect(calls[0].args).toContain('--no-extensions');
    // Single-shot: the overlay turns off omp 19.3's print-mode wait for background jobs.
    expect(calls[0].args[calls[0].args.indexOf('--config') + 1]).toBe(PERSONA_OMP_CONFIG);
    expect(await readFile(PERSONA_OMP_CONFIG, 'utf8')).toMatch(/^async:\r?\n {2}printWake: false\r?$/m);
    // The prompt goes in on stdin, so omp parses none of it and no command-line limit applies.
    expect(calls[0].opts.input).toContain('what is 2+2?');
    expect(calls[0].args.join(' ')).not.toContain('what is 2+2?');
    expect(calls[0].opts.cwd).toBe('C:\\proj');
  });
  it('throws on nonzero exit with a detail snippet', async () => {
    const fake = async () => ({ stdout: '', stderr: 'model not found', code: 1 });
    await expect(spawnOmpPersona('q', { machine: 'm', harness: 'omp', session: 's' }, 'C:\\p', 5000, ['omp'], 'm', fake))
      .rejects.toThrow(/omp exit 1.*model not found/);
  });

  // `node -` runs the script it reads from stdin, as `omp -p` runs the prompt.
  it('carries a request far over the Windows command-line limit', async () => {
    const body = 'x'.repeat(200_000);
    const started: number[] = [];
    const { stdout, code } = await execRunner(process.execPath, ['-e', 'process.stdout.write(String(require("node:fs").readFileSync(0, "utf8").length))'],
      { cwd: tmpdir(), timeoutMs: 60_000, input: body, onStart: ({ pid }) => started.push(pid) });
    expect({ stdout, code }).toEqual({ stdout: '200000', code: 0 });
    expect(started).toEqual([expect.any(Number)]);
  });

  it('says why the process could not start', async () => {
    await expect(spawnOmpPersona('q', { machine: 'm', harness: 'omp', session: 's' }, tmpdir(), 5000, [join(tmpdir(), 'no-such-omp.exe')], undefined))
      .rejects.toThrow(/omp exit ENOENT: spawn .*no-such-omp\.exe ENOENT/);
  });
});

const SESSION = '01234567-89ab-4def-8123-456789abcdef';
const running = { exited: new Promise<undefined>(() => {}) };

describe('launchOmpSession', () => {
  it('launches a persistent, hook-enabled OMP session for coral_spawn', async () => {
    const calls: Array<{ cmd: string; args: string[]; opts: { cwd: string; logPath: string; input: string } }> = [];
    const pid = await launchOmpSession(
      SESSION,
      'coordinate with the live session',
      'C:\\proj',
      ['C:\\omp\\omp.exe'],
      'provider/model:low',
      'C:\\logs\\wake.log',
      async () => 4242,
      async (cmd, args, opts) => { calls.push({ cmd, args, opts }); return running; },
    );

    expect(pid).toBe(4242);
    // The run starts under the id of its bus address, the id its hook registers.
    expect(calls[0].args[calls[0].args.indexOf('--session-id') + 1]).toBe(SESSION);
    expect(calls[0].cmd).toBe('C:\\omp\\omp.exe');
    expect(calls[0].args).toContain('-p');
    expect(calls[0].args).toContain('--model');
    expect(calls[0].args).toContain('provider/model:low');
    // A spawned run waits for its own background jobs instead of cancelling them at turn end.
    expect(calls[0].args).toContain('--wait-async');
    expect(calls[0].args).not.toContain('--no-session');
    expect(calls[0].args).not.toContain('--no-extensions');
    expect(calls[0].opts).toEqual({ cwd: 'C:\\proj', logPath: 'C:\\logs\\wake.log', input: 'coordinate with the live session' });
  });

  it('omits --model when no override is configured, so omp uses its default role', async () => {
    let args: string[] = [];
    await launchOmpSession(SESSION, 'task', 'C:\\proj', ['omp'], undefined, 'C:\\l.log', async () => 1,
      async (_cmd, a) => { args = a; return running; });
    expect(args).not.toContain('--model');
    expect(args[0]).toBe('-p');
  });

  // As an argument omp would take these as a flag, a file and a slash command.
  it.each(['- fix the parser', '@nobody look at this', '/retry the failed build'])('passes %j unchanged on stdin, never as an argument', async prompt => {
    let seen: { args: string[]; input: string } | undefined;
    await launchOmpSession(SESSION, prompt, 'C:\\proj', ['omp'], 'm', 'C:\\l.log', async () => 1,
      async (_cmd, args, { input }) => { seen = { args, input }; return running; });
    expect(seen?.input).toBe(prompt);
    expect(seen?.args).not.toContain(prompt);
  });
});

describe('independentLauncher', () => {
  const never = () => new Promise<undefined>(() => {});
  async function withLog(run: (dir: string, logPath: string) => Promise<void>): Promise<void> {
    const dir = await mkdtemp(join(tmpdir(), 'coral launch & '));
    try {
      await run(dir, join(dir, 'wake.log'));
    } finally {
      await rm(dir, { recursive: true, force: true, maxRetries: 10, retryDelay: 200 });
    }
  }
  async function script(dir: string, body: string): Promise<string> {
    const path = join(dir, 'fake omp.cjs');
    await writeFile(path, body);
    return path;
  }

  it('gives the run its prompt and working directory, and sends its output to the log file', () => withLog(async (dir, logPath) => {
    const fake = await script(dir, 'console.log("run output", process.cwd(), require("node:fs").readFileSync(0, "utf8"), process.argv.slice(2).join("|"));');
    const { exited } = await independentLauncher(process.execPath, [fake, 'a b', '--x'], { cwd: dir, logPath, input: 'the prompt' });
    expect(await exited).toBeUndefined();
    expect(await readFile(logPath, 'utf8')).toContain(`run output ${dir} the prompt a b|--x`);
  }), 60_000);

  it('answers the pid of a run that joined, and none for one that has not yet', () => withLog(async (dir, logPath) => {
    const fake = await script(dir, 'setTimeout(() => {}, 1500);');
    const launch = (joined: () => Promise<number | undefined>, log = logPath) =>
      launchOmpSession(SESSION, 'x', dir, [process.execPath, fake], undefined, log, joined, independentLauncher, 300);
    const quiet = await launch(never);
    if (process.platform === 'win32') {
      expect(quiet).toBeUndefined();
      expect(await launch(async () => 77, `${logPath}2`)).toBe(77);
    } else {
      expect(quiet).toBeGreaterThan(0);
    }
    await new Promise(resolve => setTimeout(resolve, 2_500)); // the runs hold the directory
  }), 60_000);

  it('rejects with the logged reason when the run fails right after its start', () => withLog(async (dir, logPath) => {
    const fake = await script(dir, 'console.error("Error: unknown flag: - fix"); process.exit(2);');
    const failed = launchOmpSession(SESSION, 'x', dir, [process.execPath, fake], undefined, logPath, never, independentLauncher, 60_000);
    await expect(failed).rejects.toThrow(/\(code 2\): Error: unknown flag: - fix \(log .*wake\.log\)/);
  }), 90_000);

  it('rejects when the executable cannot start', () => withLog(async (dir, logPath) => {
    await expect(launchOmpSession(SESSION, 'x', dir, [join(dir, 'missing-omp.exe')], undefined, logPath, never, independentLauncher, 60_000))
      .rejects.toThrow(/missing-omp\.exe/);
  }), 90_000);

  // The process that launches ends as corald does when it is killed. The run must live on and, on
  // Windows, have a console of its own: without one, its console children open windows.
  it('starts a run that outlives its launcher and has a hidden console', () => withLog(async (dir, logPath) => {
    const state = join(dir, 'state.json');
    const fake = await script(dir, `
      const probe = "Add-Type -Name W -Namespace N -MemberDefinition '[DllImport(\\"kernel32.dll\\")] public static extern uint GetConsoleProcessList(uint[] l, uint n);'; $l = New-Object uint32[] 64; [void][N.W]::GetConsoleProcessList($l, 64); $l -join ' '";
      // The processes that share the console a console child gets: this one is among them only if it has a console.
      const sharing = process.platform !== 'win32' ? '' : String(require('node:child_process')
        .spawnSync('powershell.exe', ['-NoProfile', '-NonInteractive', '-Command', probe], { stdio: ['ignore', 'pipe', 'ignore'] }).stdout);
      require('node:fs').writeFileSync(${JSON.stringify(state)}, JSON.stringify({ pid: process.pid, console: sharing.split(' ').map(Number).includes(process.pid) }));
      setTimeout(() => {}, 60000);`);
    const { build } = await import('esbuild');
    const launcherFile = join(dir, 'launcher.mjs');
    await build({ entryPoints: [fileURLToPath(new URL('../src/daemon/spawn.ts', import.meta.url))], bundle: true, platform: 'node', format: 'esm', outfile: join(dir, 'spawn.mjs') });
    await writeFile(launcherFile, `
      import { independentLauncher } from './spawn.mjs';
      await independentLauncher(process.execPath, [${JSON.stringify(fake)}], { cwd: ${JSON.stringify(dir)}, logPath: ${JSON.stringify(logPath)}, input: 'x' });
      setTimeout(() => {}, 60000);`);
    const launcher = spawn(process.execPath, [launcherFile], { stdio: ['ignore', 'ignore', 'pipe'], windowsHide: true });
    let errors = '';
    launcher.stderr.on('data', chunk => { errors += chunk; });
    let run: { pid: number; console: boolean } | undefined;
    try {
      run = await vi.waitFor(async () => {
        expect(errors).toBe('');
        return JSON.parse(await readFile(state, 'utf8')) as { pid: number; console: boolean };
      }, { timeout: 60_000, interval: 100 });
      const ended = new Promise(resolve => launcher.once('exit', resolve));
      launcher.kill('SIGKILL');
      await ended;
      await new Promise(resolve => setTimeout(resolve, 1_000));
      expect(() => process.kill(run!.pid, 0)).not.toThrow();
      if (process.platform === 'win32') expect(run.console).toBe(true);
    } finally {
      launcher.kill('SIGKILL');
      if (run) process.kill(run.pid, 'SIGKILL');
    }
  }), 120_000);
});
