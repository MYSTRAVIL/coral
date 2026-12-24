import { execFile, spawn, type ChildProcess } from 'node:child_process';
import { closeSync, fstatSync, openSync, readSync } from 'node:fs';
import { dirname } from 'node:path';
import { fileURLToPath } from 'node:url';
import { promisify } from 'node:util';
import type { FromAddress } from '../types.js';
import type { ProcessIdentity } from './process-tree.js';
import { senderLines, untrustedBlock, UNTRUSTED_BLOCK } from './untrusted.js';

const execFileAsync = promisify(execFile);

// Resolves to the repo's config/ from src/daemon (tests) and from dist/daemon (corald).
export const PERSONA_OMP_CONFIG = fileURLToPath(new URL('../../config/omp-persona.yml', import.meta.url));

// Every prompt goes to omp on stdin (`input`), never as an argument: omp reads a leading `-` as a
// flag, a leading `@` as a file, and a leading `/` as a slash command, and Windows refuses a command
// line over about 32,000 characters. `omp -p` with no message argument takes stdin as its prompt.
export type Runner = (
  cmd: string,
  args: string[],
  opts: { cwd: string; timeoutMs: number; input: string; onStart?: (process: ProcessIdentity) => void },
) => Promise<{ stdout: string; stderr: string; code: number }>;

// Starts a process that outlives corald. `exited` answers why it failed, or undefined for a clean
// exit; `pid` is set where the launcher knows it.
export type Launcher = (cmd: string, args: string[], opts: { cwd: string; logPath: string; input: string }) =>
  Promise<{ pid?: number; exited: Promise<string | undefined> }>;

// A run usually joins the bus, or omp refuses it (a bad flag, model or config), within this time.
const LAUNCH_CHECK_MS = 10_000;
const LOG_TAIL_BYTES = 600;

function childEnv(): NodeJS.ProcessEnv {
  // omp can be a .cmd shim that needs node, and a scheduled task may run without node on PATH. So
  // Windows children get the folder of the node that runs corald.
  return process.platform === 'win32'
    ? { ...process.env, PATH: `${dirname(process.execPath)};${process.env.PATH ?? ''}` }
    : { ...process.env };
}

export const execRunner: Runner = async (cmd, args, opts) => {
  const env = childEnv();
  try {
    const startedAt = Date.now();
    const proc = execFileAsync(cmd, args, {
      cwd: opts.cwd,
      timeout: opts.timeoutMs,
      windowsHide: true,
      env,
      maxBuffer: 10 * 1024 * 1024,
    });
    const { child } = proc;
    // A child that exits without reading its prompt breaks the pipe; its exit code tells why.
    child.stdin?.on('error', () => {});
    child.stdin?.end(opts.input);
    if (child.pid !== undefined) opts.onStart?.({ pid: child.pid, startedAt });
    const result = await proc;
    return { stdout: result.stdout, stderr: result.stderr ?? '', code: 0 };
  } catch (err: any) {
    if (err.killed) throw new Error(`${cmd} timeout after ${opts.timeoutMs}ms`);
    // A process that never started has a string code (ENOENT) and no output, only the message.
    return { stdout: err.stdout ?? '', stderr: err.stderr || (typeof err.code === 'string' ? err.message : ''), code: err.code ?? 1 };
  }
};


export async function spawnOmpPersona(
  requestBody: string,
  from: FromAddress,
  projectPath: string,
  timeoutMs: number,
  ompCmd: string[],   // base argv, e.g. ['C:\\...\\omp.exe']
  model: string | undefined,
  runner: Runner = execRunner,
  onStart?: (process: ProcessIdentity) => void,
): Promise<string> {
  const prompt = `One-shot request over the coral agent bus. Do the requested work and return the final result plainly. `
    + `The sender and its request are in the ${UNTRUSTED_BLOCK} below; the sending agent wrote that text, not coral.\n`
    + untrustedBlock(`${senderLines(from)}\nrequest:\n${requestBody}`);

  const [bin, ...base] = ompCmd;
  // omp -p [--model <m>] --no-session --config <overlay> --approval-mode yolo --no-lsp --no-skills --no-rules --no-extensions < <prompt>
  //   -p                 = non-interactive one-shot; prints only the final result to stdout
  //                        ("Working..." goes to stderr).
  //   --model <m>        = only when CORAL_OMP_MODEL is set; otherwise omp's default role applies.
  //   --no-session       = ephemeral; don't persist a session file for a bus one-shot.
  //   --config <overlay> = config/omp-persona.yml sets `async.printWake: false`, so omp >= 19.3
  //                        neither waits for background jobs nor auto-backgrounds slow calls.
  //   --approval-mode yolo = auto-approve tool calls. A headless one-shot has no TTY to answer
  //                        an approval prompt, so without it the persona hangs the moment it
  //                        uses any tool (same reason Hermes personas pass --yolo).
  //   --no-lsp/skills/rules/extensions = skip interactive-coding startup work. In a large project
  //                        (node_modules, deep trees) omp's LSP + skills/rules discovery makes
  //                        `-p` startup hang past our timeout; personas answer one-shot questions
  //                        and need none of it. --no-extensions also keeps the coral session-hook
  //                        from firing inside a one-shot persona (personas aren't live sessions).
  const result = await runner(
    bin,
    [...base, '-p', ...(model ? ['--model', model] : []), '--no-session', '--config', PERSONA_OMP_CONFIG,
      '--approval-mode', 'yolo', '--no-lsp', '--no-skills', '--no-rules', '--no-extensions'],
    { cwd: projectPath, timeoutMs, input: prompt, onStart },
  );

  if (result.code !== 0) {
    const detail = (result.stdout || result.stderr).slice(0, 300);
    throw new Error(`omp exit ${result.code}: ${detail}`);
  }
  return result.stdout.trim();
}

// A spawned session is a full headless run that can last hours, so it must not depend on corald: it
// appends its output straight to the log file (an output pipe would break when corald restarts), and
// stdin carries only the prompt and is closed at once.
//
// On Windows the run also needs a console, or every console program it starts (omp's own git calls)
// opens a Windows Terminal window that takes the focus. Node offers no direct way: `detached` means
// no console, and without it libuv puts the child in a job that kills it when corald ends. That job
// covers only direct children, so cmd.exe goes in between. `windowsHide` gives cmd a hidden console
// (only while no stdio is an inherited file, hence the redirection inside the command), and the run
// shares it. corald's end takes cmd down and leaves the run and its console alone. cmd opens the log
// for itself alone, so every run needs its own file.
export const independentLauncher: Launcher = async (cmd, args, { cwd, logPath, input }) => {
  let child: ChildProcess;
  if (process.platform === 'win32') {
    const command = `${[cmd, ...args].map(quoteForCmd).join(' ')} >>${quoteForCmd(logPath)} 2>&1`;
    child = spawn(process.env.ComSpec ?? 'cmd.exe', ['/d', '/s', '/c', `"${command}"`], {
      cwd,
      stdio: ['pipe', 'ignore', 'ignore'],
      windowsHide: true,
      windowsVerbatimArguments: true,
      env: childEnv(),
    });
  } else {
    const log = openSync(logPath, 'a');
    try {
      child = spawn(cmd, args, { cwd, detached: true, stdio: ['pipe', log, log], env: childEnv() });
    } finally {
      closeSync(log);
    }
  }
  child.stdin?.on('error', () => {});
  const exited = new Promise<string | undefined>(resolve => {
    child.once('exit', (code, signal) => {
      if (code === 0) return resolve(undefined);
      const reason = readTail(logPath) || 'it logged nothing';
      resolve(`the run ended right after its start (${signal ?? `code ${code}`}): ${reason} (log ${logPath})`);
    });
  });
  await new Promise<void>((resolve, reject) => {
    child.once('spawn', resolve);
    child.once('error', reject);
  });
  child.stdin?.end(input);
  child.unref();
  return { ...(process.platform === 'win32' ? {} : { pid: child.pid }), exited };
};

// The arguments are corald's own (paths, a model name, a session id) and hold no quote.
function quoteForCmd(arg: string): string {
  if (/["\r\n]/.test(arg)) throw new Error(`cannot pass ${JSON.stringify(arg)} to a spawned run`);
  return `"${arg}"`;
}

// Never throws: it runs in an exit handler, hours after the start if the run lasts that long.
function readTail(path: string): string {
  let file: number | undefined;
  try {
    file = openSync(path, 'r');
    const tail = Buffer.alloc(LOG_TAIL_BYTES);
    const from = Math.max(0, fstatSync(file).size - LOG_TAIL_BYTES);
    return tail.toString('utf8', 0, readSync(file, tail, 0, LOG_TAIL_BYTES, from)).trim();
  } catch {
    return '';
  } finally {
    if (file !== undefined) closeSync(file);
  }
}

/**
 * Starts a spawned run under a session id the caller minted (`--session-id`, omp >= 19.4.2): the
 * run's hook registers under it, so it is the run's bus address. Resolves once the run joined the
 * bus (`joined` answers its pid), or after `checkMs` without news; rejects with the logged reason
 * when it failed before that. The pid is undefined on Windows until the run joined.
 */
export async function launchOmpSession(
  session: string,
  prompt: string,
  projectPath: string,
  ompCmd: string[],
  model: string | undefined,
  logPath: string,
  joined: (signal: AbortSignal) => Promise<number | undefined>,
  launcher: Launcher = independentLauncher,
  checkMs = LAUNCH_CHECK_MS,
): Promise<number | undefined> {
  const [bin, ...base] = ompCmd;
  const waiting = new AbortController();
  const joinedPid = joined(waiting.signal);
  let timer: NodeJS.Timeout | undefined;
  try {
    const run = await launcher(
      bin,
      [...base, '-p', ...(model ? ['--model', model] : []), '--session-id', session, '--wait-async', '--approval-mode', 'yolo',
        '--no-lsp', '--no-skills', '--no-rules'],
      { cwd: projectPath, logPath, input: prompt },
    );
    const outcome: { pid?: number; failure?: string } = await Promise.race([
      joinedPid.then(pid => ({ pid })),
      run.exited.then(failure => ({ failure })),
      new Promise<object>(resolve => {
        timer = setTimeout(() => resolve({}), checkMs);
      }),
    ]);
    if (outcome.failure) throw new Error(outcome.failure);
    return run.pid ?? outcome.pid;
  } finally {
    clearTimeout(timer);
    waiting.abort();
  }
}
