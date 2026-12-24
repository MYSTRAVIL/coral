// Drives interactive omp sessions through a real pseudo terminal for release tests.
// Each session runs in scripts/lib/omp-terminal-relay.mjs. With `visible`, the relay runs inside
// a new Windows Terminal window so the session can be watched; otherwise it runs hidden.
import { spawn } from 'node:child_process';
import { createServer } from 'node:net';
import { writeFileSync } from 'node:fs';
import { dirname, join } from 'node:path';
import { fileURLToPath } from 'node:url';

const relayPath = join(dirname(fileURLToPath(import.meta.url)), 'omp-terminal-relay.mjs');
// Enough screen history for failure diagnostics; the title is tracked separately.
const OUTPUT_LIMIT = 256 * 1024;
// omp sets the terminal title with OSC 0: `π > <title>` when idle, `π <spinner> <title>` when busy.
const OSC_TITLE = /\x1b\]0;([^\x07\x1b]*)(?:\x07|\x1b\\)/g;
const OSC_START = '\x1b]';

export function stripAnsi(text) {
  return text
    .replace(/\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)/g, '')
    .replace(/\x1b\[[0-?]*[ -/]*[@-~]/g, '')
    .replace(/\x1b[@-_]/g, '');
}

export async function openOmpTerminal({ name, command, args, cwd, env, visible, tempRoot }) {
  const server = createServer();
  await new Promise(resolveListen => server.listen(0, '127.0.0.1', resolveListen));
  const configPath = join(tempRoot, `${name}-terminal.json`);
  writeFileSync(configPath, JSON.stringify({ command, args, cwd, env, port: server.address().port }));

  const relay = visible && process.platform === 'win32'
    ? spawn('wt.exe', ['-w', 'new', '-d', cwd, process.execPath, relayPath, configPath], { stdio: 'ignore', detached: true })
    : spawn(process.execPath, [relayPath, configPath], { cwd, stdio: 'ignore', windowsHide: true });
  relay.once('error', () => { /* the connect wait below reports the failure */ });

  const socket = await new Promise((resolveSocket, rejectSocket) => {
    const timer = setTimeout(() => rejectSocket(new Error(`${name} terminal relay did not connect`)), 30_000);
    server.once('connection', connection => {
      clearTimeout(timer);
      resolveSocket(connection);
    });
  });
  server.close();

  let output = '';
  let title;
  // An OSC sequence can split across chunks; keep its unterminated start for the next chunk.
  let pending = '';
  let closed = false;
  socket.setEncoding('utf8');
  socket.on('data', chunk => {
    output += chunk;
    if (output.length > OUTPUT_LIMIT) output = output.slice(-OUTPUT_LIMIT);
    const text = pending + chunk;
    let end = 0;
    for (const match of text.matchAll(OSC_TITLE)) {
      title = match[1];
      end = match.index + match[0].length;
    }
    const start = text.indexOf(OSC_START, end);
    pending = start >= 0 ? text.slice(start, start + 4096) : '';
  });
  socket.on('close', () => { closed = true; });
  socket.on('error', () => { closed = true; });

  return {
    name,
    get closed() { return closed; },
    screenText: () => stripAnsi(output),
    terminalTitle: () => title,
    // Types text and presses Enter as separate writes, so the TUI sees a keystroke, not a paste.
    async type(text) {
      socket.write(text);
      await new Promise(resolveDelay => setTimeout(resolveDelay, 500));
      socket.write('\r');
    },
    // Sends raw keys (an escape sequence, a lone Enter) and gives the TUI a moment to act on them.
    async press(keys) {
      socket.write(keys);
      await new Promise(resolveDelay => setTimeout(resolveDelay, 500));
    },
    close() {
      if (!closed) socket.destroy();
    },
  };
}

// The session title as the terminal shows it, or undefined while omp shows none.
export function titleFromTerminal(terminalTitle) {
  const match = terminalTitle?.match(/^π (\S) (.+)$/u);
  return match ? { idle: match[1] === '>', title: match[2] } : undefined;
}
