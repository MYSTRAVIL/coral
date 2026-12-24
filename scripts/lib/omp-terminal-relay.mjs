// Runs one interactive omp session in a pseudo terminal, the way a user's terminal does.
// The test harness connects over loopback TCP: pty output goes to the socket, socket bytes are
// typed into omp. When this relay runs inside a visible terminal (Windows Terminal), it also
// mirrors the screen there and forwards local keystrokes, so a person can watch or step in.
import { createConnection } from 'node:net';
import { readFileSync } from 'node:fs';
import { createRequire } from 'node:module';

const require = createRequire(import.meta.url);
const pty = require('node-pty');

const config = JSON.parse(readFileSync(process.argv[2], 'utf8'));
const tty = process.stdout.isTTY === true;
const term = pty.spawn(config.command, config.args, {
  name: 'xterm-256color',
  cols: tty ? process.stdout.columns : 120,
  rows: tty ? process.stdout.rows : 40,
  cwd: config.cwd,
  env: { ...process.env, ...config.env },
});

const socket = createConnection({ host: '127.0.0.1', port: config.port });
socket.setNoDelay(true);
term.onData(data => {
  socket.write(data);
  if (tty) process.stdout.write(data);
});
socket.on('data', data => term.write(data.toString('utf8')));
// The harness closing the socket ends the session the way closing a terminal tab does.
socket.on('close', () => term.kill());
socket.on('error', () => term.kill());

if (tty) {
  process.stdin.setRawMode?.(true);
  process.stdin.on('data', data => term.write(data.toString('utf8')));
  process.stdout.on('resize', () => term.resize(process.stdout.columns, process.stdout.rows));
}

term.onExit(() => {
  socket.end();
  // Exit 0 so Windows Terminal closes the tab instead of holding it open on an error code.
  setTimeout(() => process.exit(0), 100);
});
