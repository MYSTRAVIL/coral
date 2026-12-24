import { createServer, IncomingMessage, ServerResponse } from 'node:http';
import type { FromAddress, Harness, RequestEnvelope, ToAddress } from '../types.js';
import { z } from 'zod';

export interface RouteBody {
  [key: string]: unknown;
  harness: Harness;
  session: string;
  project?: string;
  cwd?: string;
  pid?: number;
  ppid?: number;
  title?: string;
  activity: string;
  from?: Partial<Pick<FromAddress, 'harness' | 'session' | 'project'>>;
  to: string | ToAddress;
  body: string;
  prompt: string;
  mode?: RequestEnvelope['mode'];
  instances: unknown;
  ids: string[];
  requestId: string;
  timeoutMs?: unknown;
  async?: unknown;
}

export type Route = (body: RouteBody, req: IncomingMessage) => Promise<unknown> | unknown;
export type StreamRoute = (req: IncomingMessage, res: ServerResponse) => Promise<void> | void;

const RouteBodySchema = z.record(z.string(), z.unknown());

// A JSON request body is a few KB; this only stops a runaway or hostile sender.
export const MAX_BODY_BYTES = 1024 * 1024;

class BodyTooLarge extends Error {}

// Node discards the unread rest of the request body once the response is sent, so the client sees
// the status instead of a connection reset.
function reject(res: ServerResponse, statusCode: number, error: string): void {
  res.writeHead(statusCode, { 'content-type': 'application/json' }).end(JSON.stringify({ error }));
}

// corald is a localhost API for local clients, none of which is a browser. A cross-origin browser
// request always carries Origin, and a DNS-rebinding page carries a foreign Host.
function rejectForeignRequest(req: IncomingMessage, res: ServerResponse): boolean {
  if (req.headers.origin !== undefined) {
    reject(res, 403, 'browser requests are not allowed');
    return true;
  }
  const port = req.socket.localPort;
  const host = req.headers.host;
  if (host !== `127.0.0.1:${port}` && host !== `localhost:${port}`) {
    reject(res, 421, 'unexpected Host header');
    return true;
  }
  return false;
}

// Reads with listeners, not `for await`: leaving an async iterator early destroys the request, and
// the client would then see a connection reset instead of the 413.
// The tsconfig lib predates Promise.withResolvers, so this uses the executor form.
function readBody(req: IncomingMessage): Promise<string> {
  return new Promise((resolve, reject) => {
    if (Number(req.headers['content-length']) > MAX_BODY_BYTES) {
      req.resume();
      reject(new BodyTooLarge());
      return;
    }
    const chunks: Buffer[] = [];
    let size = 0;
    const onData = (chunk: Buffer) => {
      size += chunk.length;
      if (size <= MAX_BODY_BYTES) {
        chunks.push(chunk);
        return;
      }
      // Stop buffering at the limit; keep the stream flowing so the rest is discarded.
      chunks.length = 0;
      req.off('data', onData);
      req.resume();
      reject(new BodyTooLarge());
    };
    req.on('data', onData);
    req.once('end', () => resolve(Buffer.concat(chunks).toString()));
    req.once('error', reject);
  });
}

// A client that gives up on a slow answer reports only "unreachable", so the reason has to be in
// corald's own log.
const SLOW_REQUEST_MS = 1_000;
function logOutcome(key: string, startedAt: number, status: number, error?: string): void {
  const ms = Math.round(performance.now() - startedAt);
  if (status >= 400) console.error(`${key} answered ${status} after ${ms} ms: ${error}`);
  else if (ms > SLOW_REQUEST_MS) console.error(`${key} took ${ms} ms`);
}

export function makeServer(routes: Record<string, Route>, streamRoutes: Record<string, StreamRoute> = {}) {
  return createServer(async (req, res) => {
    if (rejectForeignRequest(req, res)) return;
    const key = `${req.method} ${new URL(req.url!, 'http://x').pathname}`;
    const route = routes[key];
    const streamRoute = streamRoutes[key];
    if (streamRoute) {
      try {
        await streamRoute(req, res);
      } catch (error) {
        if (res.headersSent) res.destroy(error instanceof Error ? error : undefined);
        else res.writeHead(500, { 'content-type': 'application/json' }).end(JSON.stringify({ error: String(error) }));
      }
      return;
    }
    const startedAt = performance.now();
    if (!route) { res.writeHead(404).end(JSON.stringify({ error: 'not found' })); return; }
    try {
      let body = {} as unknown as RouteBody;
      if (req.method === 'POST') {
        // A text/plain POST is a "simple" cross-origin request: it needs no CORS preflight.
        if (!/^application\/json\s*(;|$)/i.test(req.headers['content-type'] ?? '')) {
          reject(res, 415, 'content-type must be application/json');
          return;
        }
        let raw: string;
        try {
          raw = await readBody(req);
        } catch (readErr) {
          if (!(readErr instanceof BodyTooLarge)) throw readErr;
          reject(res, 413, `request body over ${MAX_BODY_BYTES} bytes`);
          logOutcome(key, startedAt, 413, `request body over ${MAX_BODY_BYTES} bytes`);
          // A sender that keeps streaming gets a grace period to read the answer, then the socket closes.
          const cutoff = setTimeout(() => req.destroy(), 5000);
          cutoff.unref();
          req.once('close', () => clearTimeout(cutoff));
          return;
        }
        try {
          const parsed = raw ? JSON.parse(raw) : {};
          // The common boundary guarantees a JSON object. Individual routes validate the
          // fields they require before performing state changes.
          body = RouteBodySchema.parse(parsed) as unknown as RouteBody;
        } catch (parseErr) {
          res.writeHead(400, { 'content-type': 'application/json' }).end(JSON.stringify({ error: 'bad json' }));
          logOutcome(key, startedAt, 400, 'bad json');
          return;
        }
      }
      const out = await route(body, req);
      res.writeHead(200, { 'content-type': 'application/json' }).end(JSON.stringify(out ?? { ok: true }));
      logOutcome(key, startedAt, 200);
    } catch (error: unknown) {
      const statusCode = error instanceof Error
        && 'statusCode' in error
        && typeof error.statusCode === 'number'
        ? error.statusCode
        : 500;
      const message = error instanceof Error ? error.message : String(error);
      // A route may attach machine-readable fields (e.g. 409 heldBy) next to the message.
      const details = error instanceof Error && 'details' in error && typeof error.details === 'object' ? error.details : {};
      res.writeHead(statusCode, { 'content-type': 'application/json' }).end(JSON.stringify({ ...details, error: message }));
      logOutcome(key, startedAt, statusCode, message);
    }
  });
}
