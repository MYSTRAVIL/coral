import type { ServerResponse } from 'node:http';

const INBOX_EVENT = 'event: inbox\ndata: {}\n\n';
// An SSE comment line. Clients ignore it; it keeps an idle stream from hitting a client or proxy
// idle timeout, which used to drop every OMP session's stream about every 5 minutes.
const KEEPALIVE = ': keepalive\n\n';
const KEEPALIVE_INTERVAL_MS = 30_000;

export class EventStreamHub {
  private readonly subscribers = new Map<string, Set<ServerResponse>>();
  private readonly keepaliveTimer: NodeJS.Timeout;

  constructor(keepaliveMs = KEEPALIVE_INTERVAL_MS) {
    this.keepaliveTimer = setInterval(() => this.writeAll(KEEPALIVE), keepaliveMs);
    this.keepaliveTimer.unref();
  }

  subscribe(targetKey: string, response: ServerResponse): void {
    response.writeHead(200, {
      'content-type': 'text/event-stream; charset=utf-8',
      'cache-control': 'no-cache, no-transform',
      connection: 'keep-alive',
    });
    let targets = this.subscribers.get(targetKey);
    if (!targets) {
      targets = new Set<ServerResponse>();
      this.subscribers.set(targetKey, targets);
    }
    targets.add(response);
    response.once('close', () => {
      targets?.delete(response);
      if (targets?.size === 0) this.subscribers.delete(targetKey);
    });
    // The first signal closes the subscribe-vs-enqueue race by making the hook drain once.
    response.write(INBOX_EVENT);
  }

  notify(targetKey: string): void {
    const targets = this.subscribers.get(targetKey);
    if (!targets) return;
    this.write(targetKey, targets, INBOX_EVENT);
  }

  close(): void {
    clearInterval(this.keepaliveTimer);
    for (const targets of this.subscribers.values()) {
      for (const response of targets) response.end();
    }
    this.subscribers.clear();
  }

  private writeAll(chunk: string): void {
    for (const [targetKey, targets] of this.subscribers) this.write(targetKey, targets, chunk);
  }

  private write(targetKey: string, targets: Set<ServerResponse>, chunk: string): void {
    for (const response of targets) {
      if (response.destroyed || response.writableEnded) {
        targets.delete(response);
        continue;
      }
      response.write(chunk);
    }
    if (targets.size === 0) this.subscribers.delete(targetKey);
  }
}
