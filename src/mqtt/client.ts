import mqtt, { MqttClient } from 'mqtt';
import { setTimeout as sleep } from 'node:timers/promises';
import type { CoralConfig } from '../config.js';

type Meta = { responseTopic?: string; correlationData?: string };
type Handler = (topic: string, payload: Buffer, packet: Meta) => void;

const INITIAL_RETRY_MS = 1000;
const MAX_RETRY_MS = 30_000;
// MQTT 5 DISCONNECT reason: another connection with the same client id took the session over.
const SESSION_TAKEN_OVER = 0x8e;
// Messages held for a handler that has not registered yet. The broker's offline queue does not
// bound this buffer (mosquitto `max_queued_messages` is 1000 by default and 10000 in
// mosquitto/coral.conf); what keeps it small is that corald registers its msg and event handlers
// after connect without yielding to I/O, so a resume flush is claimed as it arrives. The cap only
// guards against a topic the persistent session still delivers but no code subscribes to any more.
const MAX_UNCLAIMED = 1000;

const reasonHex = (code: number | undefined): string =>
  `0x${(code ?? 0).toString(16).padStart(2, '0').toUpperCase()}`;

export class CoralMqtt {
  private subs: { filter: string; handler: Handler }[] = [];
  // Messages that arrived before any handler for their topic, in arrival order. A resumed
  // persistent session gets its queued messages right behind CONNACK, before the caller can
  // subscribe; they wait here and replay when a matching handler registers.
  private unclaimed: { topic: string; payload: Buffer; meta: Meta }[] = [];
  private unclaimedOverflow = false;
  private reconnectHandlers: Array<() => void | Promise<void>> = [];
  private connectedOnce = false;
  private up = false;
  private ending = false;
  private lastDisconnectReason: number | undefined;
  private reconnectAttempts = 0;
  private outageErrors = new Set<string>();
  private halted: string | undefined;

  private constructor(private client: MqttClient, private clientId: string, private machine: string) {
    client.on('message', (topic, payload, packet) => {
      const props = packet.properties ?? {};
      const meta: Meta = {
        responseTopic: props.responseTopic,
        correlationData: props.correlationData ? Buffer.from(props.correlationData).toString() : undefined,
      };
      let claimed = false;
      for (const s of this.subs) {
        if (!topicMatches(s.filter, topic)) continue;
        claimed = true;
        s.handler(topic, payload, meta);
      }
      if (claimed) return;
      if (this.unclaimed.length >= MAX_UNCLAIMED) {
        this.unclaimed.shift();
        if (!this.unclaimedOverflow) console.error(`more than ${MAX_UNCLAIMED} MQTT messages without a handler; dropping the oldest`);
        this.unclaimedOverflow = true;
      }
      this.unclaimed.push({ topic, payload, meta });
    });
    // The first CONNACK settles open(); every later one is a reconnect. On reconnect the broker may
    // have fired our LWT (presence offline) and, if it lost session state, dropped our
    // subscriptions, so we re-subscribe and let the daemon re-assert its retained state.
    client.on('connect', connack => {
      this.up = true;
      if (!this.connectedOnce) {
        this.connectedOnce = true;
        return;
      }
      console.error(`broker reconnected after ${this.reconnectAttempts} attempt(s) (CONNACK reason ${reasonHex(connack.reasonCode)}, session present: ${connack.sessionPresent})`);
      this.reconnectAttempts = 0;
      this.outageErrors.clear();
      void this.resubscribeAll();
      for (const h of this.reconnectHandlers) void Promise.resolve(h()).catch(() => {});
    });
    client.on('disconnect', packet => {
      this.lastDisconnectReason = packet.reasonCode ?? 0;
      const why = packet.properties?.reasonString ? `: ${packet.properties.reasonString}` : '';
      console.error(`broker sent DISCONNECT (reason ${reasonHex(packet.reasonCode)}${why})`);
      if (packet.reasonCode === SESSION_TAKEN_OVER) this.halt();
    });
    client.on('close', () => {
      if (!this.up) return; // a failed attempt: open() or the reconnect log reports it
      this.up = false;
      if (this.ending) return; // our own end()
      const reason = this.lastDisconnectReason === undefined
        ? 'no DISCONNECT from the broker'
        : `DISCONNECT reason ${reasonHex(this.lastDisconnectReason)}`;
      this.lastDisconnectReason = undefined;
      console.error(`broker connection closed (${reason})`);
    });
    client.on('reconnect', () => {
      this.reconnectAttempts += 1;
      if (this.reconnectAttempts === 1) console.error(`reconnecting to the broker every ${client.options.reconnectPeriod} ms`);
    });
    client.on('error', err => {
      if (!this.connectedOnce || this.ending) return; // open() owns errors before the first CONNACK
      const code = 'code' in err && typeof err.code === 'number' ? ` (reason ${reasonHex(err.code)})` : '';
      const line = `broker connection error${code}: ${err.message}`;
      if (this.outageErrors.has(line)) return;
      this.outageErrors.add(line);
      console.error(line);
    });
  }

  /** Register a callback that runs on every reconnect (not the first connect). */
  onReconnect(handler: () => void | Promise<void>) { this.reconnectHandlers.push(handler); }

  /** False while the broker link is down, and for good once the session was taken over. */
  get connected(): boolean { return this.client.connected; }

  /** Why this client stopped for good (its session was taken over), or undefined. */
  get haltReason(): string | undefined { return this.halted; }

  // Two clients with one client id take the session from each other on every reconnect, so
  // both flap and split the inbound traffic. The one that was taken over stays down and says
  // why; the process keeps running so a supervisor does not restart it into the same fight.
  private halt() {
    this.halted = `MQTT session ${this.clientId} was taken over by another connection with the same client id `
      + `(reason 0x8E): another corald is running as machine "${this.machine}". This corald stopped `
      + `reconnecting; stop the duplicate or give it its own CORAL_MACHINE, then restart this one.`;
    console.error(this.halted);
    // Fail publishes still waiting for a PUBACK instead of leaving their callers hanging.
    for (const id of Object.keys(this.client.outgoing)) this.client.removeOutgoingMessage(Number(id));
    this.client.end(true);
  }

  private async resubscribeAll() {
    for (const s of this.subs) {
      try {
        await this.client.subscribeAsync(s.filter, { qos: 1 });
      } catch (err) {
        // A broker ACL denial (0x87) does not heal on retry; a dropped link retries on the next reconnect.
        console.error(`re-subscribe to ${s.filter} failed: ${err instanceof Error ? err.message : String(err)}`);
      }
    }
  }

  // Creates the client and attaches every listener in the same synchronous step. Socket I/O cannot
  // run before this returns, so no packet (not even a queued message right behind CONNACK) can
  // arrive while the `message` listener is missing.
  private static open(cfg: CoralConfig, options: mqtt.IClientOptions & { clientId: string }): Promise<CoralMqtt> {
    const client = mqtt.connect(cfg.brokerUrl, options);
    const coral = new CoralMqtt(client, options.clientId, cfg.machine);
    // The compile target predates Promise.withResolvers.
    return new Promise<CoralMqtt>((resolve, reject) => {
      const settle = () => {
        client.off('connect', onConnect);
        client.off('error', onError);
      };
      const onConnect = () => {
        settle();
        resolve(coral);
      };
      const onError = (err: Error) => {
        settle();
        client.end(true);
        reject(err);
      };
      client.on('connect', onConnect);
      client.on('error', onError);
    });
  }

  static async connect(cfg: CoralConfig, opts: { clientId?: string; will?: { topic: string; payload: string }; retryInitial?: boolean } = {}) {
    const options = {
      username: cfg.brokerUser, password: cfg.brokerPass,
      protocolVersion: 5 as const,
      clean: false,
      clientId: opts.clientId ?? `coral-${cfg.machine}`,
      properties: { sessionExpiryInterval: 7 * 24 * 3600 }, // MQTT5: required for the session to survive disconnects
      will: opts.will ? { topic: opts.will.topic, payload: Buffer.from(opts.will.payload), qos: 1 as const, retain: true } : undefined,
    };
    if (!opts.retryInitial) return CoralMqtt.open(cfg, options);
    // The first connect rejects on the first socket error (ECONNREFUSED, ENETUNREACH, ...) and ends
    // the client; mqtt.js only auto-reconnects AFTER a first successful connect. A daemon that starts
    // before the network (logon on Wi-Fi, a roaming laptop) must keep trying instead of exiting.
    let delayMs = INITIAL_RETRY_MS;
    let lastError = '';
    for (let attempt = 1; ; attempt++) {
      try {
        const client = await CoralMqtt.open(cfg, options);
        if (attempt > 1) console.error(`broker ${cfg.brokerUrl} connected after ${attempt} attempts`);
        return client;
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        if (message !== lastError) console.error(`broker ${cfg.brokerUrl} unreachable (${message}); retrying until it is`);
        lastError = message;
        await sleep(delayMs);
        delayMs = Math.min(delayMs * 2, MAX_RETRY_MS);
      }
    }
  }

  async publishRetained(topic: string, payload: string | null) {
    await this.publish(topic, payload ?? '', { qos: 1, retain: true });
  }

  // `messageExpiryInterval` (seconds): the broker discards the message if it is still queued for an
  // offline subscriber after that long.
  async publishQoS1(
    topic: string,
    payload: string,
    opts: { responseTopic?: string; correlationData?: string; messageExpiryInterval?: number } = {},
  ) {
    await this.publish(topic, payload, {
      qos: 1,
      properties: {
        ...(opts.responseTopic ? { responseTopic: opts.responseTopic } : {}),
        ...(opts.correlationData ? { correlationData: Buffer.from(opts.correlationData) } : {}),
        ...(opts.messageExpiryInterval ? { messageExpiryInterval: opts.messageExpiryInterval } : {}),
      },
    });
  }

  private async publish(topic: string, payload: string, opts: mqtt.IClientPublishOptions) {
    if (this.halted) throw new Error(this.halted);
    try {
      await this.client.publishAsync(topic, payload, opts);
    } catch (err) {
      throw this.halted ? new Error(this.halted) : err;
    }
  }

  async subscribe(filter: string, handler: Handler) {
    this.subs.push({ filter, handler });
    this.claim(filter, handler);
    await this.client.subscribeAsync(filter, { qos: 1 });
  }

  // Hands a newly registered handler the held messages it matches, in arrival order, before any
  // later message can reach it.
  private claim(filter: string, handler: Handler) {
    if (this.unclaimed.length === 0) return;
    const mine = this.unclaimed.filter(m => topicMatches(filter, m.topic));
    if (mine.length === 0) return;
    this.unclaimed = this.unclaimed.filter(m => !topicMatches(filter, m.topic));
    for (const m of mine) handler(m.topic, m.payload, m.meta);
  }

  /** Force a reconnect. Exercises the reconnect path (also used in tests). */
  reconnect() { this.client.reconnect(); }

  /** `force` closes the socket at once, without DISCONNECT, so the broker publishes the will. */
  async end(force = false) {
    this.ending = true;
    await this.client.endAsync(force);
  }
}

export function topicMatches(filter: string, topic: string): boolean {
  const f = filter.split('/'), t = topic.split('/');
  for (let i = 0; i < f.length; i++) {
    if (f[i] === '#') return true;
    if (t[i] === undefined) return false;
    if (f[i] !== '+' && f[i] !== t[i]) return false;
  }
  return f.length === t.length;
}
