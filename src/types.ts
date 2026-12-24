export type ActiveHarness = 'omp' | 'hermes' | 'service';
// `claude` remains decodable only so append-only historical outbox records keep loading.
// Public runtime boundaries accept ActiveHarness values exclusively.
export type Harness = ActiveHarness | 'claude';
export const ACTIVE_HARNESSES = ['omp', 'hermes', 'service'] as const satisfies readonly ActiveHarness[];

export function isActiveHarness(value: unknown): value is ActiveHarness {
  return typeof value === 'string' && (ACTIVE_HARNESSES as readonly string[]).includes(value);
}

// scope = project (omp/service) or profile (hermes). session present ⇒ live session.
export interface ToAddress { machine: string; harness: Harness; scope?: string; session?: string }
export interface FromAddress { machine: string; harness: Harness; session: string; project?: string; activity?: string; title?: string }

interface EnvelopeBase {
  id: string;
  from: FromAddress;
  to: ToAddress;
  sentAt: string;
  body: string;
}

export interface RequestEnvelope extends EnvelopeBase {
  kind: 'request';
  requestId: string;
  // Profile personas: 'persona' (default) | 'oneshot'.
  // Interactive sessions: 'steer' (default) | 'interrupt'.
  // 'spawn': start a fresh headless OMP run in the target project (machine/<project>/omp).
  mode?: 'persona' | 'oneshot' | 'steer' | 'interrupt' | 'spawn';
}

export type RequestEventType = 'receipt' | 'accepted' | 'completed' | 'failed' | 'cancelled';
export type RequestFailureCode =
  | 'target_not_found'
  | 'target_rejected'
  | 'delivery_timeout'
  | 'acceptance_timeout'
  | 'completion_timeout'
  | 'persona_runtime_timeout'
  | 'processing_error'
  | 'transport_error';

export interface RequestEventEnvelope extends EnvelopeBase {
  kind: 'event';
  eventType: RequestEventType;
  requestId: string;
  failureCode?: RequestFailureCode;
}

// The sender gave up on a request: it cancelled it (`POST /cancel`), or one of its deadlines passed.
export interface CancelEnvelope extends EnvelopeBase {
  kind: 'cancel';
  requestId: string;
}

export type Envelope = RequestEnvelope | RequestEventEnvelope | CancelEnvelope;

// Grammar (one exception: hermes is harness-first, because a profile is harness-owned):
//   code:   machine/<scope>/<harness>[/@session]   (scope = project, cross-harness, sits above)
//   hermes: machine/hermes/<profile>[/@session]    (profile sits below the harness)
//   bare:   machine/<harness>                        (no scope)
// "hermes" is reserved as a segment-2 token, so a project MUST NOT be named "hermes".
export function parseAddress(s: string): ToAddress {
  const parts = s.split('/');
  if (parts.length < 2 || parts.length > 4) throw new Error(`bad address: ${s}`);
  const machine = parts[0];
  let rest = parts.slice(1);
  let session: string | undefined;
  const last = rest[rest.length - 1];
  if (last !== undefined && last.startsWith('@')) {
    session = last.slice(1);
    rest = rest.slice(0, -1);
  }
  let harness: string;
  let scope: string | undefined;
  if (rest[0] === 'hermes') {
    harness = 'hermes';
    scope = rest[1];
  } else if (rest.length <= 1) {
    harness = rest[0];
  } else {
    scope = rest[0];
    harness = rest[1];
  }
  if (!isActiveHarness(harness)) throw new Error(`bad harness in address: ${s}`);
  const a: ToAddress = { machine, harness };
  if (scope !== undefined && scope !== '-') a.scope = scope;
  if (session !== undefined) a.session = session;
  return a;
}

export function formatAddress(a: ToAddress): string {
  const seg: string[] = [a.machine];
  if (a.harness === 'hermes') {
    seg.push('hermes');
    if (a.scope !== undefined) seg.push(a.scope);
  } else {
    if (a.scope !== undefined) seg.push(a.scope);
    seg.push(a.harness);
  }
  if (a.session !== undefined) seg.push(`@${a.session}`);
  return seg.join('/');
}

export const PROTOCOL_VERSION = 2;
export const PROTOCOL_TOPIC_PREFIX = `coral/v${PROTOCOL_VERSION}`;

// One topic level built from a name a caller or a peer chose. A `/` shifts every later level; a
// `+` or `#` in a published topic makes the broker drop the connection (and mqtt.js resends the
// stored publish on every reconnect, so the machine stays off the bus). Control characters,
// surrogates and Unicode noncharacters (U+FFFF, U+FDD0..U+FDEF, ...) do the same: mosquitto
// rejects such a topic as malformed UTF-8.
const MAX_TOPIC_SEGMENT = 128;
export function topicSegment(value: unknown): value is string {
  return typeof value === 'string'
    && value.length > 0
    && value.length <= MAX_TOPIC_SEGMENT
    && !/[/+#\p{Cc}\p{Cs}\p{Noncharacter_Code_Point}]/u.test(value);
}

function seg(value: string): string {
  if (!topicSegment(value)) throw new Error(`invalid MQTT topic segment: ${JSON.stringify(String(value).slice(0, 160))}`);
  return value;
}

// Status topic mirrors the address structure, same hermes exception. `project` carries the
// scope (project for code harnesses, profile for hermes).
export const statusTopic = (m: string, h: Harness, project: string | undefined, session: string) =>
  h === 'hermes'
    ? `${PROTOCOL_TOPIC_PREFIX}/status/${seg(m)}/hermes/${seg(project ?? '-')}/${seg(session)}`
    : `${PROTOCOL_TOPIC_PREFIX}/status/${seg(m)}/${seg(project ?? '-')}/${seg(h)}/${seg(session)}`;
export const presenceTopic = (m: string) => `${PROTOCOL_TOPIC_PREFIX}/presence/${seg(m)}`;
export const dirTopic = (m: string, kind: 'project' | 'hermes-profile', name: string) =>
  `${PROTOCOL_TOPIC_PREFIX}/dir/${seg(m)}/${kind}/${seg(name)}`;

// Project icon: `icon.svg` (preferred) or `icon.png` at the project root, at most 32 KB. Optional
// field of the retained `dir/<machine>/project/<name>` payload; readers that ignore it keep
// working. Readers draw it in full colour, without a tint or mask.
export interface ProjectIcon {
  type: 'image/svg+xml' | 'image/png';
  /** base64 of the file bytes */
  data: string;
}

// Retained `dir/<machine>/project/<name>` payload.
export interface ProjectDirPayload {
  description?: string;
  path: string;
  icon?: ProjectIcon;
}
// Requests and cancels, and the lifecycle events that answer them, end with the machine that
// publishes them. The broker ACL lets a machine write only topics that end with its own name, so
// a receiver can trust that level (and drops an envelope whose `from.machine` disagrees with it).
export const msgTopic = (target: string, publisher: string) =>
  `${PROTOCOL_TOPIC_PREFIX}/msg/${seg(target)}/${seg(publisher)}`;
// `recipient` is the machine of the request's sender.
export const eventTopic = (recipient: string, requestId: string, publisher: string) =>
  `${PROTOCOL_TOPIC_PREFIX}/event/${seg(recipient)}/${seg(requestId)}/${seg(publisher)}`;
export const richTopic = (m: string) => `${PROTOCOL_TOPIC_PREFIX}/rich/${seg(m)}`;
