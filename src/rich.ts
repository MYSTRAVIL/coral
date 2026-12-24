// Rich telemetry contract (v1) — the versioned, public shape a machine's enricher
// publishes so a remote consumer can render full-fidelity agent activity: sub-agent
// trees, in-flight tool calls, background tasks, attention states.
//
// corald is a dumb pipe for this: it wraps a POST /rich body as a RichPayload and
// publishes it retained to `richTopic(machine)`, never interpreting the telemetry.
// Rules for publishers and viewers: docs/protocol.md, "Rich telemetry".
//
// All timestamps are epoch ms except RichPayload.publishedAt (ISO, stamped by corald).
// `v` bumps only on breaking changes; additive fields do not bump it.

export type ActionKind =
  'EXEC' | 'WRITE' | 'READ' | 'SCAN' | 'SPAWN' | 'NET' | 'STANDBY' | 'THINK';

export interface ActionInfo { kind: ActionKind; label: string; detail?: string }

export interface RichAccess {
  id: string; kind: ActionKind; target: string; detail?: string; startedAt: number;
}

export interface RichBgProgress { percent: number; done?: number; total?: number }

export interface RichBgTask {
  id: string; toolUseId: string; label: string; command: string; startedAt: number;
  status: 'running' | 'done' | 'failed';
  progress?: RichBgProgress; ticks?: number; lastLine?: string;
  exitCode?: number; finishedAt?: number;
}

export interface RichChild {
  id: string; name: string; status: 'running' | 'done'; action?: ActionInfo;
  startedAt: number; model?: string; description?: string;
  accesses: RichAccess[]; bgTasks: RichBgTask[]; children: RichChild[];
}

export interface RichInstance {
  id: string; pid: number; project: string; cwd: string;
  title?: string; version?: string;
  status: 'busy' | 'idle';
  attention?: 'block' | 'wait';
  action: ActionInfo;
  heartbeatAgeMs: number;
  model?: string;
  harness?: 'omp';                // absent = 'omp'
  accesses: RichAccess[]; bgTasks: RichBgTask[]; children: RichChild[];
}

export interface RichPayload { v: 1; publishedAt: string; instances: RichInstance[] }
