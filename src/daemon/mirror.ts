import { PROTOCOL_TOPIC_PREFIX } from '../types.js';

export interface MirrorStatus {
  machine: string;
  harness: string;
  project?: string;
  session: string;
  activity?: string;
  title?: string;
  startedAt?: string;
  updatedAt?: string;
}

export interface MirrorDir {
  machine: string;
  kind: 'project' | 'hermes-profile';
  name: string;
  description?: string;
  path?: string;
  harnesses?: string[];
  // A project's `icon` (base64) is deliberately not mirrored: the graph, the CLI and MCP never
  // carry it. Only bus subscribers that read `dir/#` themselves (a viewer) see it.
}

export class BusMirror {
  private statusMap = new Map<string, MirrorStatus>();
  private presenceMap = new Map<string, string>();
  private dirMap = new Map<string, MirrorDir>();

  apply(topic: string, payload: string): void {
    const parts = topic.split('/');
    if (parts.length < 3 || `${parts[0]}/${parts[1]}` !== PROTOCOL_TOPIC_PREFIX) return;

    const category = parts[2];

    if (payload === '') {
      // Empty payload deletes
      if (category === 'status') this.statusMap.delete(topic);
      else if (category === 'presence') this.presenceMap.delete(topic);
      else if (category === 'dir') this.dirMap.delete(topic);
      return;
    }

    if (category === 'presence' && parts.length === 4) {
      const machine = parts[3];
      this.presenceMap.set(topic, payload);
    } else if (category === 'status' && parts.length === 7) {
      // Address-mirroring layout: code = .../<machine>/<project>/<harness>/<session>;
      // hermes = .../<machine>/hermes/<profile>/<session>. `project` holds the scope either way.
      const machine = parts[3];
      let harness: string;
      let project: string;
      let session: string;
      if (parts[4] === 'hermes') { harness = 'hermes'; project = parts[5]; session = parts[6]; }
      else { project = parts[4]; harness = parts[5]; session = parts[6]; }
      try {
        const data = JSON.parse(payload);
        this.statusMap.set(topic, {
          machine,
          harness,
          project: project === '-' ? undefined : project,
          session,
          activity: data.activity,
          title: data.title,
          startedAt: data.startedAt,
          updatedAt: data.updatedAt,
        });
      } catch (err) {
        console.error(`Malformed status payload on ${topic}, dropping`);
      }
    } else if (category === 'dir' && parts.length === 6) {
      const [, , , machine, kind, name] = parts;
      try {
        const data = JSON.parse(payload);
        this.dirMap.set(topic, {
          machine,
          kind: kind as 'project' | 'hermes-profile',
          name,
          description: data.description,
          path: data.path,
          harnesses: data.harnesses,
        });
      } catch (err) {
        console.error(`Malformed dir payload on ${topic}, dropping`);
      }
    }
  }

  private onlineMachines(): Set<string> {
    const online = new Set<string>();
    for (const [topic, value] of this.presenceMap.entries()) {
      const parts = topic.split('/');
      if (parts.length === 4 && value === 'online') online.add(parts[3]);
    }
    return online;
  }

  // The bus graph. `activeOnly` (the agent-facing default via GET /graph?active=1) projects the
  // reachable view: only machines currently online, plus their status + dir entries. This drops
  // leaked retained state from dead/offline machines — crashed test daemons never tombstone their
  // own topics, and that ghost state is the bulk of the snapshot's size. The unfiltered form is
  // kept for the CLI (which renders online AND offline machines) and corald's own bookkeeping.
  snapshot(opts?: { activeOnly?: boolean }): { presence: Record<string, string>; status: MirrorStatus[]; dir: MirrorDir[] } {
    const online = opts?.activeOnly ? this.onlineMachines() : undefined;
    const presence: Record<string, string> = {};
    for (const [topic, value] of this.presenceMap.entries()) {
      const parts = topic.split('/');
      if (parts.length !== 4) continue;
      if (online && value !== 'online') continue;
      presence[parts[3]] = value;
    }
    return {
      presence,
      status: Array.from(this.statusMap.values()).filter(s => !online || online.has(s.machine)),
      dir: Array.from(this.dirMap.values()).filter(d => !online || online.has(d.machine)),
    };
  }
}
