/**
 * Timeline markers (M4b-T4, FR-6.3, decision Q6): the important engine events of the live run as
 * points on the timeline. Pure: no React, no store. Failures, elections, ISR changes, rebalances,
 * lost records and the player's own changes become markers; per-record events and internal
 * topics don't (they are kept, tagged `internal`, and shown only with the "show internal topics"
 * setting, so changing it later loses nothing). Repeats of the same thing in one burst merge into one marker
 * with a count ("DuplicateProcessed ×29").
 */

import {
  assertNever,
  formatEvent,
  isInternalTopic,
  type EngineEvent,
  type SimTime,
} from '@kp/engine';

export type MarkerGroup = 'broker' | 'leader' | 'isr' | 'data' | 'group' | 'consumer' | 'change';

/** `danger`: drawn larger, bold, with ⚠ (never by color alone). `muted`: the player's changes. */
export type MarkerSeverity = 'danger' | 'normal' | 'muted';

/** What an event says, as a marker, before merging. */
export interface MarkerInfo {
  readonly group: MarkerGroup;
  readonly severity: MarkerSeverity;
  /** Short and in plain words, e.g. "b1 crashed", "orders P0 leader b1 → b2". */
  readonly label: string;
  /** Events with the same key in one burst merge into one marker. */
  readonly key: string;
  /** About an internal topic (`__consumer_offsets`): shown only with `showInternalTopics`. */
  readonly internal: boolean;
}

export interface Marker extends MarkerInfo {
  /** Time and seq of the first event. */
  readonly t: SimTime;
  readonly seq: number;
  /** Time of the newest merged event. */
  readonly lastT: SimTime;
  /** How many events this marker stands for. */
  readonly count: number;
  /** The first few events, for the tooltip (`formatEvent` lines). */
  readonly events: readonly EngineEvent[];
}

/** Events of the same kind and subject closer than this merge into one marker. */
export const MERGE_WINDOW_MS = 1000;
/** Most markers kept; the oldest go first (NFR-2.9). */
export const MAX_MARKERS = 5000;
/** Events kept per marker for its tooltip. */
export const MARKER_SAMPLE_EVENTS = 8;

const tp = (topic: string, partition: number) => `${topic} P${String(partition)}`;
const plural = (n: number, one: string, many: string) => `${String(n)} ${n === 1 ? one : many}`;

/**
 * The marker an event makes, or null if it makes none. Every event type is listed, so a new one is
 * a compile error until it is placed here.
 */
export function markerInfo(e: EngineEvent): MarkerInfo | null {
  const info = describe(e);
  if (info === null) return null;
  return { ...info, key: key(e), internal: 'topic' in e && isInternalTopic(e.topic) };
}

/** The markers to draw: internal-topic ones only with the setting on. */
export function visibleMarkers(
  markers: readonly Marker[],
  showInternalTopics: boolean,
): readonly Marker[] {
  return showInternalTopics ? markers : markers.filter((m) => !m.internal);
}

type Described = Omit<MarkerInfo, 'key' | 'internal'>;

function describe(e: EngineEvent): Described | null {
  switch (e.type) {
    // Per-record and per-fetch traffic, and group bookkeeping that a rebalance marker covers.
    case 'RecordProduced':
    case 'RecordAppended':
    case 'ProduceAcked':
    case 'ProduceRetried':
    case 'RecordConsumed':
    case 'OffsetCommitted':
    case 'ReplicaFetched':
    case 'MemberJoined':
    case 'PartitionsAssigned':
    case 'PartitionsRevoked':
    case 'PartitionsLost':
    case 'ConsumerIdle':
    case 'CommitFailed':
      return null;

    case 'BrokerStopped':
      return e.reason === 'crash'
        ? { group: 'broker', severity: 'danger', label: `${e.brokerId} crashed` }
        : { group: 'broker', severity: 'normal', label: `${e.brokerId} shut down` };
    case 'BrokerFenced':
      return { group: 'broker', severity: 'normal', label: `${e.brokerId} fenced` };
    case 'BrokerStarted':
      return { group: 'broker', severity: 'normal', label: `${e.brokerId} started` };
    case 'BrokerUnfenced':
      return { group: 'broker', severity: 'normal', label: `${e.brokerId} unfenced` };

    case 'LeaderElected': {
      if (e.reason === 'initial') return null;
      // An unclean election of an out-of-sync replica may lose data; KIP-966's last known leader
      // loses nothing the engine knows of (M4 follow-up D1), so it stays normal.
      const lossy = e.reason === 'unclean' && !e.lastKnownLeader;
      const from = e.previousLeader ?? 'none';
      return {
        group: 'leader',
        severity: lossy ? 'danger' : 'normal',
        label: `${tp(e.topic, e.partition)} leader ${from} → ${e.leader}${lossy ? ' (unclean)' : ''}`,
      };
    }
    case 'PartitionOffline':
      return {
        group: 'leader',
        severity: 'danger',
        label: `${tp(e.topic, e.partition)} offline`,
      };

    case 'IsrShrunk':
      return {
        group: 'isr',
        severity: 'normal',
        label: `${tp(e.topic, e.partition)} ISR − ${e.removed.join(', ')}`,
      };
    case 'IsrExpanded':
      return {
        group: 'isr',
        severity: 'normal',
        label: `${tp(e.topic, e.partition)} ISR + ${e.added.join(', ')}`,
      };

    case 'RecordsTruncated':
      // Only acknowledged records count as lost; truncating unacknowledged ones is normal.
      if (e.acked === 0) return null;
      return {
        group: 'data',
        severity: 'danger',
        label: `${plural(e.acked, 'record', 'records')} lost`,
      };
    case 'RecordsSkipped':
      return {
        group: 'data',
        severity: 'danger',
        label: `${e.groupId} skipped ${plural(e.to - e.from + 1, 'record', 'records')}`,
      };
    case 'DuplicateProcessed':
      return {
        group: 'data',
        severity: 'normal',
        label: `${e.consumerId} reprocessed a record`,
      };
    case 'ProduceFailed':
      return {
        group: 'data',
        severity: 'normal',
        label: `${e.producerId} send failed`,
      };

    case 'RebalanceStarted':
      return { group: 'group', severity: 'normal', label: `${e.groupId} rebalancing` };
    case 'RebalanceCompleted':
      return {
        group: 'group',
        severity: 'normal',
        label:
          e.members.length === 0
            ? `${e.groupId} empty`
            : `${e.groupId} gen ${String(e.generation)} assigned`,
      };
    case 'MemberRemoved':
      return {
        group: 'group',
        severity: 'normal',
        label: `${e.consumerId} removed from ${e.groupId}`,
      };
    case 'CoordinatorMoved':
      return {
        group: 'group',
        severity: 'normal',
        label: `${e.groupId} coordinator → ${e.to}`,
      };

    case 'ConsumerStopped':
      // A crash, or an application that died on an error: both stop consuming without a clean
      // leave, so the group waits for the session timeout.
      return e.reason === 'close'
        ? { group: 'consumer', severity: 'normal', label: `${e.consumerId} closed` }
        : {
            group: 'consumer',
            severity: 'danger',
            label: `${e.consumerId} ${e.reason === 'crash' ? 'crashed' : 'failed'}`,
          };
    case 'ConsumerStarted':
      return {
        group: 'consumer',
        severity: 'normal',
        label: `${e.consumerId} started`,
      };

    case 'ComponentAdded':
      return {
        group: 'change',
        severity: 'muted',
        label: `added ${e.component.id}`,
      };
    case 'ComponentRemoved':
      return {
        group: 'change',
        severity: 'muted',
        label: `removed ${e.component.id}`,
      };
    case 'Connected':
      return {
        group: 'change',
        severity: 'muted',
        label: `connected ${e.from} → ${e.to}`,
      };
    case 'Disconnected':
      return {
        group: 'change',
        severity: 'muted',
        label: `disconnected ${e.from} → ${e.to}`,
      };
    case 'ConfigUpdated':
      return { group: 'change', severity: 'muted', label: `changed ${e.id}` };
    default:
      return assertNever(e);
  }
}

/** Type plus subject: what "the same thing again" means for merging. */
function key(e: EngineEvent): string {
  switch (e.type) {
    case 'BrokerStopped':
    case 'BrokerFenced':
    case 'BrokerStarted':
    case 'BrokerUnfenced':
      return `${e.type}:${e.brokerId}`;
    case 'LeaderElected':
    case 'PartitionOffline':
    case 'IsrShrunk':
    case 'IsrExpanded':
      return `${e.type}:${e.topic}:${String(e.partition)}`;
    case 'RecordsTruncated':
      return `${e.type}:${e.topic}`;
    case 'RecordsSkipped':
    case 'DuplicateProcessed':
      return `${e.type}:${e.groupId}:${e.consumerId}`;
    case 'ProduceFailed':
      return `${e.type}:${e.producerId}`;
    case 'RebalanceStarted':
    case 'RebalanceCompleted':
    case 'CoordinatorMoved':
      return `${e.type}:${e.groupId}`;
    case 'MemberRemoved':
      return `${e.type}:${e.groupId}:${e.consumerId}`;
    case 'ConsumerStopped':
    case 'ConsumerStarted':
      return `${e.type}:${e.consumerId}`;
    case 'ComponentAdded':
    case 'ComponentRemoved':
      return `${e.type}:${e.component.id}`;
    case 'Connected':
    case 'Disconnected':
      return `${e.type}:${e.from}:${e.to}`;
    case 'ConfigUpdated':
      return `${e.type}:${e.id}`;
    // No marker (markerInfo returns null): the type alone.
    case 'RecordProduced':
    case 'RecordAppended':
    case 'ProduceAcked':
    case 'ProduceRetried':
    case 'RecordConsumed':
    case 'OffsetCommitted':
    case 'ReplicaFetched':
    case 'MemberJoined':
    case 'PartitionsAssigned':
    case 'PartitionsRevoked':
    case 'PartitionsLost':
    case 'ConsumerIdle':
    case 'CommitFailed':
      return e.type;
    default:
      return assertNever(e);
  }
}

/** The text drawn for a marker: its label, with the count when it stands for several events. */
export function markerText(marker: Marker): string {
  return marker.count > 1 ? `${marker.label} ×${String(marker.count)}` : marker.label;
}

/** Tooltip lines: up to `max` events, then "and n more". */
export function markerTooltip(markers: readonly Marker[], max = MARKER_SAMPLE_EVENTS): string[] {
  const lines: string[] = [];
  let total = 0;
  for (const m of markers) {
    total += m.count;
    for (const e of m.events) if (lines.length < max) lines.push(formatEvent(e));
  }
  if (total > lines.length) lines.push(`and ${String(total - lines.length)} more`);
  return lines;
}

interface MutableMarker extends MarkerInfo {
  t: SimTime;
  seq: number;
  lastT: SimTime;
  count: number;
  events: EngineEvent[];
  /** Seq of every merged event, so a branch can take back the ones after it. */
  seqs: number[];
}

/**
 * The live run's markers, in event order. Fed from live frames only: watching the past must not
 * add markers twice (T4). A branch drops what came after it.
 */
export class MarkerLog {
  #markers: MutableMarker[] = [];
  /** The open marker per key: where a repeat within the merge window goes. */
  #open = new Map<string, MutableMarker>();
  #version = 0;
  readonly #max: number;

  constructor(max = MAX_MARKERS) {
    this.#max = max;
  }

  /** Increases whenever the markers change, for cheap change checks. */
  get version(): number {
    return this.#version;
  }

  get markers(): readonly Marker[] {
    return this.#markers;
  }

  /** Adds the markers of `events` (in order). Returns whether anything changed. */
  add(events: readonly EngineEvent[]): boolean {
    let changed = false;
    for (const e of events) {
      const info = markerInfo(e);
      if (info === null) continue;
      changed = true;
      const open = this.#open.get(info.key);
      if (open !== undefined && e.t - open.lastT <= MERGE_WINDOW_MS) {
        open.count++;
        open.lastT = e.t;
        open.seqs.push(e.seq);
        if (open.events.length < MARKER_SAMPLE_EVENTS) open.events.push(e);
        continue;
      }
      const marker: MutableMarker = {
        ...info,
        t: e.t,
        seq: e.seq,
        lastT: e.t,
        count: 1,
        events: [e],
        seqs: [e.seq],
      };
      this.#markers.push(marker);
      this.#open.set(info.key, marker);
    }
    if (this.#markers.length > this.#max) {
      const dropped = this.#markers.splice(0, this.#markers.length - this.#max);
      for (const m of dropped) if (this.#open.get(m.key) === m) this.#open.delete(m.key);
    }
    if (changed) this.#version++;
    return changed;
  }

  /** A branch after event `seq`: drops every event after it (and markers left empty). */
  truncateAfterSeq(seq: number): void {
    const kept: MutableMarker[] = [];
    for (const m of this.#markers) {
      if (m.seq > seq) continue;
      if (m.seqs[m.seqs.length - 1] !== undefined && (m.seqs.at(-1) ?? 0) > seq) {
        const events = m.events.filter((e) => e.seq <= seq);
        m.seqs = m.seqs.filter((s) => s <= seq);
        m.count = m.seqs.length;
        m.events = events;
        m.lastT = events.at(-1)?.t ?? m.t;
      }
      kept.push(m);
    }
    this.#markers = kept;
    this.#open = new Map();
    for (const m of kept) this.#open.set(m.key, m);
    this.#version++;
  }

  clear(): void {
    this.#markers = [];
    this.#open.clear();
    this.#version++;
  }
}
