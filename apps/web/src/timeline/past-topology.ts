/**
 * The canvas in the past (M4b-T6). `topologyStore` is the UI's copy of the live canvas; the engine
 * never updates it. In the past it must show the topology of the viewed moment, or a component
 * removed later would be missing and one added later would be shown too early. This module is the
 * only place that switches the store between the two:
 *
 * - entering the past sets the live topology aside and builds the store from the snapshot, which
 *   holds every config and connection; it keeps following the snapshot while watching the past;
 * - every component keeps its last known position in this run, so removed ones come back in place;
 * - back to live (by request, or when a watched past reaches the live end) restores the saved
 *   topology; "continue from here" keeps the past one, which is now the live run; init / reset
 *   start a new run.
 *
 * Feed it every frame after `applySimFrame` (it reads the applied snapshot from simStore).
 */

import { isInternalTopic, type EngineSnapshot } from '@kp/engine';
import type { Component } from '@kp/schema';
import { groupNodeId } from '../canvas/flow-mapping.ts';
import type { SimFrame } from '../sim/protocol.ts';
import { useSimStore } from '../stores/sim-store.ts';
import { useTopologyStore, type TopologyState, type XYPosition } from '../stores/topology-store.ts';

/** The live canvas while the past is shown, else null. */
let saved: TopologyState | null = null;
/** Last known position of every component seen in this run, removed ones included. */
let known: Record<string, XYPosition> = {};

/** Where a component goes that never had a position (not expected: every one was on the canvas). */
const fallbackPosition = (i: number): XYPosition => ({ x: 40 + (i % 4) * 240, y: 520 });

/**
 * The canvas of a snapshot: its configs (brokers, topics, producers, consumers) and connections,
 * at the given positions. `networkDelayMs` is a scene setting the snapshot doesn't carry.
 */
export function topologyFromSnapshot(
  snapshot: EngineSnapshot,
  positions: Readonly<Record<string, XYPosition>>,
  networkDelayMs?: number,
): TopologyState {
  const components: Component[] = [
    ...snapshot.brokers.map((b) => b.config),
    // Internal topics (__consumer_offsets) are the cluster's, never canvas components.
    ...snapshot.topics.filter((t) => !isInternalTopic(t.config.id)).map((t) => t.config),
    ...snapshot.producers.map((p) => p.config),
    ...snapshot.consumers.map((c) => c.config),
  ];
  const placed: Record<string, XYPosition> = {};
  components.forEach((c, i) => {
    placed[c.id] = positions[c.id] ?? fallbackPosition(i);
    // A consumer group's node has a position of its own (scenes set it), under its node id.
    if (c.kind === 'consumer') {
      const group = groupNodeId(c.groupId);
      const at = positions[group];
      if (at !== undefined) placed[group] = at;
    }
  });
  return {
    components,
    connections: snapshot.connections.map((c) => ({ from: c.from, to: c.to })),
    positions: placed,
    ...(networkDelayMs === undefined ? {} : { networkDelayMs }),
  };
}

const sameTopology = (a: TopologyState, b: TopologyState): boolean =>
  JSON.stringify([a.components, a.connections, a.positions]) ===
  JSON.stringify([b.components, b.connections, b.positions]);

function rememberPositions(positions: Readonly<Record<string, XYPosition>>): void {
  known = { ...known, ...positions };
}

/** Shows the snapshot's topology, setting the live one aside the first time. */
function showPast(snapshot: EngineSnapshot): void {
  const current = useTopologyStore.getState();
  if (saved === null) {
    saved = current;
    rememberPositions(current.positions);
  }
  const next = topologyFromSnapshot(
    snapshot,
    { ...known, ...saved.positions },
    saved.networkDelayMs,
  );
  // Frames arrive up to 30 times a second; only a changed topology re-renders the canvas.
  if (!sameTopology(current, next)) useTopologyStore.setState(next, true);
}

/**
 * Puts the live canvas back if the past is shown. Call before anything that starts from the live
 * canvas: Reset, or loading a scene (before it replaces the store).
 */
export function restoreLiveTopology(): void {
  if (saved === null) return;
  const live = saved;
  saved = null;
  useTopologyStore.setState(live, true);
}

/** Whether the canvas shows the past topology (tests and the e2e hook). */
export function showsPastTopology(): boolean {
  return saved !== null;
}

/** Feeds one frame; call after `applySimFrame`. */
export function applyTopologyFrame(frame: SimFrame): void {
  const snapshot = useSimStore.getState().snapshot;
  if (frame.kind === 'full' && frame.reason === 'init') {
    // A new run. A past frame that arrived after Reset restored the canvas set it aside again.
    restoreLiveTopology();
    known = { ...useTopologyStore.getState().positions };
    return;
  }
  if (frame.kind === 'full' && frame.reason === 'branch') {
    // Continue from here: the past topology becomes the live canvas.
    showPast(frame.snapshot);
    saved = null;
    return;
  }
  if (frame.mode === 'past') {
    if (snapshot !== null) showPast(snapshot);
    return;
  }
  restoreLiveTopology();
}

/**
 * Keeps `known` up to date with the live canvas (positions change without a frame: dragging a node
 * while paused). Returns a function that stops watching.
 */
export function watchLivePositions(): () => void {
  rememberPositions(useTopologyStore.getState().positions);
  return useTopologyStore.subscribe((state) => {
    if (saved === null) rememberPositions(state.positions);
  });
}

/** Forgets everything (tests). */
export function resetPastTopology(): void {
  saved = null;
  known = {};
}
