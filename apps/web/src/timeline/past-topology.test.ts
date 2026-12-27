import { beforeEach, describe, expect, it } from 'vitest';
import { createActions } from '../actions/actions.ts';
import { SimHost } from '../sim/sim-host.ts';
import { applySimFrame, resetSimStore, useSimStore } from '../stores/sim-store.ts';
import {
  resetTopologyStore,
  useTopologyStore,
  type TopologyState,
} from '../stores/topology-store.ts';
import { resetUiStore } from '../stores/ui-store.ts';
import {
  applyTopologyFrame,
  resetPastTopology,
  restoreLiveTopology,
  showsPastTopology,
  topologyFromSnapshot,
  watchLivePositions,
} from './past-topology.ts';

/** A paused in-process host whose frames feed simStore and the past topology, as bootstrap does. */
function setup() {
  resetTopologyStore();
  resetSimStore();
  resetUiStore();
  resetPastTopology();
  const host = new SimHost({ now: () => 0, scheduleTick: () => () => undefined });
  host.subscribe((frame) => {
    applySimFrame(frame);
    applyTopologyFrame(frame);
  });
  const stop = watchLivePositions();
  const actions = createActions({ sim: host, seed: 7 });
  return { host, actions, stop };
}

const topology = (): TopologyState => useTopologyStore.getState();
const ids = (): string[] =>
  topology()
    .components.map((c) => c.id)
    .sort();
const okAll = (results: { ok: boolean }[]) => {
  for (const r of results) expect(r).toMatchObject({ ok: true });
};

/** b1, topic t1 (at 300,40), producer p1 → t1 → consumer c1, run 3 s. */
async function build(s: ReturnType<typeof setup>) {
  const { actions, host } = s;
  okAll([await actions.init()]);
  okAll([
    await actions.addComponent('topic', { x: 300, y: 40 }, { id: 't1' }),
    await actions.addComponent('producer', { x: 40, y: 200 }, { id: 'p1' }),
    await actions.addComponent('consumer', { x: 560, y: 200 }, { id: 'c1', groupId: 'g1' }),
  ]);
  okAll([await actions.connect('p1', 't1'), await actions.connect('t1', 'c1')]);
  okAll([host.stepBy(3000)]);
}

describe('past topology (M4b-T6)', () => {
  beforeEach(() => {
    resetPastTopology();
  });

  it('rewinding before an added consumer and a removed topic shows the original canvas, in place', async () => {
    const s = setup();
    await build(s);
    const original = topology();
    // Move t1 while paused (no frame): its last position must still be known.
    s.actions.moveNode('t1', { x: 320, y: 60 });
    // A group node's own position (scenes set one) comes back too.
    useTopologyStore.setState({
      positions: { ...topology().positions, 'group:g1': { x: 600, y: 180 } },
    });
    const before = topology();

    // Later: a second consumer is added and the topic is removed.
    okAll([await s.actions.addComponent('consumer', { x: 560, y: 320 }, { id: 'c2' })]);
    okAll([s.host.stepBy(1000)]);
    okAll([await s.actions.removeComponent('t1')]);
    okAll([s.host.stepBy(1000)]);
    const live = topology();
    expect(ids()).toEqual(['b1', 'c1', 'c2', 'p1']);

    // Back to 2 s: t1 and its connections are back where they were, c2 isn't there yet.
    okAll([await s.actions.rewindTo({ t: 2000 })]);
    expect(useSimStore.getState().mode).toBe('past');
    expect(showsPastTopology()).toBe(true);
    expect(ids()).toEqual(['b1', 'c1', 'p1', 't1']);
    expect(topology().positions).toEqual(before.positions);
    expect(topology().positions.t1).toEqual({ x: 320, y: 60 });
    expect(new Set(topology().connections.map((c) => `${c.from}>${c.to}`))).toEqual(
      new Set(original.connections.map((c) => `${c.from}>${c.to}`)),
    );
    expect(topology().components.find((c) => c.id === 't1')).toEqual(
      original.components.find((c) => c.id === 't1'),
    );

    // Back to live: exactly the live canvas.
    await s.actions.backToLive();
    expect(useSimStore.getState().mode).toBe('live');
    expect(showsPastTopology()).toBe(false);
    expect(topology()).toBe(live);
    s.stop();
  });

  it('watching the past follows the snapshot, and reaching the live end restores the canvas', async () => {
    const s = setup();
    await build(s);
    okAll([await s.actions.addComponent('consumer', { x: 560, y: 320 }, { id: 'c2' })]);
    okAll([s.host.stepBy(1000)]);
    const live = topology();

    // c2 was added at 3 s: at 2.5 s it isn't there yet.
    okAll([await s.actions.rewindTo({ t: 2500 })]);
    expect(ids()).not.toContain('c2');
    okAll([s.host.stepBy(700)]);
    expect(useSimStore.getState().mode).toBe('past');
    expect(ids()).toContain('c2');
    expect(topology().positions.c2).toEqual({ x: 560, y: 320 });

    // …to the live end: the host returns to live and the saved canvas comes back.
    okAll([s.host.stepBy(5000)]);
    expect(useSimStore.getState().mode).toBe('live');
    expect(topology()).toBe(live);
    s.stop();
  });

  it('continue from here keeps the past topology as the live canvas', async () => {
    const s = setup();
    await build(s);
    okAll([await s.actions.removeComponent('c1')]);
    okAll([s.host.stepBy(1000)]);

    okAll([await s.actions.rewindTo({ t: 2000 })]);
    expect(ids()).toContain('c1');
    okAll([await s.actions.continueFromHere()]);
    expect(useSimStore.getState().mode).toBe('live');
    expect(showsPastTopology()).toBe(false);
    expect(ids()).toEqual(['b1', 'c1', 'p1', 't1']);
    // Edits work again and land on the branch.
    okAll([await s.actions.updateConfig('t1', { partitions: 4 })]);
    expect(topology().components.find((c) => c.id === 't1')).toMatchObject({ partitions: 4 });
    s.stop();
  });

  it('reset in the past starts again from the live canvas', async () => {
    const s = setup();
    await build(s);
    okAll([await s.actions.addComponent('consumer', { x: 560, y: 320 }, { id: 'c2' })]);
    okAll([s.host.stepBy(1000)]);
    const live = topology();

    okAll([await s.actions.rewindTo({ t: 1000 })]);
    expect(ids()).not.toContain('c2');
    okAll([await s.actions.reset()]);
    expect(useSimStore.getState().mode).toBe('live');
    expect(useSimStore.getState().t).toBe(0);
    expect(topology()).toEqual(live);
    expect(useSimStore.getState().snapshot?.consumers.map((c) => c.config.id)).toContain('c2');
    s.stop();
  });

  it('a scene loaded in the past replaces the live canvas (restore first, then the scene)', async () => {
    const s = setup();
    await build(s);
    okAll([await s.actions.rewindTo({ t: 1000 })]);
    restoreLiveTopology();
    resetTopologyStore();
    okAll([await s.actions.reset()]);
    expect(ids()).toEqual(['b1']);
    expect(useSimStore.getState().snapshot?.topics.filter((t) => t.config.id === 't1')).toEqual([]);
    s.stop();
  });

  it('topologyFromSnapshot: configs and connections from the snapshot, known positions', async () => {
    const s = setup();
    await build(s);
    const snapshot = useSimStore.getState().snapshot;
    if (snapshot === null) throw new Error('no snapshot');
    const built = topologyFromSnapshot(
      snapshot,
      { t1: { x: 1, y: 2 }, 'group:g1': { x: 5, y: 6 }, 'group:gone': { x: 7, y: 8 } },
      20,
    );
    // A group node keeps its own position; groups not in the snapshot are left out.
    expect(built.positions['group:g1']).toEqual({ x: 5, y: 6 });
    expect(built.positions['group:gone']).toBeUndefined();
    expect(built.components.map((c) => c.id).sort()).toEqual(ids());
    expect(built.positions.t1).toEqual({ x: 1, y: 2 });
    // Unknown positions get a spot of their own, not (0, 0) on top of each other.
    expect(new Set(built.components.map((c) => JSON.stringify(built.positions[c.id]))).size).toBe(
      built.components.length,
    );
    expect(built.networkDelayMs).toBe(20);
    s.stop();
  });
});
