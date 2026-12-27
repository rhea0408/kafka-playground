import type { TopologyInput } from '@kp/schema';
import { beforeEach, describe, expect, it } from 'vitest';
import type { SimFrame } from '../sim/protocol.ts';
import { SimHost } from '../sim/sim-host.ts';
import { fakeWorld } from '../test/fake-world.ts';
import { applyMarkerFrame, resetMarkerStore, useMarkerStore } from './marker-store.ts';

const topology: TopologyInput = {
  brokers: ['b1', 'b2', 'b3'].map((id) => ({ kind: 'broker' as const, id })),
  topics: [
    { kind: 'topic', id: 'orders', partitions: 3, replicationFactor: 3, minInsyncReplicas: 2 },
  ],
  producers: [{ kind: 'producer', id: 'p1', ratePerSec: 10 }],
  consumers: [{ kind: 'consumer', id: 'c1', groupId: 'g' }],
  connections: [
    { from: 'p1', to: 'orders' },
    { from: 'orders', to: 'c1' },
  ],
};

function setup() {
  const world = fakeWorld();
  const host = new SimHost(world.options);
  const frames: SimFrame[] = [];
  host.subscribe((frame) => {
    frames.push(frame);
    applyMarkerFrame(frame);
  });
  host.init({ seed: 3, topology });
  return { world, host, frames };
}

const labels = () => useMarkerStore.getState().markers.map((m) => m.label);

beforeEach(() => {
  resetMarkerStore();
});

describe('markerStore', () => {
  it('collects markers from live frames: crash, fence, leader moves, in order', () => {
    const { host } = setup();
    host.stepBy(5000);
    host.dispatch({ type: 'KillBroker', id: 'b1' });
    host.stepBy(15_000);
    const all = labels();
    const crashed = all.indexOf('b1 crashed');
    const fenced = all.indexOf('b1 fenced');
    const leader = all.findIndex((l) => / leader b1 → /.test(l));
    expect(crashed).toBeGreaterThanOrEqual(0);
    expect(fenced).toBeGreaterThan(crashed);
    expect(leader).toBeGreaterThan(fenced);
    expect(useMarkerStore.getState().markers.some((m) => m.internal)).toBe(true);
  });

  it('watching the past adds nothing; back to live keeps the markers', async () => {
    const { world, host } = setup();
    host.stepBy(5000);
    host.dispatch({ type: 'KillBroker', id: 'b1' });
    host.stepBy(15_000);
    const before = useMarkerStore.getState().markers;
    await host.rewindTo({ t: 2000 });
    host.setSpeed(10);
    host.play();
    world.advance(3000); // to the live end
    expect(host.status().mode).toBe('live');
    expect(useMarkerStore.getState().markers).toEqual(before);
  });

  it('a branch removes the markers of the dropped future', async () => {
    const { host } = setup();
    host.stepBy(5000);
    host.dispatch({ type: 'KillBroker', id: 'b1' });
    host.stepBy(15_000);
    await host.rewindTo({ beforeCommand: 0 });
    host.continueFromHere();
    expect(labels()).not.toContain('b1 crashed');
    host.dispatch({ type: 'KillBroker', id: 'b2' });
    host.stepBy(1000);
    expect(labels()).toContain('b2 crashed');
    expect(labels()).not.toContain('b1 crashed');
  });

  it('reset clears; a late subscriber rebuilds from history', () => {
    const { host } = setup();
    host.dispatch({ type: 'KillBroker', id: 'b1' });
    host.stepBy(1000);
    expect(labels()).toContain('b1 crashed');
    resetMarkerStore();
    host.subscribe(applyMarkerFrame);
    expect(labels()).toContain('b1 crashed');
    host.reset();
    expect(labels()).toEqual([]);
  });
});
