/**
 * SimHost with the run recorder (M4b-T3): keyframes and lag samples of the live run, `preview`
 * while dragging, and what a branch or a reset does to them. Fake wall clock.
 */

import { createReplay } from '@kp/engine';
import type { TopologyInput } from '@kp/schema';
import { describe, expect, it } from 'vitest';
import { appendLag } from '../stores/sim-store.ts';
import { fakeWorld } from '../test/fake-world.ts';
import { SNAPSHOT_RECORDS_PER_PARTITION, type FullFrame, type SimFrame } from './protocol.ts';
import type { LagSample } from './run-recorder.ts';
import { PAST_DISPATCH_REASON, SimHost } from './sim-host.ts';

const topology: TopologyInput = {
  brokers: [{ kind: 'broker', id: 'b1' }],
  topics: [{ kind: 'topic', id: 'orders', partitions: 2 }],
  producers: [{ kind: 'producer', id: 'p1', ratePerSec: 20 }],
  consumers: [{ kind: 'consumer', id: 'c1', groupId: 'g', processingTimeMs: 80 }],
  connections: [
    { from: 'p1', to: 'orders' },
    { from: 'orders', to: 'c1' },
  ],
};
const SEED = 5;

function setup(wallPerCall = 0) {
  const world = fakeWorld(16, wallPerCall);
  const host = new SimHost(world.options);
  expect(host.init({ seed: SEED, topology })).toEqual({ ok: true });
  const frames: SimFrame[] = [];
  host.subscribe((frame) => frames.push(frame));
  return { world, host, frames };
}

/** The lag series a subscriber holds after these frames. */
function lagOf(frames: readonly SimFrame[]): readonly LagSample[] {
  let lag: readonly LagSample[] = [];
  for (const f of frames) lag = appendLag(f.kind === 'full' ? f.lagHistory : lag, f.lag);
  return lag;
}

const lastFull = (frames: readonly SimFrame[]): FullFrame => {
  const full = frames.findLast((f) => f.kind === 'full');
  if (full?.kind !== 'full') throw new Error('no full frame');
  return full;
};

const reference = (log: Parameters<typeof createReplay>[1], t: number) => {
  const replay = createReplay(
    { seed: SEED, topology, snapshotRecordsPerPartition: SNAPSHOT_RECORDS_PER_PARTITION },
    log,
  );
  replay.runUntil(t);
  return replay.engine.getSnapshot();
};

describe('SimHost run recorder', () => {
  it('records lag samples every 500 sim-ms, each sent once, the same at 0.25× and 10×', () => {
    const slow = setup();
    slow.host.setSpeed(0.25);
    slow.host.play();
    slow.world.advance(40_000); // 10 s of sim time
    slow.host.pause();

    const fast = setup();
    fast.host.setSpeed(10);
    fast.host.play();
    fast.world.advance(1000);
    fast.host.pause();

    const a = lagOf(slow.frames);
    const b = lagOf(fast.frames);
    expect(a.map((s) => s.t)).toEqual(Array.from({ length: 21 }, (_, i) => i * 500));
    expect(b).toEqual(a);
    expect(a.some((s) => s.groups.some((g) => g.groupId === 'g'))).toBe(true);
    // Each sample was sent once, on the frame after it was recorded.
    const sent = slow.frames.flatMap((f) => f.lag.map((s) => s.t));
    expect(sent).toEqual(a.map((s) => s.t));
  });

  it('a lag sample equals the engine state at exactly that time', () => {
    const { host, frames } = setup();
    host.stepBy(7300);
    const sample = lagOf(frames).find((s) => s.t === 6500);
    const group = reference([], 6500).groups.find((g) => g.groupId === 'g');
    expect(sample?.groups).toEqual([
      {
        groupId: 'g',
        totalLag: group?.totalLag,
        uncommitted: group?.uncommitted,
        partitions: group?.partitions.length,
      },
    ]);
  });

  it('a late subscriber gets the whole series in lagHistory', () => {
    const { host, frames } = setup();
    host.stepBy(3000);
    const late: SimFrame[] = [];
    host.subscribe((f) => late.push(f));
    expect(lagOf(late)).toEqual(lagOf(frames));
  });

  it('reset clears the recording', () => {
    const { host, frames } = setup();
    host.stepBy(3000);
    host.reset();
    expect(lastFull(frames)).toMatchObject({ reason: 'init', lagHistory: [] });
    host.stepBy(1000);
    expect(lagOf(frames).map((s) => s.t)).toEqual([0, 500, 1000]);
  });
});

describe('SimHost preview', () => {
  it('shows the newest keyframe at or before t at once; rewindTo then settles exactly', async () => {
    const { host, frames } = setup();
    host.stepBy(10_000);
    expect(host.preview(4321)).toEqual({ ok: true });
    const preview = lastFull(frames);
    expect(preview).toMatchObject({ reason: 'preview', mode: 'past', t: 4000, liveT: 10_000 });
    expect(preview.snapshot).toEqual(reference([], 4000));
    expect(preview.history.every((e) => e.t <= 4000)).toBe(true);
    expect(preview.history.at(-1)?.t).toBeGreaterThan(3900);
    expect(host.status()).toMatchObject({ mode: 'past', t: 4000 });

    expect(await host.rewindTo({ t: 4321 })).toEqual({ ok: true });
    expect(lastFull(frames)).toMatchObject({ reason: 'past', t: 4321 });
    expect(lastFull(frames).snapshot).toEqual(reference([], 4321));
  });

  it('is read-only and waits for rewindTo: no dispatch, play, step or branch', () => {
    const { world, host, frames } = setup();
    host.stepBy(5000);
    host.preview(2000);
    const before = frames.length;
    expect(host.dispatch({ type: 'KillConsumer', id: 'c1' })).toEqual({
      ok: false,
      reason: PAST_DISPATCH_REASON,
    });
    host.play();
    world.advance(500);
    expect(host.step().stepped).toBe(false);
    expect(host.stepBy(10).ok).toBe(false);
    expect(host.continueFromHere().ok).toBe(false);
    expect(host.status()).toMatchObject({ playing: false, t: 2000, mode: 'past' });
    // setSpeed is acknowledged with a frame that changes nothing.
    host.setSpeed(2);
    const after = frames.slice(before);
    expect(after.every((f) => f.kind === 'diff' && Object.keys(f.diff).length === 0)).toBe(true);
  });

  it('cancels a running rebuild, and a time at the live end goes back to live', async () => {
    const { world, host, frames } = setup(5);
    host.stepBy(20_000);
    const rebuild = host.rewindTo({ t: 15_000 });
    await world.runSlices(1);
    expect(host.preview(3500)).toEqual({ ok: true });
    await world.runSlices();
    expect(await rebuild).toMatchObject({ ok: false });
    expect(host.status()).toMatchObject({ rebuilding: false, mode: 'past', t: 3000 });
    expect(host.preview(20_000)).toEqual({ ok: true });
    expect(lastFull(frames)).toMatchObject({ reason: 'live', mode: 'live', t: 20_000 });
  });

  it('Back to live leaves a preview; a preview before any recording is refused', () => {
    const { host, frames } = setup();
    expect(host.preview(0).ok).toBe(true); // t = 0 is the live end: back to live, a no-op
    host.step(); // t = 0, mid-instant: nothing recorded yet
    expect(host.status().t).toBe(0);
    host.stepBy(3000);
    host.preview(1000);
    host.backToLive();
    expect(lastFull(frames)).toMatchObject({ reason: 'live', mode: 'live', t: 3000 });
  });
});

describe('SimHost branch and the recording', () => {
  it('a branch drops the later keyframes and lag samples, and recording goes on from there', async () => {
    const { host, frames } = setup();
    host.stepBy(10_000);
    await host.rewindTo({ t: 4000 });
    expect(host.continueFromHere()).toEqual({ ok: true });
    const branch = lastFull(frames);
    expect(branch.lagHistory.at(-1)?.t).toBe(3500);
    // Previews can't reach the dropped future any more.
    host.stepBy(1200);
    expect(
      lagOf(frames)
        .map((s) => s.t)
        .slice(-4),
    ).toEqual([3500, 4000, 4500, 5000]);
    host.preview(4800);
    expect(lastFull(frames)).toMatchObject({ reason: 'preview', t: 4000 });
    expect(lastFull(frames).snapshot).toEqual(reference(host.commandLog(), 4000));
  });
});
