import { createEngine, type EngineSnapshot } from '@kp/engine';
import type { TopologyInput } from '@kp/schema';
import { describe, expect, it } from 'vitest';
import { lagSample, RunRecorder } from './run-recorder.ts';

const topology: TopologyInput = {
  brokers: [{ kind: 'broker', id: 'b1' }],
  topics: [{ kind: 'topic', id: 'orders', partitions: 2 }],
  producers: [{ kind: 'producer', id: 'p1', ratePerSec: 10 }],
  consumers: [{ kind: 'consumer', id: 'c1', groupId: 'g', processingTimeMs: 200 }],
  connections: [
    { from: 'p1', to: 'orders' },
    { from: 'orders', to: 'c1' },
  ],
};

/** A stand-in snapshot at time t; the recorder only reads `t` and `groups`. */
const fake = (t: number): EngineSnapshot => ({ t, groups: [] }) as unknown as EngineSnapshot;

/** Drives a recorder the way the host does: stop at every boundary up to `until`. */
function drive(recorder: RunRecorder, from: number, until: number) {
  for (let b = recorder.nextBoundary(from); b <= until; b = recorder.nextBoundary(b)) {
    recorder.record(b, () => fake(b));
  }
}

describe('RunRecorder', () => {
  it('records keyframes every 1000 ms and lag samples every 500 ms, from t = 0', () => {
    const recorder = new RunRecorder();
    drive(recorder, 0, 3000);
    expect(recorder.keyframes.map((k) => k.t)).toEqual([0, 1000, 2000, 3000]);
    expect(recorder.lagSamples.map((s) => s.t)).toEqual([0, 500, 1000, 1500, 2000, 2500, 3000]);
    expect(recorder.takeNewLagSamples()).toHaveLength(7);
    expect(recorder.takeNewLagSamples()).toEqual([]);
  });

  it('a boundary reached mid-instant is still ahead; one already recorded is not', () => {
    const recorder = new RunRecorder();
    recorder.record(0, () => fake(0));
    expect(recorder.nextBoundary(500)).toBe(500); // at 500, not yet recorded
    recorder.record(500, () => fake(500));
    expect(recorder.nextBoundary(500)).toBe(1000);
    // A single step jumped over 1000 and 1500: those are skipped, not recorded late.
    expect(recorder.nextBoundary(1700)).toBe(2000);
  });

  it('asks for a snapshot only when something is due', () => {
    const recorder = new RunRecorder();
    let calls = 0;
    recorder.record(0, () => {
      calls++;
      return fake(0);
    });
    recorder.record(0, () => {
      calls++;
      return fake(0);
    });
    recorder.record(250, () => {
      calls++;
      return fake(250);
    });
    expect(calls).toBe(1);
    expect(recorder.isDue(500)).toBe(true);
    expect(recorder.isDue(499)).toBe(false);
  });

  it('thinning keeps the first and the newest sample and doubles the interval', () => {
    const recorder = new RunRecorder({ maxKeyframes: 10, maxLagSamples: 10 });
    drive(recorder, 0, 9000); // the 10th keyframe (t = 9000) fills it
    const kept = recorder.keyframes.map((k) => k.t);
    expect(kept[0]).toBe(0);
    expect(kept.at(-1)).toBe(9000);
    expect(kept.length).toBeLessThan(10);
    expect(recorder.keyframeIntervalMs).toBe(2000);
    drive(recorder, 9000, 12_000);
    expect(recorder.keyframes.map((k) => k.t).filter((t) => t > 9000)).toEqual([10_000, 12_000]);
  });

  it('a simulated hour stays under the limits, with both ends kept', () => {
    const recorder = new RunRecorder();
    drive(recorder, 0, 3_600_000);
    expect(recorder.keyframes.length).toBeLessThan(600);
    expect(recorder.lagSamples.length).toBeLessThan(2400);
    expect(recorder.keyframes[0]?.t).toBe(0);
    expect(recorder.keyframes.at(-1)?.t).toBe(3_600_000);
    expect(recorder.lagSamples.at(-1)?.t).toBe(3_600_000);
    // Samples stay in order and no gap is wider than the current interval.
    const ts = recorder.keyframes.map((k) => k.t);
    for (let i = 1; i < ts.length; i++) {
      expect((ts[i] ?? 0) - (ts[i - 1] ?? 0)).toBeGreaterThan(0);
      expect((ts[i] ?? 0) - (ts[i - 1] ?? 0)).toBeLessThanOrEqual(recorder.keyframeIntervalMs);
    }
  });

  it('keyframeAt finds the newest keyframe at or before t', () => {
    const recorder = new RunRecorder();
    drive(recorder, 0, 5000);
    expect(recorder.keyframeAt(0)?.t).toBe(0);
    expect(recorder.keyframeAt(2999)?.t).toBe(2000);
    expect(recorder.keyframeAt(3000)?.t).toBe(3000);
    expect(recorder.keyframeAt(99_999)?.t).toBe(5000);
    expect(new RunRecorder().keyframeAt(10)).toBeUndefined();
  });

  it('a branch leaves no later samples, and recording goes on from there', () => {
    const recorder = new RunRecorder();
    drive(recorder, 0, 5000);
    recorder.truncateAfter(2999);
    expect(recorder.keyframes.at(-1)?.t).toBe(2000);
    expect(recorder.lagSamples.at(-1)?.t).toBe(2500);
    expect(recorder.takeNewLagSamples().every((s) => s.t <= 2999)).toBe(true);
    expect(recorder.nextBoundary(2999)).toBe(3000);
    drive(recorder, 2999, 4000);
    expect(recorder.keyframes.map((k) => k.t)).toEqual([0, 1000, 2000, 3000, 4000]);
  });

  it('clear starts over', () => {
    const recorder = new RunRecorder({ maxKeyframes: 4 });
    drive(recorder, 0, 10_000);
    recorder.clear();
    expect(recorder.keyframes).toEqual([]);
    expect(recorder.keyframeIntervalMs).toBe(1000);
    expect(recorder.nextBoundary(0)).toBe(0);
  });

  it('lag samples copy each group’s total, uncommitted count and partition count', () => {
    const engine = createEngine({ seed: 3, topology });
    engine.runUntil(12_000);
    const snapshot = engine.getSnapshot();
    const sample = lagSample(snapshot);
    expect(sample.t).toBe(12_000);
    const group = snapshot.groups.find((g) => g.groupId === 'g');
    expect(sample.groups).toEqual([
      {
        groupId: 'g',
        totalLag: group?.totalLag,
        uncommitted: group?.uncommitted,
        partitions: 2,
      },
    ]);
  });
});
