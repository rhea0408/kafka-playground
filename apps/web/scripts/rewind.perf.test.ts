/**
 * Rewind and recorder measurements in the app's host (M4b-T9, NFR-2.9, NFR-2.10). Run them with
 *
 *   KP_PERF=1 pnpm --filter @kp/web exec vitest run scripts/rewind.perf.test.ts
 *
 * (KP_PERF_LONG=1 adds the simulated hour.) Skipped otherwise: they take tens of seconds. Numbers
 * are printed; the M4b summary records them. The host runs in Node here, not in the worker, so
 * every frame is passed through `structuredClone`, as `postMessage` does across the worker boundary.
 *
 * Reference run (NFR-2.10): three brokers, RF 3, 25 msg/s (the engine's `clusterTopology`), with a
 * broker kill and restart in the command log.
 */

import { createEngine } from '@kp/engine';
import type { TopologyInput } from '@kp/schema';
import { setFlagsFromString } from 'node:v8';
import { runInNewContext } from 'node:vm';
import { describe, expect, it } from 'vitest';
import type { SimFrame } from '../src/sim/protocol.ts';
import { RunRecorder, type Keyframe } from '../src/sim/run-recorder.ts';
import { SimHost, type SimHostOptions } from '../src/sim/sim-host.ts';

const PERF = process.env['KP_PERF'] === '1' || process.env['KP_PERF_LONG'] === '1';
const LONG = process.env['KP_PERF_LONG'] === '1';
const MINUTE = 60_000;
/** One frame at 10× speed: 33 ms of wall time is 333 ms of sim time. */
const FRAME_SIM_MS = 333;

/** The engine's `clusterTopology` (packages/engine/src/testing/scenes.ts), the NFR-2.10 run. */
const REFERENCE: TopologyInput = {
  brokers: ['b1', 'b2', 'b3'].map((id) => ({ kind: 'broker' as const, id })),
  topics: [
    { kind: 'topic', id: 'orders', partitions: 3, replicationFactor: 3, minInsyncReplicas: 2 },
    {
      kind: 'topic',
      id: 'audit',
      partitions: 1,
      replicationFactor: 2,
      uncleanLeaderElectionEnable: true,
    },
  ],
  producers: [
    {
      kind: 'producer',
      id: 'p1',
      ratePerSec: 20,
      keyStrategy: { type: 'random', keys: ['D', 'E', 'F'] },
    },
    { kind: 'producer', id: 'p2', ratePerSec: 5, acks: '1' },
  ],
  consumers: [
    { kind: 'consumer', id: 'c1', groupId: 'orders-app', autoOffsetReset: 'earliest' },
    { kind: 'consumer', id: 'c2', groupId: 'orders-app', autoOffsetReset: 'earliest' },
  ],
  connections: [
    { from: 'p1', to: 'orders' },
    { from: 'p2', to: 'audit' },
    { from: 'orders', to: 'c1' },
    { from: 'orders', to: 'c2' },
  ],
};

/** `gc()` without --expose-gc on the command line. */
setFlagsFromString('--expose_gc');
const gc = runInNewContext('gc') as () => void;
const heapMb = (): number => {
  gc();
  gc();
  return process.memoryUsage().heapUsed / 2 ** 20;
};

const quantile = (xs: readonly number[], q: number): number => {
  const sorted = [...xs].sort((a, b) => a - b);
  return sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))] ?? 0;
};
const fmt = (ms: number): string => `${ms.toFixed(1)} ms`;

/** A host on the real clock; rebuild slices yield through setTimeout(0), as in the worker. */
function host(recorder?: SimHostOptions['recorder']): { host: SimHost; frames: SimFrame[] } {
  const frames: SimFrame[] = [];
  const h = new SimHost({
    now: () => performance.now(),
    scheduleTick: () => () => undefined,
    scheduleSlice: (run) => {
      setTimeout(run, 0);
    },
    ...(recorder === undefined ? {} : { recorder }),
  });
  // Every frame crosses the worker boundary in the app: clone it, as postMessage does.
  h.subscribe((frame) => {
    frames.push(structuredClone(frame));
    if (frames.length > 4) frames.shift();
  });
  h.init({ seed: 7, topology: REFERENCE });
  return { host: h, frames };
}

/** Plays `minutes` of the reference run frame by frame (10×), with the kill and restart. */
function play(h: SimHost, minutes: number, onMinute?: (minute: number) => void): number[] {
  const times: number[] = [];
  const end = minutes * MINUTE;
  let killed = false;
  let restarted = false;
  let nextMinute = MINUTE;
  while (h.status().t < end) {
    const t = h.status().t;
    if (!killed && t >= 20_000) {
      h.dispatch({ type: 'KillBroker', id: 'b1' });
      killed = true;
    }
    if (!restarted && t >= 40_000) {
      h.dispatch({ type: 'RestartBroker', id: 'b1' });
      restarted = true;
    }
    const t0 = performance.now();
    h.stepBy(Math.min(FRAME_SIM_MS, end - t));
    times.push(performance.now() - t0);
    if (onMinute !== undefined && h.status().t >= nextMinute) {
      onMinute(nextMinute / MINUTE);
      nextMinute += MINUTE;
    }
  }
  return times;
}

describe.skipIf(!PERF)('rewind and recorder measurements (NFR-2.9, NFR-2.10)', () => {
  it('recording costs little per live frame (3-broker scene, 10×)', () => {
    const minutes = 10;
    const off = play(host({ keyframeIntervalMs: 1e12, lagIntervalMs: 1e12 }).host, minutes);
    const on = play(host().host, minutes);
    const line = (name: string, xs: number[]) =>
      `${name}: median ${fmt(quantile(xs, 0.5))}, p95 ${fmt(quantile(xs, 0.95))}, max ${fmt(Math.max(...xs))}, total ${(xs.reduce((a, b) => a + b, 0) / 1000).toFixed(2)} s`;
    console.log(`live frames (${String(on.length)} × ${String(FRAME_SIM_MS)} sim-ms)`);
    console.log(`  ${line('without recorder', off)}`);
    console.log(`  ${line('with recorder   ', on)}`);
    expect(quantile(on, 0.5)).toBeLessThan(33);
  }, 300_000);

  it('keyframe memory for 10 and 60 sim-minutes', () => {
    for (const minutes of LONG ? [10, 60] : [10]) {
      const engine = createEngine({ seed: 7, topology: REFERENCE });
      const recorder = new RunRecorder();
      const before = heapMb();
      for (let t = 0; t <= minutes * MINUTE; t = recorder.nextBoundary(engine.now())) {
        engine.runUntil(t);
        recorder.record(t, () => engine.getSnapshot());
      }
      const keyframes: Keyframe[] = [];
      for (let t = 0; t <= minutes * MINUTE; t += 1000) {
        const k = recorder.keyframeAt(t);
        if (k !== undefined && keyframes.at(-1) !== k) keyframes.push(k);
      }
      const json = keyframes.reduce((n, k) => n + JSON.stringify(k.snapshot).length, 0);
      const heap = heapMb() - before;
      console.log(
        `keyframes ${String(minutes)} min: ${String(keyframes.length)} kept, ${(json / 2 ** 20).toFixed(1)} MB as JSON, heap +${heap.toFixed(1)} MB (engine included), ${String(recorder.lagSamples.length)} lag samples`,
      );
      expect(keyframes.length).toBeLessThanOrEqual(600);
    }
  }, 300_000);

  it('preview latency and rebuild time after 10 sim-minutes', async () => {
    const { host: h, frames } = host();
    play(h, 10);
    const liveT = h.status().t;

    // Previews: a keyframe, a full frame, a structured clone. 20 times along the run.
    const previews: number[] = [];
    let seed = 1;
    for (let i = 0; i < 20; i++) {
      seed = (seed * 48_271) % 2_147_483_647;
      const t = Math.floor((seed / 2_147_483_647) * (liveT - 1000));
      const t0 = performance.now();
      expect(h.preview(t)).toEqual({ ok: true });
      previews.push(performance.now() - t0);
    }
    const last = frames.at(-1);
    const bytes = last === undefined ? 0 : JSON.stringify(last).length;
    console.log(
      `preview: median ${fmt(quantile(previews, 0.5))}, max ${fmt(Math.max(...previews))} (target 100 ms); full frame ≈ ${(bytes / 1024).toFixed(0)} kB as JSON`,
    );
    expect(quantile(previews, 0.5)).toBeLessThan(100);

    // Rebuilds: from the start to late, middle and early moments, then a short step forward,
    // which reuses the view engine.
    const settle = async (t: number): Promise<number> => {
      const t0 = performance.now();
      expect(await h.rewindTo({ t })).toEqual({ ok: true });
      return performance.now() - t0;
    };
    h.backToLive();
    const late = await settle(liveT - 30_000);
    h.backToLive();
    const middle = await settle(Math.floor(liveT / 2));
    const forward = await settle(Math.floor(liveT / 2) + 60_000);
    h.backToLive();
    const early = await settle(30_000);
    console.log(
      `rebuild after a 10-minute run: to 9:30 ${fmt(late)}, to 5:00 ${fmt(middle)}, 5:00 → 6:00 ${fmt(forward)}, to 0:30 ${fmt(early)} (target 1,500 ms)`,
    );
    expect(late).toBeLessThan(1500);
  }, 300_000);

  it.skipIf(!LONG)(
    'a simulated hour at 10×: memory stays bounded (NFR-2.9)',
    () => {
      const { host: h } = host();
      const heap: string[] = [];
      const start = heapMb();
      play(h, 60, (minute) => {
        if (minute % 10 === 0)
          heap.push(`${String(minute)} min +${(heapMb() - start).toFixed(1)} MB`);
      });
      console.log(`hour at 10× (heap after GC, host + engine): ${heap.join(', ')}`);

      // For comparison: the engine alone over the same hour (its partition logs hold every record).
      const engine = createEngine({ seed: 7, topology: REFERENCE });
      const base = heapMb();
      const engineHeap: string[] = [];
      for (let m = 10; m <= 60; m += 10) {
        engine.runUntil(m * MINUTE);
        engineHeap.push(`${String(m)} min +${(heapMb() - base).toFixed(1)} MB`);
      }
      console.log(`engine alone: ${engineHeap.join(', ')}`);
    },
    600_000,
  );
});
