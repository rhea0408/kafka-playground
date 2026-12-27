/**
 * Rewind benchmark for NFR-2.10 (M4b-T9): how long `createReplay` takes to rebuild 1, 10 and 60
 * sim-minutes of the reference run, three brokers at 25 msg/s (`clusterTopology`: RF 3, 20 + 5
 * msg/s, a two-member group), with a broker kill and restart in the command log. A rebuild in the
 * app is this replay split into 50 ms slices (ADR 0007), so this is its floor.
 *
 * Printed, not asserted tightly: the M4b summary records the numbers. 60 sim-minutes runs only
 * with KP_PERF_LONG=1 (it takes several seconds), so CI stays fast.
 */

import { describe, expect, it } from 'vitest';
import {
  createEngine,
  createReplay,
  type CommandLogEntry,
  type EngineOptions,
} from '../src/index.ts';
import { clusterTopology } from '../src/testing/scenes.ts';

const MINUTE = 60_000;
const LONG = process.env['KP_PERF_LONG'] === '1';

/** The recorded run: kill b1 at 20 s, restart it at 40 s, then run to `minutes`. */
function record(options: EngineOptions, minutes: number): readonly CommandLogEntry[] {
  const engine = createEngine(options);
  engine.runUntil(20_000);
  engine.dispatch({ type: 'KillBroker', id: 'b1' });
  engine.runUntil(40_000);
  engine.dispatch({ type: 'RestartBroker', id: 'b1' });
  engine.runUntil(minutes * MINUTE);
  return engine.commandLog;
}

function median(xs: number[]): number {
  const sorted = [...xs].sort((a, b) => a - b);
  return sorted[Math.floor(sorted.length / 2)] ?? 0;
}

describe('replay benchmark (NFR-2.10)', () => {
  const options: EngineOptions = { seed: 7, topology: clusterTopology };

  for (const minutes of [1, 10, 60]) {
    it.skipIf(minutes === 60 && !LONG)(
      `rebuilds ${String(minutes)} sim-minutes`,
      () => {
        const log = record(options, minutes);
        const runs = minutes === 60 ? 1 : 3;
        const times: number[] = [];
        let events = 0;
        for (let i = 0; i < runs; i++) {
          let n = 0;
          const t0 = performance.now();
          const replay = createReplay(options, log);
          replay.engine.on(() => n++);
          replay.runUntil(minutes * MINUTE);
          times.push(performance.now() - t0);
          events = n;
        }
        const ms = median(times);
        console.log(
          `replay ${String(minutes).padStart(2)} min: ${ms.toFixed(0)} ms (${(ms / minutes).toFixed(0)} ms per sim-minute), ${String(events)} events`,
        );
        // Loose: a regression guard, not the NFR (that is measured in the app, see M4b-summary).
        expect(ms).toBeLessThan(minutes * 2000);
      },
      120_000,
    );
  }
});
