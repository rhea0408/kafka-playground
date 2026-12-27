/**
 * A fake wall clock, tick scheduler and slice scheduler for SimHost tests (test-only). `advance`
 * moves time and fires due ticks in order. Rebuild slices (M4b) wait in a queue until
 * `runSlices` runs them; `wallPerCall` makes every `now()` call cost wall time, so a rebuild
 * really splits into slices.
 */

import type { SimHostOptions } from '../sim/sim-host.ts';

export function fakeWorld(tickMs = 16, wallPerCall = 0) {
  let wall = 0;
  let pending: (() => void) | null = null;
  let dueAt = 0;
  const slices: (() => void)[] = [];
  const options: SimHostOptions = {
    now: () => {
      wall += wallPerCall;
      return wall;
    },
    scheduleTick: (tick) => {
      if (pending !== null) throw new Error('two ticks scheduled at once');
      pending = tick;
      dueAt = wall + tickMs;
      return () => {
        if (pending === tick) pending = null;
      };
    },
    scheduleSlice: (run) => {
      slices.push(run);
    },
  };
  return {
    options,
    now: () => wall,
    hasTick: () => pending !== null,
    /** Moves the wall clock by `ms`, running every tick that falls due on the way. */
    advance(ms: number): void {
      const end = wall + ms;
      while (pending !== null && dueAt <= end) {
        wall = dueAt;
        const tick = pending;
        pending = null;
        tick();
      }
      wall = Math.max(wall, end);
    },
    pendingSlices: () => slices.length,
    /** Runs up to `max` queued slices (each may queue the next), letting promises settle. */
    async runSlices(max = Number.POSITIVE_INFINITY): Promise<number> {
      let ran = 0;
      for (;;) {
        // Let the rebuild's continuation run and queue its next slice.
        await new Promise((resolve) => setTimeout(resolve, 0));
        const run = slices.shift();
        if (run === undefined || ran >= max) {
          if (run !== undefined) slices.unshift(run);
          return ran;
        }
        run();
        ran++;
      }
    },
  };
}
