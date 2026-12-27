/**
 * Rewind is exact (M4b-T1, architecture §4.7, ADR 0007): replaying a run's command log to any time
 * the original run passed through gives the same snapshot and the same events as the original had
 * at that time. Checked at two kinds of points during random runs:
 * - after each `runUntil(t)` of the original, against `replay.runUntil(t)` (only where no later
 *   command shares that millisecond: `replay.runUntil(t)` would apply it too);
 * - just before each logged command, against `replay.runToCommand(i)`.
 * One replay visits the points in order, so many small advances are covered as well.
 */

import type { TopologyInput } from '@kp/schema';
import fc from 'fast-check';
import { describe, expect, it } from 'vitest';
import { createEngine, createReplay } from './engine.ts';
import { createEventHasher } from './events/hash.ts';
import { stepsArb, topologyArb, type Step } from './testing/arbitraries.ts';
import { runsFromEnv } from './testing/runs.ts';

const seedArb = fc.integer({ min: 0, max: 0xffffffff });
/** KP_REPLAY_RUNS, default 60; the nightly job runs more. */
const NUM_RUNS = runsFromEnv('KP_REPLAY_RUNS', 60);

type Point =
  | { readonly kind: 'time'; readonly t: number; readonly snapshot: string; readonly hash: string }
  | {
      readonly kind: 'command';
      readonly index: number;
      readonly snapshot: string;
      readonly hash: string;
    };

/** Runs the scenario and records the comparison points. */
function record(seed: number, topology: TopologyInput, steps: readonly Step[]) {
  const engine = createEngine({ seed, topology });
  const hasher = createEventHasher();
  let count = 0;
  engine.on((e) => {
    hasher.add(e);
    count++;
  });
  const points: (Point & { readonly commandsBefore: number })[] = [];
  const here = () => ({
    snapshot: JSON.stringify(engine.getSnapshot()),
    hash: `${hasher.digest()}/${String(count)}`,
  });
  for (const step of steps) {
    if (step.kind === 'advance') {
      engine.runUntil(engine.now() + step.ms);
      points.push({
        kind: 'time',
        t: engine.now(),
        commandsBefore: engine.commandLog.length,
        ...here(),
      });
    } else {
      const before = { commandsBefore: engine.commandLog.length, ...here() };
      engine.dispatch(step.command);
      // Rejected and no-op commands aren't logged; only logged ones are replay targets.
      if (engine.commandLog.length > before.commandsBefore) {
        points.push({ kind: 'command', index: before.commandsBefore, ...before });
      }
    }
  }
  const log = engine.commandLog;
  // A time point is a valid runUntil target only if no later command shares its millisecond.
  const valid = points.filter(
    (p) => p.kind === 'command' || (log[p.commandsBefore]?.t ?? Infinity) > p.t,
  );
  return { log, points: valid };
}

function checkReplay(seed: number, topology: TopologyInput, steps: readonly Step[]): number {
  const { log, points } = record(seed, topology, steps);
  const replay = createReplay({ seed, topology }, log);
  const hasher = createEventHasher();
  let count = 0;
  replay.engine.on((e) => {
    hasher.add(e);
    count++;
  });
  for (const point of points) {
    if (point.kind === 'time') replay.runUntil(point.t);
    else replay.runToCommand(point.index);
    expect(`${hasher.digest()}/${String(count)}`).toBe(point.hash);
    expect(JSON.stringify(replay.engine.getSnapshot())).toBe(point.snapshot);
  }
  return points.length;
}

/** Three brokers, RF 3, a group of two: kills, stops and restarts at random times. */
const clusterTopology: TopologyInput = {
  brokers: ['b1', 'b2', 'b3'].map((id) => ({ kind: 'broker' as const, id })),
  topics: [
    { kind: 'topic', id: 'orders', partitions: 3, replicationFactor: 3, minInsyncReplicas: 2 },
  ],
  producers: [
    {
      kind: 'producer',
      id: 'p1',
      ratePerSec: 20,
      keyStrategy: { type: 'random', keys: ['A', 'B', 'C', 'D'] },
    },
  ],
  consumers: [
    { kind: 'consumer', id: 'c1', groupId: 'g', processingTimeMs: 5 },
    { kind: 'consumer', id: 'c2', groupId: 'g', processingTimeMs: 5 },
  ],
  connections: [
    { from: 'p1', to: 'orders' },
    { from: 'orders', to: 'c1' },
    { from: 'orders', to: 'c2' },
  ],
};

const brokerStepsArb: fc.Arbitrary<Step[]> = fc.array(
  fc.oneof(
    {
      weight: 3,
      arbitrary: fc.integer({ min: 0, max: 4000 }).map((ms): Step => ({ kind: 'advance', ms })),
    },
    {
      weight: 1,
      arbitrary: fc
        .integer({ min: 8000, max: 15_000 })
        .map((ms): Step => ({ kind: 'advance', ms })),
    },
    {
      weight: 2,
      arbitrary: fc
        .record({
          type: fc.constantFrom(
            'KillBroker' as const,
            'StopBroker' as const,
            'RestartBroker' as const,
          ),
          id: fc.constantFrom('b1', 'b2', 'b3'),
        })
        .map(({ type, id }): Step => ({ kind: 'command', command: { type, id } })),
    },
    {
      weight: 1,
      arbitrary: fc
        .constantFrom('c1', 'c2')
        .chain((id) =>
          fc.constantFrom<Step>(
            { kind: 'command', command: { type: 'KillConsumer', id } },
            { kind: 'command', command: { type: 'RestartConsumer', id } },
          ),
        ),
    },
  ),
  { minLength: 3, maxLength: 25 },
);

describe('rewind by replay (fast-check)', { timeout: Math.max(60_000, NUM_RUNS * 1500) }, () => {
  it('replaying to any recorded time or command gives the original snapshot and events', () => {
    let checked = 0;
    fc.assert(
      fc.property(seedArb, topologyArb, stepsArb, (seed, topology, steps) => {
        checked += checkReplay(seed, topology, steps);
      }),
      { numRuns: NUM_RUNS },
    );
    expect(checked).toBeGreaterThan(NUM_RUNS * 5);
  });

  it('holds with broker kills, stops and restarts in a 3-broker cluster', () => {
    fc.assert(
      fc.property(seedArb, brokerStepsArb, (seed, steps) => {
        checkReplay(seed, clusterTopology, steps);
      }),
      { numRuns: Math.max(10, Math.round(NUM_RUNS / 2)) },
    );
  });
});
