/**
 * The group checks must reject what they claim to reject, or the properties that use them would
 * pass vacuously. Synthetic event logs, one rule each.
 */

import type { Consumer } from '@kp/schema';
import { describe, expect, it } from 'vitest';
import type { EngineEvent } from '../events/index.ts';
import {
  commitViolations,
  cooperativeCoverageViolations,
  eagerCoverageViolations,
} from './group-checks.ts';
import { runScenario } from './run.ts';

let seq = 0;
/** Stamps a payload with time `t` and an increasing seq, as the kernel does. */
const at = (t: number, payload: Record<string, unknown>): EngineEvent =>
  ({ t, seq: ++seq, groupId: 'g', ...payload }) as unknown as EngineEvent;
const p = (partition: number) => ({ topic: 't', partition });
/** One-way network delay of these logs (the engine default). */
const DELAY = 1;

/** A completed generation whose leader knew `count` partitions of topic t. */
const completed = (
  t: number,
  generation: number,
  members: [string, number[]][],
  count: number,
  protocol = 'cooperative-sticky',
) =>
  at(t, {
    type: 'RebalanceCompleted',
    generation,
    protocol,
    leader: 'm1',
    members: members.map(([id, parts]) => ({
      memberId: `m${id.slice(1)}`,
      consumerId: id,
      partitions: parts.map(p),
    })),
    leaderPartitionCounts: [{ topic: 't', partitions: count }],
  });
const assigned = (t: number, consumerId: string, generation: number, parts: number[]) =>
  at(t, { type: 'PartitionsAssigned', consumerId, generation, partitions: parts.map(p) });
const revoked = (t: number, consumerId: string, parts: number[]) =>
  at(t, { type: 'PartitionsRevoked', consumerId, partitions: parts.map(p) });
const commit = (t: number, consumerId: string, generation: number, partition: number) =>
  at(t, {
    type: 'OffsetCommitted',
    consumerId,
    memberId: `m${consumerId.slice(1)}`,
    generation,
    topic: 't',
    partition,
    offset: 1,
    acceptedAt: t,
  });

// Generation 1: c1 owns P0 and P1. Generation 2 takes P1 from c1 (pending revocation).
const base = [
  completed(10, 1, [['c1', [0, 1]]], 2),
  assigned(11, 'c1', 1, [0, 1]),
  completed(
    20,
    2,
    [
      ['c1', [0]],
      ['c2', []],
    ],
    2,
  ),
];

describe('commitViolations', () => {
  it('accepts the owner, and the previous owner until it revokes (judged at send time)', () => {
    expect(
      commitViolations([...base, commit(21, 'c1', 2, 0), commit(21, 'c1', 2, 1)], DELAY),
    ).toEqual([]);
    // Sent at 24, revoked at 24, accepted at 25: still allowed.
    expect(
      commitViolations([...base, revoked(24, 'c1', [1]), commit(25, 'c1', 2, 1)], DELAY),
    ).toEqual([]);
  });

  it('rejects the previous owner once it revoked before the commit was sent', () => {
    const log = [...base, revoked(24, 'c1', [1]), commit(30, 'c1', 2, 1)];
    expect(commitViolations(log, DELAY)).toEqual([
      't=30 c1 t-1 gen 2: neither owns nor still holds it',
    ]);
  });

  it('allows exactly one network delay between the revocation and the arrival, no more', () => {
    // Accepted at 26 means sent at 25, one ms after the revocation: the position was already gone.
    const late = [...base, revoked(24, 'c1', [1]), commit(26, 'c1', 2, 1)];
    expect(commitViolations(late, DELAY)).toEqual([
      't=26 c1 t-1 gen 2: neither owns nor still holds it',
    ]);
    // With a 2 ms network the same log is the in-flight case again, and allowed.
    expect(commitViolations(late, 2)).toEqual([]);
  });

  it('rejects a commit for a generation that is not the last completed one', () => {
    expect(commitViolations([...base, commit(21, 'c1', 1, 0)], DELAY)).toHaveLength(1);
  });

  it('rejects a member that never owned the partition, and two committers in one generation', () => {
    expect(commitViolations([...base, commit(21, 'c2', 2, 1)], DELAY)).toHaveLength(1);
    // A broken assignment: P0 moves straight from c1 to c2, and both commit it in generation 2.
    const log = [
      completed(10, 1, [['c1', [0]]], 1),
      assigned(11, 'c1', 1, [0]),
      completed(20, 2, [['c2', [0]]], 1),
      assigned(21, 'c2', 2, [0]),
      commit(22, 'c1', 2, 0),
      commit(23, 'c2', 2, 0),
    ];
    expect(commitViolations(log, DELAY)).toEqual(['t=23 c2 t-0 gen 2: m1 committed it too']);
  });
});

describe('cooperativeCoverageViolations', () => {
  it('accepts an unowned partition while a member still holds it', () => {
    expect(cooperativeCoverageViolations(base)).toEqual([]);
  });

  it('rejects an unowned partition no member holds', () => {
    const log = [
      ...base,
      revoked(24, 'c1', [1]),
      completed(
        30,
        3,
        [
          ['c1', [0]],
          ['c2', [2]],
        ],
        3,
      ),
    ];
    expect(cooperativeCoverageViolations(log)).toEqual([
      't=30 gen 3: t-1 has no owner and no one holds it',
    ]);
  });

  it("rejects an unowned, unheld partition below the leader's count even when nothing is above it", () => {
    // The leader knew 3 partitions but gave out only 0 and 1. (Before leaderPartitionCounts the
    // check stopped at the highest assigned or held partition, 1, and missed this.)
    const log = [completed(10, 1, [['c1', [0, 1]]], 3)];
    expect(cooperativeCoverageViolations(log)).toEqual([
      't=10 gen 1: t-2 has no owner and no one holds it',
    ]);
  });

  it('accepts a stale leader: partitions at or beyond its count may be held by anyone or no one', () => {
    // The nightly counterexample of 2026-12-26, by hand. Generation 1's leader knew 6 partitions:
    // c2 got 3 and 5, c3 got 1 and 4. c3 left. Generation 2's leader knew only 3, so it assigned
    // 0–2; c2 still holds 3 and 5 (it revokes them at its next poll()), and nobody holds 4.
    const log = [
      completed(
        10,
        1,
        [
          ['c1', [0, 2]],
          ['c2', [3, 5]],
          ['c3', [1, 4]],
        ],
        6,
      ),
      assigned(11, 'c1', 1, [0, 2]),
      assigned(11, 'c2', 1, [3, 5]),
      assigned(11, 'c3', 1, [1, 4]),
      at(15, { type: 'ConsumerStopped', consumerId: 'c3' }),
      completed(
        20,
        2,
        [
          ['c1', [0, 2]],
          ['c2', [1]],
        ],
        3,
      ),
    ];
    expect(cooperativeCoverageViolations(log)).toEqual([]);
  });

  it("accepts a partition beyond the leader's count in an assignment (Kafka keeps owned ones)", () => {
    const log = [completed(10, 1, [['c1', [0, 1, 2, 4]]], 3)];
    expect(cooperativeCoverageViolations(log)).toEqual([]);
  });
});

describe('eagerCoverageViolations', () => {
  const eager = (
    t: number,
    generation: number,
    members: [string, number[]][],
    count: number,
    protocol = 'range',
  ) => completed(t, generation, members, count, protocol);

  it("accepts every partition below the leader's count owned, and anything beyond it", () => {
    const log = [
      eager(
        10,
        1,
        [
          ['c1', [0, 1]],
          ['c2', [2]],
        ],
        3,
      ),
      // A stale leader: 3 partitions known, 6 exist. Partitions 3–5 stay unowned.
      eager(20, 2, [['c1', [0, 1, 2]]], 3, 'sticky'),
      // Beyond the count, an owner is allowed too.
      eager(30, 3, [['c1', [0, 1, 2, 5]]], 3, 'roundrobin'),
    ];
    expect(eagerCoverageViolations(log)).toEqual([]);
  });

  it('rejects a gap, and a missing last partition (the old "no gaps from 0" check missed that)', () => {
    const log = [
      eager(
        10,
        1,
        [
          ['c1', [0]],
          ['c2', [2]],
        ],
        3,
      ),
      eager(20, 2, [['c1', [0, 1]]], 3),
    ];
    expect(eagerCoverageViolations(log)).toEqual([
      't=10 gen 1: t-1 has no owner',
      't=20 gen 2: t-2 has no owner',
    ]);
  });

  it('ignores cooperative and Empty generations', () => {
    const log = [
      completed(10, 1, [['c1', [0]]], 3),
      at(20, {
        type: 'RebalanceCompleted',
        generation: 2,
        protocol: null,
        leader: null,
        members: [],
        leaderPartitionCounts: [],
      }),
    ];
    expect(eagerCoverageViolations(log)).toEqual([]);
  });
});

describe('coverage checks on engine output', () => {
  it('accept a stale leader that was never assigned a new partition (found by search, 2026-12-27)', () => {
    // c0 leads generation 1 on 3 partitions (and caches that count); t0 grows to 5. A restarted
    // c1 (fresh metadata) leads generation 2 while c0 is out for a poll timeout: c3 gets 1, 2, 4
    // and c1 gets 0, 3. c0 rejoins with only old partitions, so nothing makes it refresh. When c1
    // times out, c0 leads generation 3 on 3 partitions: c3 still holds 4, and nobody holds 3.
    // The checks before leaderPartitionCounts flagged partition 3.
    const settings = {
      groupId: 'g',
      autoOffsetReset: 'earliest',
      partitionAssignmentStrategy: ['cooperative-sticky'],
      commitMode: 'auto',
      enableAutoCommit: true,
      maxPollRecords: 419,
      processingTimeMs: 46,
      maxPollIntervalMs: 9444,
      sessionTimeoutMs: 15021,
      heartbeatIntervalMs: 2993,
    } satisfies Partial<Consumer>;
    const consumer = (id: string) => ({ kind: 'consumer' as const, id, ...settings });
    const { events } = runScenario(
      1402311917,
      {
        brokers: [{ kind: 'broker', id: 'b1', groupInitialRebalanceDelayMs: 0 }],
        topics: [{ kind: 'topic', id: 't0', partitions: 3 }],
        producers: [{ kind: 'producer', id: 'p0', ratePerSec: 84, keyStrategy: { type: 'null' } }],
        consumers: [consumer('c0'), consumer('c1')],
        connections: [
          { from: 'p0', to: 't0' },
          { from: 't0', to: 'c0' },
          { from: 't0', to: 'c1' },
        ],
      },
      [
        { kind: 'command', command: { type: 'KillConsumer', id: 'c1' } },
        { kind: 'command', command: { type: 'AddComponent', component: consumer('c3') } },
        { kind: 'command', command: { type: 'Connect', from: 't0', to: 'c3' } },
        { kind: 'advance', ms: 5057 },
        { kind: 'command', command: { type: 'UpdateConfig', id: 't0', patch: { partitions: 5 } } },
        { kind: 'advance', ms: 9910 },
        { kind: 'command', command: { type: 'RestartConsumer', id: 'c1' } },
        { kind: 'advance', ms: 30_000 },
      ],
    );
    // The situation really happens: generation 3 is led by c0 on 3 partitions, c0 was never
    // assigned partition 3 or 4, and c3 holds 4 while nobody holds 3.
    const gen3 = events.find(
      (e): e is Extract<EngineEvent, { type: 'RebalanceCompleted' }> =>
        e.type === 'RebalanceCompleted' && e.generation === 3,
    );
    expect(gen3?.leader?.startsWith('c0-')).toBe(true);
    expect(gen3?.leaderPartitionCounts).toEqual([{ topic: 't0', partitions: 3 }]);
    const before = events.filter((e) => e.t < (gen3?.t ?? 0));
    const given = (id: string) =>
      before.flatMap((e) =>
        e.type === 'PartitionsAssigned' && e.consumerId === id
          ? e.partitions.map((x) => x.partition)
          : [],
      );
    expect(given('c0').every((x) => x < 3)).toBe(true);
    expect(given('c3')).toContain(4);
    expect(given('c1')).toContain(3);
    expect(cooperativeCoverageViolations(events)).toEqual([]);
    expect(eagerCoverageViolations(events)).toEqual([]);
  });
});
