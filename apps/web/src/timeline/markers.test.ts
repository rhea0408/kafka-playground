import type { EngineEvent, EngineEventPayload } from '@kp/engine';
import { describe, expect, it } from 'vitest';
import {
  MarkerLog,
  markerInfo,
  markerText,
  markerTooltip,
  MERGE_WINDOW_MS,
  type MarkerInfo,
  visibleMarkers,
} from './markers.ts';

let seq = 0;
const ev = (t: number, payload: EngineEventPayload): EngineEvent => ({ t, seq: seq++, ...payload });
const info = (payload: EngineEventPayload) => markerInfo(ev(0, payload));
const brief = (i: MarkerInfo | null) =>
  i === null ? null : { group: i.group, severity: i.severity, label: i.label };

const component = { kind: 'producer', id: 'p2' } as unknown as Extract<
  EngineEventPayload,
  { type: 'ComponentAdded' }
>['component'];

describe('markerInfo: one row per event type', () => {
  const cases: [EngineEventPayload, ReturnType<typeof brief>][] = [
    [
      { type: 'BrokerStopped', brokerId: 'b1', reason: 'crash' },
      { group: 'broker', severity: 'danger', label: 'b1 crashed' },
    ],
    [
      { type: 'BrokerStopped', brokerId: 'b1', reason: 'shutdown' },
      { group: 'broker', severity: 'normal', label: 'b1 shut down' },
    ],
    [
      { type: 'BrokerFenced', brokerId: 'b1', reason: 'session-timeout' },
      { group: 'broker', severity: 'normal', label: 'b1 fenced' },
    ],
    [
      { type: 'BrokerStarted', brokerId: 'b1' },
      { group: 'broker', severity: 'normal', label: 'b1 started' },
    ],
    [
      { type: 'BrokerUnfenced', brokerId: 'b1' },
      { group: 'broker', severity: 'normal', label: 'b1 unfenced' },
    ],
    [
      {
        type: 'LeaderElected',
        topic: 'orders',
        partition: 0,
        leader: 'b2',
        previousLeader: 'b1',
        leaderEpoch: 1,
        reason: 'failover',
        lastKnownLeader: false,
      },
      { group: 'leader', severity: 'normal', label: 'orders P0 leader b1 → b2' },
    ],
    [
      {
        type: 'LeaderElected',
        topic: 'orders',
        partition: 1,
        leader: 'b3',
        previousLeader: 'b1',
        leaderEpoch: 2,
        reason: 'unclean',
        lastKnownLeader: false,
      },
      { group: 'leader', severity: 'danger', label: 'orders P1 leader b1 → b3 (unclean)' },
    ],
    [
      {
        type: 'LeaderElected',
        topic: 'orders',
        partition: 1,
        leader: 'b1',
        previousLeader: null,
        leaderEpoch: 2,
        reason: 'unclean',
        lastKnownLeader: true,
      },
      { group: 'leader', severity: 'normal', label: 'orders P1 leader none → b1' },
    ],
    [
      {
        type: 'LeaderElected',
        topic: 'orders',
        partition: 0,
        leader: 'b1',
        previousLeader: null,
        leaderEpoch: 0,
        reason: 'initial',
        lastKnownLeader: false,
      },
      null,
    ],
    [
      {
        type: 'PartitionOffline',
        topic: 'orders',
        partition: 2,
        previousLeader: 'b1',
        isr: [],
        elr: ['b1'],
      },
      { group: 'leader', severity: 'danger', label: 'orders P2 offline' },
    ],
    [
      {
        type: 'IsrShrunk',
        topic: 'orders',
        partition: 0,
        removed: ['b3'],
        isr: ['b1', 'b2'],
        elr: [],
        partitionEpoch: 3,
      },
      { group: 'isr', severity: 'normal', label: 'orders P0 ISR − b3' },
    ],
    [
      {
        type: 'IsrExpanded',
        topic: 'orders',
        partition: 0,
        added: ['b3'],
        isr: ['b1', 'b2', 'b3'],
        partitionEpoch: 4,
      },
      { group: 'isr', severity: 'normal', label: 'orders P0 ISR + b3' },
    ],
    [
      {
        type: 'RecordsTruncated',
        broker: 'b1',
        topic: 'orders',
        partition: 0,
        from: 5,
        to: 7,
        acked: 2,
        committed: 0,
        traceIds: [],
      },
      { group: 'data', severity: 'danger', label: '2 records lost' },
    ],
    [
      {
        type: 'RecordsTruncated',
        broker: 'b1',
        topic: 'orders',
        partition: 0,
        from: 5,
        to: 7,
        acked: 0,
        committed: 0,
        traceIds: [],
      },
      null,
    ],
    [
      {
        type: 'RecordsSkipped',
        groupId: 'g',
        consumerId: 'c1',
        topic: 'orders',
        partition: 0,
        from: 3,
        to: 3,
      },
      { group: 'data', severity: 'danger', label: 'g skipped 1 record' },
    ],
    [
      {
        type: 'DuplicateProcessed',
        groupId: 'g',
        consumerId: 'c1',
        topic: 'orders',
        partition: 0,
        offset: 3,
        traceId: 'x',
      },
      { group: 'data', severity: 'normal', label: 'c1 reprocessed a record' },
    ],
    [
      {
        type: 'ProduceFailed',
        producerId: 'p1',
        topic: 'orders',
        partition: 0,
        traceId: 'x',
        error: 'REQUEST_TIMED_OUT',
      },
      { group: 'data', severity: 'normal', label: 'p1 send failed' },
    ],
    [
      {
        type: 'RebalanceStarted',
        groupId: 'g',
        generation: 1,
        reason: 'member-joined',
      },
      { group: 'group', severity: 'normal', label: 'g rebalancing' },
    ],
    [
      {
        type: 'RebalanceCompleted',
        groupId: 'g',
        generation: 2,
        protocol: 'range',
        leader: 'm1',
        members: [{ memberId: 'm1' }],
        leaderPartitionCounts: [],
      } as unknown as EngineEventPayload,
      { group: 'group', severity: 'normal', label: 'g gen 2 assigned' },
    ],
    [
      {
        type: 'RebalanceCompleted',
        groupId: 'g',
        generation: 3,
        protocol: null,
        leader: null,
        members: [],
        leaderPartitionCounts: [],
      },
      { group: 'group', severity: 'normal', label: 'g empty' },
    ],
    [
      {
        type: 'MemberRemoved',
        groupId: 'g',
        memberId: 'm1',
        consumerId: 'c1',
        reason: 'session-timeout',
      },
      { group: 'group', severity: 'normal', label: 'c1 removed from g' },
    ],
    [
      {
        type: 'CoordinatorMoved',
        groupId: 'g',
        from: 'b1',
        to: 'b2',
        state: 'Stable',
        generation: 2,
      },
      { group: 'group', severity: 'normal', label: 'g coordinator → b2' },
    ],
    [
      { type: 'ConsumerStopped', consumerId: 'c1', reason: 'crash' },
      { group: 'consumer', severity: 'danger', label: 'c1 crashed' },
    ],
    [
      { type: 'ConsumerStopped', consumerId: 'c1', reason: 'error' },
      { group: 'consumer', severity: 'danger', label: 'c1 failed' },
    ],
    [
      { type: 'ConsumerStopped', consumerId: 'c1', reason: 'close' },
      { group: 'consumer', severity: 'normal', label: 'c1 closed' },
    ],
    [
      { type: 'ConsumerStarted', consumerId: 'c1' },
      { group: 'consumer', severity: 'normal', label: 'c1 started' },
    ],
    [
      { type: 'ComponentAdded', component },
      { group: 'change', severity: 'muted', label: 'added p2' },
    ],
    [
      { type: 'ComponentRemoved', component },
      { group: 'change', severity: 'muted', label: 'removed p2' },
    ],
    [
      { type: 'Connected', from: 'p2', to: 'orders' },
      { group: 'change', severity: 'muted', label: 'connected p2 → orders' },
    ],
    [
      { type: 'Disconnected', from: 'p2', to: 'orders' },
      { group: 'change', severity: 'muted', label: 'disconnected p2 → orders' },
    ],
    [
      { type: 'ConfigUpdated', id: 'p1', before: component, after: component },
      { group: 'change', severity: 'muted', label: 'changed p1' },
    ],
  ];
  it.each(cases)('%o', (payload, expected) => {
    expect(brief(info(payload))).toEqual(expected);
  });

  it('per-record and bookkeeping events make no marker', () => {
    const none: EngineEventPayload[] = [
      {
        type: 'RecordConsumed',
        consumerId: 'c1',
        groupId: 'g',
        topic: 'orders',
        partition: 0,
        offset: 1,
        key: null,
        value: '',
        traceId: 'x',
      },
      {
        type: 'ReplicaFetched',
        broker: 'b2',
        leader: 'b1',
        topic: 'orders',
        partition: 0,
        fromOffset: 0,
        toOffset: 1,
      },
      { type: 'MemberJoined', groupId: 'g', memberId: 'm', consumerId: 'c1' },
      { type: 'ConsumerIdle', consumerId: 'c1', groupId: 'g', generation: 1 },
    ];
    for (const payload of none) expect(info(payload)).toBeNull();
  });

  it('internal-topic markers are kept but shown only with the setting', () => {
    const payload: EngineEventPayload = {
      type: 'IsrShrunk',
      topic: '__consumer_offsets',
      partition: 3,
      removed: ['b1'],
      isr: ['b2'],
      elr: [],
      partitionEpoch: 2,
    };
    expect(info(payload)).toMatchObject({
      internal: true,
      label: '__consumer_offsets P3 ISR − b1',
    });
    const log = new MarkerLog();
    log.add([ev(1, payload), ev(2, { type: 'BrokerStarted', brokerId: 'b1' })]);
    expect(visibleMarkers(log.markers, false).map((m) => m.label)).toEqual(['b1 started']);
    expect(visibleMarkers(log.markers, true)).toHaveLength(2);
  });
});

describe('MarkerLog', () => {
  const dup = (t: number, consumerId = 'c1') =>
    ev(t, {
      type: 'DuplicateProcessed',
      groupId: 'g',
      consumerId,
      topic: 'orders',
      partition: 0,
      offset: t,
      traceId: 'x',
    });

  it('merges repeats of the same thing in one burst, with a count', () => {
    const log = new MarkerLog();
    const events = Array.from({ length: 29 }, (_, i) => dup(1000 + i * 20));
    expect(log.add(events)).toBe(true);
    expect(log.markers).toHaveLength(1);
    const [m] = log.markers;
    if (m === undefined) throw new Error('no marker');
    expect(m).toMatchObject({ t: 1000, lastT: 1560, count: 29 });
    expect(markerText(m)).toBe('c1 reprocessed a record ×29');
    expect(m.events).toHaveLength(8);
    // Another consumer, or a pause longer than the window, starts a new marker.
    log.add([dup(1600, 'c2'), dup(1560 + MERGE_WINDOW_MS + 1)]);
    expect(log.markers.map((x) => [x.label, x.count])).toEqual([
      ['c1 reprocessed a record', 29],
      ['c2 reprocessed a record', 1],
      ['c1 reprocessed a record', 1],
    ]);
  });

  it('ignores events that make no marker and reports no change', () => {
    const log = new MarkerLog();
    const v = log.version;
    expect(
      log.add([ev(5, { type: 'ConsumerIdle', consumerId: 'c1', groupId: 'g', generation: 1 })]),
    ).toBe(false);
    expect(log.version).toBe(v);
  });

  it('a branch drops everything after its seq, also inside a merged marker', () => {
    const log = new MarkerLog();
    const crash = ev(100, { type: 'BrokerStopped', brokerId: 'b1', reason: 'crash' });
    const dups = [dup(200), dup(300), dup(400)];
    const later = ev(5000, { type: 'BrokerStarted', brokerId: 'b1' });
    log.add([crash, ...dups, later]);
    log.truncateAfterSeq(dups[1]?.seq ?? -1);
    expect(log.markers.map((m) => [m.label, m.count, m.lastT])).toEqual([
      ['b1 crashed', 1, 100],
      ['c1 reprocessed a record', 2, 300],
    ]);
    // Merging goes on from the kept marker.
    log.add([dup(350)]);
    expect(log.markers.at(-1)?.count).toBe(3);
  });

  it('keeps at most the newest MAX markers', () => {
    const log = new MarkerLog(3);
    log.add(
      ['b1', 'b2', 'b3', 'b4', 'b5'].map((id, i) =>
        ev(i * 5000, { type: 'BrokerStarted', brokerId: id }),
      ),
    );
    expect(log.markers.map((m) => m.label)).toEqual(['b3 started', 'b4 started', 'b5 started']);
    log.clear();
    expect(log.markers).toEqual([]);
  });

  it('5,000 markers stay cheap', () => {
    const log = new MarkerLog();
    const events = Array.from({ length: 6000 }, (_, i) =>
      ev(i * 2000, { type: 'BrokerStarted', brokerId: `b${String(i % 3)}` }),
    );
    log.add(events);
    expect(log.markers).toHaveLength(5000);
    expect(log.markers[0]?.t).toBe(1000 * 2000);
  });
});

describe('markerTooltip', () => {
  it('lists up to 8 events, then "and n more"', () => {
    const log = new MarkerLog();
    log.add(
      Array.from({ length: 12 }, (_, i) =>
        ev(100 + i, {
          type: 'DuplicateProcessed',
          groupId: 'g',
          consumerId: 'c1',
          topic: 'orders',
          partition: 0,
          offset: i,
          traceId: 'x',
        }),
      ),
    );
    const lines = markerTooltip(log.markers);
    expect(lines).toHaveLength(9);
    expect(lines[0]).toMatch(/DuplicateProcessed/);
    expect(lines[8]).toBe('and 4 more');
    expect(markerTooltip(log.markers, 20)).toHaveLength(9); // only 8 kept per marker
  });
});
