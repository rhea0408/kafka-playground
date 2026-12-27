/**
 * SimHost rewind (M4b-T2, architecture §4.7, ADR 0007): the past, watching the recorded run,
 * back to live, and continue from here. Fake wall clock, as in sim-host.test.ts.
 */

import { createReplay, hashEvents, type EngineEvent, type EngineSnapshot } from '@kp/engine';
import type { TopologyInput } from '@kp/schema';
import { describe, expect, it } from 'vitest';
import { fakeWorld } from '../test/fake-world.ts';
import { applyFrame, SNAPSHOT_RECORDS_PER_PARTITION, type SimFrame } from './protocol.ts';
import { PAST_DISPATCH_REASON, SimHost } from './sim-host.ts';

const topology: TopologyInput = {
  brokers: ['b1', 'b2', 'b3'].map((id) => ({ kind: 'broker' as const, id })),
  topics: [
    { kind: 'topic', id: 'orders', partitions: 3, replicationFactor: 3, minInsyncReplicas: 2 },
  ],
  producers: [
    {
      kind: 'producer',
      id: 'p1',
      ratePerSec: 20,
      keyStrategy: { type: 'random', keys: ['A', 'B', 'C'] },
    },
  ],
  consumers: [
    { kind: 'consumer', id: 'c1', groupId: 'g' },
    { kind: 'consumer', id: 'c2', groupId: 'g' },
  ],
  connections: [
    { from: 'p1', to: 'orders' },
    { from: 'orders', to: 'c1' },
    { from: 'orders', to: 'c2' },
  ],
};
const SEED = 11;
const engineOptions = {
  seed: SEED,
  topology,
  snapshotRecordsPerPartition: SNAPSHOT_RECORDS_PER_PARTITION,
};

function setup(wallPerCall = 0) {
  const world = fakeWorld(16, wallPerCall);
  const host = new SimHost(world.options);
  expect(host.init({ seed: SEED, topology })).toEqual({ ok: true });
  const frames: SimFrame[] = [];
  host.subscribe((frame) => frames.push(frame));
  return { world, host, frames };
}

/** Live run: 5 s, kill b1, 15 s more (b1 fenced, leaders move), paused. */
function recordedRun(wallPerCall = 0) {
  const s = setup(wallPerCall);
  s.host.stepBy(5000);
  expect(s.host.dispatch({ type: 'KillBroker', id: 'b1' })).toEqual({ ok: true });
  s.host.stepBy(15_000);
  return s;
}

const snapshotOf = (frames: readonly SimFrame[]): EngineSnapshot | null => {
  let snapshot: EngineSnapshot | null = null;
  for (const frame of frames) snapshot = applyFrame(snapshot, frame);
  return snapshot;
};
const lastFull = (frames: readonly SimFrame[]) => {
  const full = frames.findLast((f) => f.kind === 'full');
  if (full?.kind !== 'full') throw new Error('no full frame');
  return full;
};
const brokerState = (snapshot: EngineSnapshot | null, id: string) =>
  snapshot?.brokers.find((b) => b.config.id === id)?.state;

/** The Node reference: the log replayed on a plain engine to sim time `t`. */
function nodeRun(log: Parameters<typeof createReplay>[1], t: number) {
  const events: EngineEvent[] = [];
  const replay = createReplay(engineOptions, log);
  replay.engine.on((e) => events.push(e));
  replay.runUntil(t);
  return { engine: replay.engine, events };
}

describe('SimHost rewindTo', () => {
  it('enters the past at the exact time, read-only, and Back to live changes nothing', async () => {
    const a = recordedRun();
    const b = recordedRun(); // the same run, never rewound
    const liveSnapshot = snapshotOf(a.frames);
    const liveHash = a.host.eventLogHash();

    expect(await a.host.rewindTo({ t: 4000 })).toEqual({ ok: true });
    const past = lastFull(a.frames);
    expect(past).toMatchObject({ reason: 'past', mode: 'past', t: 4000, liveT: 20_000 });
    expect(past.events).toEqual([]);
    expect(brokerState(past.snapshot, 'b1')).toBe('running');
    // Identical to a replay of the log to that time, history included.
    const ref = nodeRun(a.host.commandLog(), 4000);
    expect(past.snapshot).toEqual(ref.engine.getSnapshot());
    expect(past.history).toEqual(ref.events.slice(-past.history.length));
    expect(past.history.at(-1)?.t).toBeLessThanOrEqual(4000);
    expect(a.host.status()).toMatchObject({ mode: 'past', t: 4000, liveT: 20_000 });
    expect(a.host.eventHistory()).toEqual(past.history);

    a.host.backToLive();
    const live = lastFull(a.frames);
    expect(live).toMatchObject({ reason: 'live', mode: 'live', t: 20_000, playing: false });
    expect(live.snapshot).toEqual(liveSnapshot);
    expect(a.host.eventLogHash()).toBe(liveHash);

    // The live run goes on exactly as if it had never been left.
    const aStart = a.frames.length;
    const bStart = b.frames.length;
    a.host.stepBy(3000);
    b.host.stepBy(3000);
    expect(a.frames.slice(aStart).flatMap((f) => f.events)).toEqual(
      b.frames.slice(bStart).flatMap((f) => f.events),
    );
    expect(a.host.eventLogHash()).toBe(b.host.eventLogHash());
    expect(snapshotOf(a.frames)).toEqual(snapshotOf(b.frames));
  });

  it('pauses a playing live run first (Q7)', async () => {
    const { world, host, frames } = setup();
    host.play();
    world.advance(2000);
    expect(await host.rewindTo({ t: 1000 })).toEqual({ ok: true });
    expect(host.status()).toMatchObject({ playing: false, mode: 'past', liveT: 2000 });
    world.advance(5000);
    expect(host.status().liveT).toBe(2000);
    // Every live event was delivered before the switch.
    const liveFrames = frames.filter((f) => f.mode === 'live');
    expect(hashEvents(liveFrames.flatMap((f) => f.events))).toBe(host.eventLogHash());
  });

  it('beforeCommand stops just before the kill: the broker is still running', async () => {
    const { host, frames } = recordedRun();
    expect(await host.rewindTo({ beforeCommand: 0 })).toEqual({ ok: true });
    const past = lastFull(frames);
    expect(past.t).toBe(5000);
    expect(brokerState(past.snapshot, 'b1')).toBe('running');
    // One step applies the kill.
    host.step();
    expect(frames.at(-1)?.events.map((e) => e.type)).toContain('BrokerStopped');
  });

  it('a target at or after the live end goes back to live', async () => {
    const { host, frames } = recordedRun();
    await host.rewindTo({ t: 3000 });
    expect(await host.rewindTo({ t: 20_000 })).toEqual({ ok: true });
    expect(lastFull(frames)).toMatchObject({ reason: 'live', mode: 'live' });
  });

  it('rejects bad targets without leaving live', async () => {
    const { host } = recordedRun();
    for (const target of [{ t: -1 }, { t: 1.5 }, { beforeCommand: 1 }, { beforeCommand: -1 }]) {
      expect((await host.rewindTo(target)).ok).toBe(false);
    }
    expect(host.status().mode).toBe('live');
  });

  it('going forward reuses the view, going back rebuilds; both are exact', async () => {
    const { host, frames } = recordedRun();
    const log = host.commandLog();
    for (const t of [3000, 9000, 9000, 2000, 19_999]) {
      expect(await host.rewindTo({ t })).toEqual({ ok: true });
      const past = lastFull(frames);
      const ref = createReplay(engineOptions, log);
      ref.runUntil(t);
      expect(past.snapshot).toEqual(ref.engine.getSnapshot());
    }
  });
});

describe('SimHost in the past', () => {
  it('dispatch is refused and changes nothing', async () => {
    const { host, frames } = recordedRun();
    await host.rewindTo({ t: 3000 });
    const before = frames.length;
    const result = host.dispatch({ type: 'KillBroker', id: 'b2' });
    expect(result).toEqual({ ok: false, reason: PAST_DISPATCH_REASON });
    expect(frames.length).toBe(before);
    expect(host.commandLog()).toHaveLength(1);
    expect(host.continueFromHere()).toEqual({ ok: true });
    // The refused command never reached either engine.
    expect(host.commandLog()).toHaveLength(0);
  });

  it('Play watches the recorded run, kill included, and returns to live paused at the end', async () => {
    const { world, host, frames } = recordedRun();
    const liveSnapshot = snapshotOf(frames);
    const liveEvents = frames.filter((f) => f.mode === 'live').flatMap((f) => f.events);

    await host.rewindTo({ t: 2000 });
    const start = frames.length;
    host.setSpeed(10);
    host.play();
    world.advance(3000); // 30 s of sim time at 10×: past the live end at 20 s
    expect(host.status()).toMatchObject({ mode: 'live', playing: false, t: 20_000 });
    const end = lastFull(frames);
    expect(end).toMatchObject({ reason: 'live', mode: 'live' });
    expect(end.snapshot).toEqual(liveSnapshot);

    // What was shown while watching is the original run, in order.
    const watched = frames
      .slice(start)
      .filter((f) => f.mode === 'past')
      .flatMap((f) => f.events);
    expect(watched.length).toBeGreaterThan(100);
    expect(watched.some((e) => e.type === 'BrokerStopped')).toBe(true);
    const from = liveEvents.findIndex((e) => e.seq === watched[0]?.seq);
    expect(from).toBeGreaterThan(0);
    expect(watched).toEqual(liveEvents.slice(from, from + watched.length));
  });

  it('stepBy past the live end returns to live; step walks the recorded run', async () => {
    const { host, frames } = recordedRun();
    await host.rewindTo({ t: 19_000 });
    const stepped = host.step();
    expect(stepped.stepped).toBe(true);
    expect(stepped.t).toBeGreaterThanOrEqual(19_000);
    expect(host.status().mode).toBe('past');
    expect(host.stepBy(500)).toEqual({ ok: true });
    expect(host.status()).toMatchObject({ mode: 'past', t: stepped.t + 500 });
    expect(host.stepBy(5000)).toEqual({ ok: true });
    expect(host.status()).toMatchObject({ mode: 'live', t: 20_000 });
    expect(lastFull(frames).reason).toBe('live');
  });

  it('reset ends the past', async () => {
    const { host, frames } = recordedRun();
    await host.rewindTo({ t: 3000 });
    host.reset();
    expect(host.status()).toMatchObject({ mode: 'live', t: 0, liveT: 0 });
    expect(lastFull(frames)).toMatchObject({ reason: 'init', mode: 'live' });
  });
});

describe('SimHost continueFromHere', () => {
  it('branch, then kill a different broker: the worker hash equals the Node hash of the branch log', async () => {
    const { host, frames } = recordedRun();
    await host.rewindTo({ t: 3000 });
    expect(host.continueFromHere()).toEqual({ ok: true });
    const branch = lastFull(frames);
    expect(branch).toMatchObject({ reason: 'branch', mode: 'live', t: 3000, liveT: 3000 });
    expect(host.commandLog()).toEqual([]); // the kill at 5 s was in the dropped future

    host.stepBy(1000);
    expect(host.dispatch({ type: 'KillBroker', id: 'b3' })).toEqual({ ok: true });
    host.stepBy(12_000);
    const log = host.commandLog();
    expect(log.map((e) => [e.t, e.command])).toEqual([[4000, { type: 'KillBroker', id: 'b3' }]]);
    const ref = nodeRun(log, host.status().t);
    expect(host.eventLogHash()).toBe(hashEvents(ref.events));
    expect(snapshotOf(frames)).toEqual(ref.engine.getSnapshot());
    // The live frames after the branch continue the branch's own event sequence.
    const after = frames.slice(frames.indexOf(branch) + 1).flatMap((f) => f.events);
    expect(after[0]?.seq).toBe((branch.history.at(-1)?.seq ?? -1) + 1);
  });

  it('"Try again" (M6): back to just before the kill, branch, change config, same kill', async () => {
    const { host } = recordedRun();
    expect(await host.rewindTo({ beforeCommand: 0 })).toEqual({ ok: true });
    expect(host.continueFromHere()).toEqual({ ok: true });
    expect(host.status()).toMatchObject({ mode: 'live', t: 5000 });
    expect(host.dispatch({ type: 'UpdateConfig', id: 'p1', patch: { acks: '1' } })).toEqual({
      ok: true,
    });
    expect(host.dispatch({ type: 'KillBroker', id: 'b1' })).toEqual({ ok: true });
    host.stepBy(15_000);
    const log = host.commandLog();
    expect(log.map((e) => [e.t, e.command.type])).toEqual([
      [5000, 'UpdateConfig'],
      [5000, 'KillBroker'],
    ]);
    expect(host.eventLogHash()).toBe(hashEvents(nodeRun(log, 20_000).events));
  });

  it('is refused outside the past', () => {
    const { host } = recordedRun();
    expect(host.continueFromHere().ok).toBe(false);
  });
});

describe('SimHost rebuilds in slices', () => {
  it('reports progress, and a newer rewindTo cancels the running one', async () => {
    // Every now() call costs 5 ms of wall time, so a long rebuild needs several 50 ms slices.
    const { world, host, frames } = recordedRun(5);
    const first = host.rewindTo({ t: 15_000 });
    await world.runSlices(1);
    expect(host.status().rebuilding).toBe(true);
    expect(host.dispatch({ type: 'KillBroker', id: 'b2' }).ok).toBe(false);
    const second = host.rewindTo({ t: 12_000 });
    await world.runSlices();
    expect(await first).toMatchObject({ ok: false });
    expect(await second).toEqual({ ok: true });
    expect(host.status()).toMatchObject({ mode: 'past', t: 12_000, rebuilding: false });
    const progress = frames.flatMap((f) => (f.rebuild === null ? [] : [f.rebuild.progress]));
    expect(progress.length).toBeGreaterThan(1);
    for (const p of progress) {
      expect(p).toBeGreaterThanOrEqual(0);
      expect(p).toBeLessThanOrEqual(1);
    }
    // Progress frames change nothing and carry no events.
    for (const f of frames.filter((fr) => fr.rebuild !== null)) {
      expect(f.kind === 'diff' && Object.keys(f.diff)).toEqual([]);
      expect(f.events).toEqual([]);
    }
    const past = lastFull(frames);
    expect(past.snapshot).toEqual(nodeRun(host.commandLog(), 12_000).engine.getSnapshot());
  });

  it('Back to live cancels a rebuild and shows the live run unchanged', async () => {
    const { world, host, frames } = recordedRun(5);
    const live = snapshotOf(frames);
    const rebuild = host.rewindTo({ t: 15_000 });
    await world.runSlices(1);
    host.backToLive();
    await world.runSlices();
    expect(await rebuild).toMatchObject({ ok: false });
    expect(host.status()).toMatchObject({ mode: 'live', rebuilding: false, t: 20_000 });
    expect(lastFull(frames)).toMatchObject({ reason: 'live', snapshot: live });
  });

  it('a forward rewind reuses the view: little work, still exact', async () => {
    const { world, host, frames } = recordedRun(5);
    const fromScratch = host.rewindTo({ t: 15_000 });
    const scratchSlices = await world.runSlices();
    await fromScratch;
    const forward = host.rewindTo({ t: 15_200 });
    const forwardSlices = await world.runSlices();
    expect(await forward).toEqual({ ok: true });
    expect(scratchSlices).toBeGreaterThan(2);
    expect(forwardSlices).toBeLessThanOrEqual(1);
    expect(lastFull(frames).snapshot).toEqual(
      nodeRun(host.commandLog(), 15_200).engine.getSnapshot(),
    );
  });

  it('a reused view cancelled half-way is rebuilt when the next target is behind it (T2-5)', async () => {
    const { world, host, frames } = recordedRun(5);
    await Promise.all([host.rewindTo({ t: 1000 }), world.runSlices()]);
    const forward = host.rewindTo({ t: 18_000 }); // reuses the view at 1000
    await world.runSlices(2);
    expect(host.status()).toMatchObject({ rebuilding: true, t: 1000 });
    // Between what is shown (1000) and where the half-moved engine already is.
    const back = host.rewindTo({ t: 2000 });
    await world.runSlices();
    expect(await forward).toMatchObject({ ok: false });
    expect(await back).toEqual({ ok: true });
    expect(lastFull(frames).snapshot).toEqual(
      nodeRun(host.commandLog(), 2000).engine.getSnapshot(),
    );
  });

  it('setSpeed and a new subscriber during a rebuild see no half-rebuilt state', async () => {
    const { world, host, frames } = recordedRun(5);
    await Promise.all([host.rewindTo({ t: 1000 }), world.runSlices()]);
    const shown = lastFull(frames).snapshot;
    const forward = host.rewindTo({ t: 18_000 });
    await world.runSlices(2);
    const start = frames.length;
    host.setSpeed(2);
    const late: SimFrame[] = [];
    host.subscribe((f) => late.push(f));
    for (const f of frames.slice(start)) {
      expect(f.kind === 'diff' && Object.keys(f.diff)).toEqual([]);
      expect(f.t).toBe(1000);
    }
    expect(late[0]).toMatchObject({ kind: 'full', t: 1000, snapshot: shown });
    await world.runSlices();
    expect(await forward).toEqual({ ok: true });
    expect(late.at(-1)).toMatchObject({ kind: 'full', reason: 'past', t: 18_000 });
  });

  it('rewinding while watching delivers the watched events first, never on a progress frame', async () => {
    const { world, host, frames } = recordedRun(5);
    await Promise.all([host.rewindTo({ t: 1000 }), world.runSlices()]);
    host.play();
    world.advance(200);
    const rebuild = host.rewindTo({ t: 15_000 });
    await world.runSlices();
    expect(await rebuild).toEqual({ ok: true });
    for (const f of frames.filter((fr) => fr.rebuild !== null)) expect(f.events).toEqual([]);
  });

  it('a live run stopped mid-millisecond (after single steps) rewinds and returns exactly', async () => {
    const a = recordedRun();
    const b = recordedRun();
    for (const host of [a.host, b.host]) for (let i = 0; i < 7; i++) host.step();
    const liveT = a.host.status().t;
    expect(await a.host.rewindTo({ t: liveT - 3000 })).toEqual({ ok: true });
    a.host.setSpeed(10);
    a.host.play();
    a.world.advance(1000); // watches to the live end
    expect(a.host.status()).toMatchObject({ mode: 'live', t: liveT });
    for (const host of [a.host, b.host]) {
      host.step();
      host.stepBy(2000);
    }
    expect(a.host.eventLogHash()).toBe(b.host.eventLogHash());
    expect(snapshotOf(a.frames)).toEqual(snapshotOf(b.frames));
  });
});
