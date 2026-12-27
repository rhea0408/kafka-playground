/**
 * createReplay (M4b-T1, architecture §4.7, ADR 0007): a replay of a recorded run that can stop at
 * any sim time or just before any logged command, and from which a run can branch.
 */

import { describe, expect, it } from 'vitest';
import type { Command } from './commands/index.ts';
import { createEngine, createReplay, replayCommandLog } from './engine.ts';
import type { EngineEvent } from './events/index.ts';
import { createEventHasher, hashEvents } from './events/hash.ts';
import { runScenario } from './testing/run.ts';
import { clusterSteps, clusterTopology } from './testing/scenes.ts';

const seed = 7;
const options = { seed, topology: clusterTopology };

function recordedCluster() {
  const run = runScenario(seed, clusterTopology, clusterSteps);
  return { log: run.engine.commandLog, events: run.events, endTime: run.endTime };
}

function collect(replay: { engine: { on: (l: (e: EngineEvent) => void) => () => void } }) {
  const events: EngineEvent[] = [];
  replay.engine.on((e) => events.push(e));
  return events;
}

const brokerState = (snapshot: ReturnType<ReturnType<typeof createEngine>['getSnapshot']>) =>
  Object.fromEntries(snapshot.brokers.map((b) => [b.config.id, b.state]));

describe('createReplay', () => {
  it('runUntil the end reproduces the original run event for event', () => {
    const { log, events, endTime } = recordedCluster();
    const replay = createReplay(options, log);
    const replayed = collect(replay);
    replay.runUntil(endTime);
    expect(replay.done).toBe(true);
    expect(replay.nextCommand).toBe(log.length);
    expect(hashEvents(replayed)).toBe(hashEvents(events));
    expect(replay.engine.commandLog).toEqual(log);
  });

  it('runUntil(t) applies every task and command with time ≤ t, and nothing later', () => {
    const { log, events } = recordedCluster();
    const kill = log[0];
    if (kill === undefined) throw new Error('scene has no commands');
    const replay = createReplay(options, log);
    const replayed = collect(replay);
    replay.runUntil(kill.t);
    expect(replay.nextCommand).toBe(1); // the kill at kill.t is applied
    expect(replay.engine.now()).toBe(kill.t);
    const expected = events.filter((e) => e.t <= kill.t);
    expect(hashEvents(replayed)).toBe(hashEvents(expected));
  });

  it('many small runUntil calls give the same run as one large call', () => {
    const { log, endTime } = recordedCluster();
    const big = createReplay(options, log);
    const bigEvents = collect(big);
    big.runUntil(endTime);

    const small = createReplay(options, log);
    const smallEvents = collect(small);
    // Uneven slices, so boundaries fall before, on and after command times.
    for (let t = 0; t < endTime; t = Math.min(endTime, t + 37 + (t % 1000))) small.runUntil(t);
    small.runUntil(endTime);
    expect(hashEvents(smallEvents)).toBe(hashEvents(bigEvents));
    expect(JSON.stringify(small.engine.getSnapshot())).toBe(
      JSON.stringify(big.engine.getSnapshot()),
    );
  });

  it('step() one unit at a time gives the same run, commands included', () => {
    const { log, events, endTime } = recordedCluster();
    const replay = createReplay(options, log);
    const replayed = collect(replay);
    while (!replay.done) expect(replay.step()).toBe(true);
    replay.runUntil(endTime);
    expect(hashEvents(replayed)).toBe(hashEvents(events));
  });

  it('runToCommand stops just before a KillBroker: the broker is still running', () => {
    const { log } = recordedCluster();
    const killIndex = log.findIndex((e) => e.command.type === 'KillBroker');
    const kill = log[killIndex];
    if (kill?.command.type !== 'KillBroker') throw new Error('scene has no KillBroker');
    const replay = createReplay(options, log);
    replay.runToCommand(killIndex);
    expect(replay.nextCommand).toBe(killIndex);
    expect(replay.engine.now()).toBe(kill.t);
    expect(replay.engine.stepsProcessed()).toBe(kill.afterStep);
    expect(brokerState(replay.engine.getSnapshot())[kill.command.id]).toBe('running');
    // One more step applies the kill and nothing else.
    const events = collect(replay);
    replay.step();
    expect(events[0]?.type).toBe('BrokerStopped');
    expect(brokerState(replay.engine.getSnapshot())[kill.command.id]).not.toBe('running');
  });

  it('a command and other work in the same millisecond: runToCommand splits them, runUntil does not', () => {
    // Find a sim time with two tasks in a row (a probe engine), then put one command before the
    // first of them and another between them: both commands share that millisecond.
    const probe = createEngine(options);
    let k = 0;
    for (let prev = -1; ; k++) {
      probe.step();
      if (probe.now() > 0 && probe.now() === prev) break;
      prev = probe.now();
    }
    // Steps 1..k reached time T at step k; step k+1 is also at T.
    const engine = createEngine(options);
    for (let i = 0; i < k; i++) engine.step();
    const T = engine.now();
    const manual = (key: string): Command => ({
      type: 'ProduceManual',
      producerId: 'p1',
      key,
      value: key,
    });
    engine.dispatch(manual('a'));
    engine.step();
    expect(engine.now()).toBe(T);
    engine.dispatch(manual('b'));
    engine.runUntil(T + 1000);
    const [first, second] = engine.commandLog;
    if (first === undefined || second === undefined) throw new Error('commands not logged');
    expect(second.t).toBe(first.t);
    expect(second.afterStep).toBe(first.afterStep + 1);

    const before = createReplay(options, engine.commandLog);
    before.runToCommand(1);
    expect(before.engine.stepsProcessed()).toBe(second.afterStep);
    expect(before.engine.commandLog).toHaveLength(1);

    const at = createReplay(options, engine.commandLog);
    at.runUntil(T);
    expect(at.engine.commandLog).toHaveLength(2);
  });

  it('branching: dispatch something else after runToCommand, then the branch log replays to the same hash', () => {
    const { log, endTime } = recordedCluster();
    const killIndex = log.findIndex((e) => e.command.type === 'KillBroker');
    const replay = createReplay(options, log);
    const branchEvents = collect(replay);
    replay.runToCommand(killIndex);
    // Continue from here: kill a different broker instead, then run on.
    const other: Command = { type: 'KillBroker', id: 'b3' };
    expect(replay.engine.dispatch(other)).toEqual({ ok: true });
    replay.engine.runUntil(endTime);
    const branchLog = replay.engine.commandLog;
    expect(branchLog).toHaveLength(killIndex + 1);
    expect(branchLog[killIndex]?.command).toEqual(other);

    const again: EngineEvent[] = [];
    replayCommandLog(options, branchLog, (e) => again.push(e)).runUntil(endTime);
    expect(hashEvents(again)).toBe(hashEvents(branchEvents));
    // And it really is a different future from the recorded one.
    expect(hashEvents(branchEvents)).not.toBe(hashEvents(recordedCluster().events));
  });

  it('refuses to go on once the engine was dispatched to directly', () => {
    const { log } = recordedCluster();
    const replay = createReplay(options, log);
    replay.runToCommand(0);
    replay.engine.dispatch({ type: 'KillBroker', id: 'b3' });
    expect(() => {
      replay.runUntil(replay.engine.now() + 1000);
    }).toThrow(/replay released/);
    expect(() => replay.step()).toThrow(/replay released/);
  });

  it('rejects bad targets', () => {
    const { log } = recordedCluster();
    const replay = createReplay(options, log);
    replay.runUntil(9000); // past the first command
    expect(() => {
      replay.runToCommand(0);
    }).toThrow(RangeError);
    expect(() => {
      replay.runToCommand(log.length);
    }).toThrow(RangeError);
    expect(() => {
      replay.runUntil(8999);
    }).toThrow(/backwards/);
  });

  it('a log from another seed diverges with a clear error', () => {
    const { log, endTime } = recordedCluster();
    // Same topology, different seed: the step counts no longer line up.
    const replay = createReplay({ seed: seed + 1, topology: clusterTopology }, log);
    expect(() => {
      replay.runUntil(endTime);
    }).toThrow(/replay diverged at entry \d+/);
  });

  it('tampered logs diverge with a clear error, not a silent wrong run', () => {
    const { log } = recordedCluster();
    const first = log[0];
    if (first === undefined) throw new Error('scene has no commands');
    const tamper = (patch: Partial<typeof first>) => [{ ...first, ...patch }];
    // More steps than the run ever has: runs out of work (through runUntil and through step).
    const empty = { seed: 1, topology: {} };
    const runOut = [{ ...first, afterStep: 5 }];
    expect(() => {
      createReplay(empty, runOut).runUntil(first.t);
    }).toThrow(/ran out at 0/);
    expect(() => createReplay(empty, runOut).step()).toThrow(/ran out at 0/);
    // The steps before the command already went past its time.
    expect(() => {
      createReplay(options, tamper({ t: 0 })).runToCommand(0);
    }).toThrow(/replay diverged at entry 0: expected step/);
    // Work due before the command's time would be skipped.
    expect(() => {
      createReplay(options, tamper({ afterStep: 0 })).runToCommand(0);
    }).toThrow(/replay diverged at entry 0: cannot advance/);
    // The command is rejected on replay.
    const rejected = createReplay(options, tamper({ command: { type: 'KillBroker', id: 'nope' } }));
    rejected.runToCommand(0);
    expect(() => rejected.step()).toThrow(/replay diverged at entry 0: .*nope/);
    expect(createReplay(empty, []).step()).toBe(false);
    expect(() => {
      createReplay(empty, []).runToCommand(0);
    }).toThrow(/already applied/);
  });

  it('keeps its own copy of the log', () => {
    const { log, endTime } = recordedCluster();
    const growing = [...log];
    const replay = createReplay(options, growing);
    growing.push({ t: endTime, afterStep: 0, command: { type: 'KillBroker', id: 'b1' } });
    replay.runUntil(endTime);
    expect(replay.engine.commandLog).toEqual(log);
  });

  it('an empty log replays as a plain run', () => {
    const replay = createReplay(options, []);
    expect(replay.done).toBe(true);
    const replayed = collect(replay);
    replay.runUntil(5000);
    const plain = createEngine(options);
    const hasher = createEventHasher();
    plain.on(hasher.add);
    plain.runUntil(5000);
    expect(hashEvents(replayed)).toBe(hasher.digest());
    expect(replay.step()).toBe(true); // tasks are still queued
  });
});
