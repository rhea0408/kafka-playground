/**
 * A rebuild whose replay throws (an engine bug, e.g. "replay diverged") must not leave the host
 * stuck in a rebuild (M4b-T2 review). `createReplay` is wrapped to throw on demand.
 */

import type { TopologyInput } from '@kp/schema';
import { describe, expect, it, vi } from 'vitest';
import type * as EngineModule from '@kp/engine';
import { fakeWorld } from '../test/fake-world.ts';
import type { SimFrame } from './protocol.ts';
import { SimHost } from './sim-host.ts';

const failure = vi.hoisted(() => ({ armed: false }));

vi.mock('@kp/engine', async (importOriginal) => {
  const engine = await importOriginal<typeof EngineModule>();
  return {
    ...engine,
    createReplay: (...args: Parameters<typeof engine.createReplay>) => {
      const replay = engine.createReplay(...args);
      return {
        get engine() {
          return replay.engine;
        },
        runUntil: (t: number) => {
          if (failure.armed) throw new Error('replay diverged at entry 0: test');
          replay.runUntil(t);
        },
        step: () => replay.step(),
        runToCommand: (i: number) => {
          replay.runToCommand(i);
        },
        get nextCommand() {
          return replay.nextCommand;
        },
        get done() {
          return replay.done;
        },
      };
    },
  };
});

const topology: TopologyInput = {
  brokers: [{ kind: 'broker', id: 'b1' }],
  topics: [{ kind: 'topic', id: 't', partitions: 1 }],
  producers: [{ kind: 'producer', id: 'p', ratePerSec: 10 }],
  connections: [{ from: 'p', to: 't' }],
};

describe('SimHost rebuild failure', () => {
  it('a replay that throws rejects rewindTo and leaves the host live and usable', async () => {
    const world = fakeWorld();
    const host = new SimHost(world.options);
    host.init({ seed: 1, topology });
    const frames: SimFrame[] = [];
    host.subscribe((f) => frames.push(f));
    host.stepBy(5000);

    failure.armed = true;
    await expect(host.rewindTo({ t: 2000 })).rejects.toThrow(/replay diverged/);
    failure.armed = false;
    expect(host.status()).toMatchObject({ mode: 'live', rebuilding: false, t: 5000 });
    expect(frames.at(-1)).toMatchObject({ kind: 'full', reason: 'live', mode: 'live' });
    expect(host.dispatch({ type: 'ProduceManual', producerId: 'p', key: 'k', value: 'v' })).toEqual(
      {
        ok: true,
      },
    );
    expect(await host.rewindTo({ t: 2000 })).toEqual({ ok: true });
    expect(host.status()).toMatchObject({ mode: 'past', t: 2000 });
  });
});
