/**
 * createEngine: the public entry point. Wraps the kernel (clock, queue, RNG, event stream) with
 * engine state, command handling and the command log (architecture §4.1, §4.4).
 */

import { parseTopology, type TopologyInput } from '@kp/schema';
import { applyCommand } from './commands/apply.ts';
import type { Command, CommandLogEntry, DispatchResult, LoggedCommand } from './commands/index.ts';
import { assertSimTime, type SimTime } from './core/clock.ts';
import { createKernel, type Kernel } from './core/kernel.ts';
import type { EngineEvent, EngineEventPayload } from './events/index.ts';
import type { EngineContext } from './model/context.ts';
import { createState } from './model/state.ts';
import type { EngineTask } from './model/tasks.ts';
import { runTask } from './protocols/index.ts';
import { buildSnapshot, type EngineSnapshot } from './snapshot/index.ts';

export interface EngineOptions {
  readonly seed: number;
  /** Initial components and connections. Loaded at t=0 without events or command-log entries. */
  readonly topology?: TopologyInput;
  /** How many recent records per partition snapshots include. Default 20. */
  readonly snapshotRecordsPerPartition?: number;
  /** Fixed one-way client↔broker network latency in sim ms. Default 1. */
  readonly networkDelayMs?: number;
}

/** EngineOptions.networkDelayMs when none is given. */
export const DEFAULT_NETWORK_DELAY_MS = 1;

export interface Engine {
  /** Validates and applies a command at the current sim time. Accepted commands are logged. */
  readonly dispatch: (command: Command) => DispatchResult;
  /** Processes the next scheduled task. Returns false when nothing is queued. */
  readonly step: () => boolean;
  /** Processes every task scheduled at or before `t`, then sets the clock to exactly `t`. */
  readonly runUntil: (t: SimTime) => void;
  readonly now: () => SimTime;
  /** Number of scheduled tasks processed so far (recorded in the command log as `afterStep`). */
  readonly stepsProcessed: () => number;
  readonly getSnapshot: () => EngineSnapshot;
  readonly on: (listener: (event: EngineEvent) => void) => () => void;
  readonly commandLog: readonly CommandLogEntry[];
}

export function createEngine(options: EngineOptions): Engine {
  return createEngineInternal(options).engine;
}

/**
 * The engine plus its kernel and context. Internal: used by replay and by tests that need to
 * inject a task (e.g. a coordinator answer); not exported from the package.
 */
export function createEngineInternal(options: EngineOptions): {
  engine: Engine;
  kernel: Kernel<EngineTask, EngineEventPayload>;
  context: EngineContext;
} {
  const networkDelayMs = options.networkDelayMs ?? DEFAULT_NETWORK_DELAY_MS;
  assertSimTime(networkDelayMs);
  let loading = true;
  const kernel = createKernel<EngineTask, EngineEventPayload>({
    seed: options.seed,
    // Tasks only run from step()/runUntil(), after `context` below is initialised.
    handleTask: (task) => {
      runTask(context, task);
    },
  });
  const context: EngineContext = {
    kernel,
    state: createState(),
    emit: (event) => {
      if (!loading) kernel.emit(event);
    },
    config: { networkDelayMs },
  };

  loadTopology(context, options.topology ?? {});
  loading = false;

  const commandLog: CommandLogEntry[] = [];
  const recordsPerPartition = options.snapshotRecordsPerPartition ?? 20;

  const engine: Engine = {
    dispatch: (command) => {
      const t = kernel.now();
      const afterStep = kernel.stepsProcessed();
      const result = applyCommand(context, command);
      if (!result.ok) return result;
      if (result.logged === null) return { ok: true }; // accepted, but it changed nothing
      // Plain JSON copy, so a caller mutating its object later cannot rewrite history.
      const logged = JSON.parse(JSON.stringify(result.logged)) as LoggedCommand;
      commandLog.push({ t, afterStep, command: logged });
      return { ok: true };
    },
    step: kernel.step,
    runUntil: kernel.runUntil,
    now: kernel.now,
    stepsProcessed: kernel.stepsProcessed,
    getSnapshot: () => buildSnapshot(context.state, kernel.now(), { recordsPerPartition }),
    on: kernel.on,
    commandLog,
  };
  return { engine, kernel, context };
}

/** Builds the initial topology through the same handlers as commands, so the same rules apply. */
function loadTopology(ctx: EngineContext, input: TopologyInput): void {
  const parsed = parseTopology(input);
  if (!parsed.ok) throw new Error(`Invalid topology:\n${parsed.errors.join('\n')}`);
  const { brokers, topics, producers, consumers, connections } = parsed.value;
  const commands: Command[] = [
    ...[...brokers, ...topics, ...producers, ...consumers].map((component): Command => ({
      type: 'AddComponent',
      component,
    })),
    ...connections.map(({ from, to }): Command => ({ type: 'Connect', from, to })),
  ];
  for (const command of commands) {
    const result = applyCommand(ctx, command);
    if (!result.ok) throw new Error(`Invalid topology: ${result.reason}`);
  }
}

/**
 * A replay of a recorded run that can stop anywhere (architecture §4.7, ADR 0007). It drives a
 * fresh engine built from the same options and puts each logged command back at its exact place:
 * after `afterStep` tasks, at sim time `t`. Determinism (NFR-4.1) makes the engine's state and
 * events at any point identical to the original run's at that point.
 *
 * Read `engine` freely, but don't dispatch on it while the replay is still in use: a command the
 * log doesn't hold makes every later call throw. Dispatching on it after the last replay call is
 * how a run branches ("Continue from here"): `engine.commandLog` then holds only the commands
 * applied so far, so it is already the branch's log.
 */
export interface Replay {
  readonly engine: Engine;
  /**
   * Applies every task and every logged command with time ≤ `t`, in their original order, then
   * sets the clock to exactly `t`. Throws if `t` is before the engine's clock.
   */
  readonly runUntil: (t: SimTime) => void;
  /**
   * Processes one unit of work: the next logged command if it is due now, else the next task.
   * Returns false when no command is left and nothing is queued.
   */
  readonly step: () => boolean;
  /**
   * Stops just before logged command `index` is applied: every earlier command and every task
   * before it have run, and the clock is at the command's time. "Just before the kill" needs
   * this, because a kill and other work can share one millisecond. Throws for an index already
   * applied or outside the log.
   */
  readonly runToCommand: (index: number) => void;
  /** Index of the next logged command to apply (`log.length` once every command is applied). */
  readonly nextCommand: number;
  /** True once every logged command has been applied. Tasks may still be queued. */
  readonly done: boolean;
}

/**
 * Creates a replay of `log` on a fresh engine built from `options` (see `Replay`). Nothing runs
 * until a method is called; subscribe to `engine.on` first to see every replayed event. A log
 * that doesn't match the options (another seed, topology or engine version) throws "replay
 * diverged" when the mismatch is found.
 */
export function createReplay(options: EngineOptions, recorded: readonly CommandLogEntry[]): Replay {
  // Our own copy: the caller may pass a live engine's log, which grows if that engine goes on.
  const log = [...recorded];
  const { engine, kernel } = createEngineInternal(options);
  let next = 0;

  const diverged = (message: string): Error =>
    new Error(`replay diverged at entry ${String(next)}: ${message}`);

  /** Throws if someone dispatched on the engine behind the replay's back. */
  const checkOwnership = (): void => {
    if (engine.commandLog.length !== next) {
      throw new Error(
        `replay released: the engine has ${String(engine.commandLog.length)} logged commands, the replay applied ${String(next)}`,
      );
    }
  };

  /** Runs tasks up to the next command's `afterStep` and moves the clock to its time. */
  const reachNextCommand = (entry: CommandLogEntry): void => {
    while (kernel.stepsProcessed() < entry.afterStep) {
      if (!kernel.step()) {
        throw diverged(
          `expected ${String(entry.afterStep)} steps, ran out at ${String(kernel.stepsProcessed())}`,
        );
      }
    }
    if (kernel.stepsProcessed() !== entry.afterStep || kernel.now() > entry.t) {
      throw diverged(
        `expected step ${String(entry.afterStep)} at t=${String(entry.t)}, at step ${String(kernel.stepsProcessed())} t=${String(kernel.now())}`,
      );
    }
    try {
      kernel.advanceTo(entry.t); // throws if a task is due before the command's time
    } catch (error) {
      throw diverged(error instanceof Error ? error.message : String(error));
    }
  };

  const applyNextCommand = (): void => {
    const entry = log[next];
    if (entry === undefined) throw new Error('no logged command left');
    reachNextCommand(entry);
    const result = engine.dispatch(entry.command);
    if (!result.ok) throw diverged(result.reason);
    if (engine.commandLog.length !== next + 1) throw diverged('the command changed nothing');
    next++;
  };

  return {
    engine,
    runUntil: (t) => {
      checkOwnership();
      assertSimTime(t);
      if (t < kernel.now()) {
        throw new RangeError(
          `runUntil cannot go backwards: now=${String(kernel.now())}, t=${String(t)}`,
        );
      }
      for (let entry = log[next]; entry !== undefined && entry.t <= t; entry = log[next]) {
        applyNextCommand();
      }
      // Every task due at or before t now comes before the next command's afterStep: when it
      // was dispatched, nothing earlier than its time was queued.
      kernel.runUntil(t);
    },
    step: () => {
      checkOwnership();
      const entry = log[next];
      // At or past its afterStep: apply it (reachNextCommand throws if the run went past it).
      if (entry !== undefined && kernel.stepsProcessed() >= entry.afterStep) {
        applyNextCommand();
        return true;
      }
      if (kernel.step()) return true;
      if (entry !== undefined) {
        throw diverged(
          `expected ${String(entry.afterStep)} steps, ran out at ${String(kernel.stepsProcessed())}`,
        );
      }
      return false;
    },
    runToCommand: (index) => {
      checkOwnership();
      if (!Number.isInteger(index) || index < next || index >= log.length) {
        throw new RangeError(
          next >= log.length
            ? `runToCommand(${String(index)}): every logged command is already applied`
            : `runToCommand(${String(index)}): expected an index from ${String(next)} to ${String(log.length - 1)}`,
        );
      }
      while (next < index) applyNextCommand();
      const entry = log[index];
      if (entry !== undefined) reachNextCommand(entry);
    },
    get nextCommand() {
      return next;
    },
    get done() {
      return next >= log.length;
    },
  };
}

/**
 * Builds a fresh engine and replays `log` on it (a `Replay` run until its last command). For each
 * entry it processes exactly `afterStep` tasks, moves the clock to `t` without running tasks due
 * at `t`, then dispatches the command. With the same options this reproduces the original run
 * event for event (NFR-4.1). `onEvent` sees every replayed event, including those emitted before
 * the first command.
 */
export function replayCommandLog(
  options: EngineOptions,
  log: readonly CommandLogEntry[],
  onEvent?: (event: EngineEvent) => void,
): Engine {
  const replay = createReplay(options, log);
  if (onEvent !== undefined) replay.engine.on(onEvent);
  if (log.length > 0) {
    replay.runToCommand(log.length - 1);
    replay.step(); // applies the last command
  }
  return replay.engine;
}
