/**
 * The command path (architecture §5, CLAUDE.md rule 3): every canvas edit and sim control goes
 * through here. Edits become engine commands; `topologyStore` changes only after the engine
 * accepted one, so the canvas never shows something the engine refused. A refusal shows a warning
 * toast with the engine's reason.
 *
 * The module talks to a `SimPort`: the worker client in the app, an in-process `SimHost` in tests.
 */

import type { Command, ConfigPatch, DispatchResult, SimTime } from '@kp/engine';
import { parseComponent, type Component, type ComponentKind } from '@kp/schema';
import { groupNodeId, membersOf } from '../canvas/flow-mapping.ts';
import {
  CANCELLED_REASON,
  type RewindTarget,
  type SimApi,
  type StepResult,
} from '../sim/protocol.ts';
import {
  findComponent,
  nextComponentId,
  toTopologyInput,
  useTopologyStore,
  withComponentAdded,
  withComponentRemoved,
  withComponentReplaced,
  withConnection,
  withoutConnection,
  withPosition,
  type TopologyState,
  type XYPosition,
} from '../stores/topology-store.ts';
import { deselect, pushToast } from '../stores/ui-store.ts';
import { restoreLiveTopology } from '../timeline/past-topology.ts';

type Promisable<T> = T | Promise<T>;
type PortMethod<K extends keyof SimApi> = (
  ...args: Parameters<SimApi[K]>
) => Promisable<ReturnType<SimApi[K]>>;

/** The part of the sim API the actions use, sync (SimHost) or async (Comlink `Remote<SimApi>`). */
export interface SimPort {
  readonly init: PortMethod<'init'>;
  readonly dispatch: PortMethod<'dispatch'>;
  readonly play: PortMethod<'play'>;
  readonly pause: PortMethod<'pause'>;
  readonly step: PortMethod<'step'>;
  readonly setSpeed: PortMethod<'setSpeed'>;
  readonly preview: PortMethod<'preview'>;
  readonly rewindTo: PortMethod<'rewindTo'>;
  readonly backToLive: PortMethod<'backToLive'>;
  readonly continueFromHere: PortMethod<'continueFromHere'>;
}

export type AddResult =
  { readonly ok: true; readonly id: string } | { readonly ok: false; readonly reason: string };

/** Config for a new component: anything but `kind`; `id` is generated when left out. */
export type NewComponentConfig = Readonly<Record<string, unknown>> & { readonly id?: string };

export interface Actions {
  /** Starts the engine from the current canvas. Also what Reset does. */
  readonly init: () => Promise<DispatchResult>;
  readonly addComponent: (
    kind: ComponentKind,
    position: XYPosition,
    config?: NewComponentConfig,
  ) => Promise<AddResult>;
  readonly removeComponent: (id: string) => Promise<DispatchResult>;
  readonly connect: (from: string, to: string) => Promise<DispatchResult>;
  readonly disconnect: (from: string, to: string) => Promise<DispatchResult>;
  readonly updateConfig: (id: string, patch: ConfigPatch) => Promise<DispatchResult>;
  /**
   * Kafka can't change a topic's replication factor in place (that takes a partition
   * reassignment, v0.2): this deletes the topic and creates it again with `replicationFactor`,
   * keeping its config, position and connections. Its records and committed offsets are gone.
   */
  readonly recreateTopic: (id: string, replicationFactor: number) => Promise<DispatchResult>;
  /** UI only: positions never reach the engine. */
  readonly moveNode: (id: string, position: XYPosition) => void;
  readonly produceManual: (
    producerId: string,
    key: string | null,
    value: string,
  ) => Promise<DispatchResult>;
  /** Crash: no commit, no LeaveGroup; the group notices after session.timeout.ms. */
  readonly killConsumer: (id: string) => Promise<DispatchResult>;
  /** Graceful close(): finish the batch, commit, LeaveGroup (M3 Q8). */
  readonly stopConsumer: (id: string) => Promise<DispatchResult>;
  readonly restartConsumer: (id: string) => Promise<DispatchResult>;
  /** Crash a broker: the controller fences it after broker.session.timeout.ms (M4). */
  readonly killBroker: (id: string) => Promise<DispatchResult>;
  /** Controlled shutdown: leaders move first, then the broker stops (M4). */
  readonly stopBroker: (id: string) => Promise<DispatchResult>;
  readonly restartBroker: (id: string) => Promise<DispatchResult>;
  readonly play: () => Promise<void>;
  readonly pause: () => Promise<void>;
  readonly step: () => Promise<StepResult | null>;
  readonly setSpeed: (speed: number) => Promise<DispatchResult>;
  /**
   * Sim state back to t = 0 with the canvas as it is now (see M2-decisions T5). In the past, "as
   * it is now" is the live canvas: reset ends the past (M4b-T6).
   */
  readonly reset: () => Promise<DispatchResult>;
  /** While dragging the scrubber: the newest keyframe at or before `t`, approximate (M4b-T6). */
  readonly preview: (t: SimTime) => Promise<DispatchResult>;
  /**
   * Shows the exact state at a moment of the run (read-only). A rewind that a newer one cancelled
   * resolves `{ ok: false }` without a toast.
   */
  readonly rewindTo: (target: RewindTarget) => Promise<DispatchResult>;
  /** Leaves the past: the live run, paused, as it was. */
  readonly backToLive: () => Promise<void>;
  /** Makes the viewed moment the live run; the recorded run after it is dropped. */
  readonly continueFromHere: () => Promise<DispatchResult>;
}

export interface ActionsOptions {
  readonly sim: SimPort;
  readonly seed: number;
}

const errorReason = (error: unknown): string =>
  error instanceof Error ? error.message : String(error);

export function createActions({ sim, seed }: ActionsOptions): Actions {
  const topology = (): TopologyState => useTopologyStore.getState();
  const setTopology = (state: TopologyState): void => {
    useTopologyStore.setState(state, true);
  };

  /** Shows a refusal (or a failed call) as a warning toast and passes the result on. */
  const report = (result: DispatchResult): DispatchResult => {
    if (!result.ok) pushToast('warning', result.reason);
    return result;
  };

  /** Runs a host call; an exception (e.g. the worker died) becomes a refusal. */
  const call = async <T>(run: () => Promisable<T>): Promise<T | { ok: false; reason: string }> => {
    try {
      return await run();
    } catch (error) {
      return { ok: false, reason: errorReason(error) };
    }
  };

  /** Sends a command; on success applies `onOk` to the topology store. */
  const send = async (
    command: Command,
    onOk?: (state: TopologyState) => TopologyState,
  ): Promise<DispatchResult> => {
    const result = report(await call(() => sim.dispatch(command)));
    if (result.ok && onOk !== undefined) setTopology(onOk(topology()));
    return result;
  };

  /** Ids of components whose AddComponent is on its way to the worker. */
  const pendingIds = new Set<string>();

  const init = async (): Promise<DispatchResult> =>
    report(
      await call(() => {
        const state = topology();
        return sim.init({
          seed,
          topology: toTopologyInput(state),
          ...(state.networkDelayMs === undefined ? {} : { networkDelayMs: state.networkDelayMs }),
        });
      }),
    );

  return {
    init,
    reset: () => {
      restoreLiveTopology();
      return init();
    },

    addComponent: async (kind, position, config = {}) => {
      // Reserve the id until the engine answers, so two quick drops don't both pick "p2" (F-f).
      const id = config.id ?? nextComponentId(topology(), kind, pendingIds);
      pendingIds.add(id);
      const input = { ...config, kind, id };
      const result = await send({ type: 'AddComponent', component: input as Component }).finally(
        () => pendingIds.delete(id),
      );
      if (!result.ok) return result;
      // The engine accepted the same input, so parsing (to fill in defaults) cannot fail.
      const parsed = parseComponent(input);
      if (!parsed.ok)
        throw new Error(`Accepted component failed to parse: ${parsed.errors.join(' ')}`);
      setTopology(withComponentAdded(topology(), parsed.value, position));
      return { ok: true, id };
    },

    // One RemoveComponent: the engine drops the component's connections in the same step
    // (commands/apply.ts), so the UI drops its edges locally instead of sending Disconnects.
    removeComponent: async (id) => {
      const removed = findComponent(topology(), id);
      const result = await send({ type: 'RemoveComponent', id }, (s) =>
        withComponentRemoved(s, id),
      );
      if (!result.ok) return result;
      deselect(id);
      // The last member of a group takes the group node with it (M3-T8).
      if (removed?.kind === 'consumer' && membersOf(topology(), removed.groupId).length === 0) {
        deselect(groupNodeId(removed.groupId));
      }
      return result;
    },

    connect: (from, to) =>
      send({ type: 'Connect', from, to }, (s) => withConnection(s, { from, to })),

    disconnect: (from, to) =>
      send({ type: 'Disconnect', from, to }, (s) => withoutConnection(s, { from, to })),

    recreateTopic: async (id, replicationFactor) => {
      const state = topology();
      const current = findComponent(state, id);
      if (current?.kind !== 'topic') return report({ ok: false, reason: `${id} is not a topic.` });
      const position = state.positions[id] ?? { x: 0, y: 0 };
      const links = state.connections.filter((c) => c.from === id || c.to === id);
      const { kind: _kind, ...config } = current;
      const removed = await send({ type: 'RemoveComponent', id }, (s) =>
        withComponentRemoved(s, id),
      );
      if (!removed.ok) return removed;
      const input = { ...config, replicationFactor, kind: 'topic' as const, id };
      const added = await send({ type: 'AddComponent', component: input });
      if (!added.ok) {
        // Put the old topic back (empty), so the canvas doesn't lose the node.
        await send({ type: 'AddComponent', component: current });
        setTopology(withComponentAdded(topology(), current, position));
        for (const c of links) await send({ type: 'Connect', from: c.from, to: c.to });
        setTopology(links.reduce((s, c) => withConnection(s, c), topology()));
        return added;
      }
      const parsed = parseComponent(input);
      if (!parsed.ok) throw new Error(`Accepted topic failed to parse: ${parsed.errors.join(' ')}`);
      setTopology(withComponentAdded(topology(), parsed.value, position));
      for (const c of links) {
        await send({ type: 'Connect', from: c.from, to: c.to }, (s) => withConnection(s, c));
      }
      return { ok: true };
    },

    updateConfig: async (id, patch) => {
      const result = await send({ type: 'UpdateConfig', id, patch });
      if (!result.ok) return result;
      const current = findComponent(topology(), id);
      if (current === undefined) return result;
      // Same merge as the engine (commands/update-config.ts): current config + patch, re-parsed.
      const parsed = parseComponent({ ...current, ...patch, id, kind: current.kind });
      if (!parsed.ok)
        throw new Error(`Accepted update failed to parse: ${parsed.errors.join(' ')}`);
      setTopology(withComponentReplaced(topology(), parsed.value));
      return result;
    },

    moveNode: (id, position) => {
      if (findComponent(topology(), id) === undefined) return;
      setTopology(withPosition(topology(), id, position));
    },

    produceManual: (producerId, key, value) =>
      send({ type: 'ProduceManual', producerId, key, value }),
    killConsumer: (id) => send({ type: 'KillConsumer', id }),
    stopConsumer: (id) => send({ type: 'StopConsumer', id }),
    restartConsumer: (id) => send({ type: 'RestartConsumer', id }),
    killBroker: (id) => send({ type: 'KillBroker', id }),
    stopBroker: (id) => send({ type: 'StopBroker', id }),
    restartBroker: (id) => send({ type: 'RestartBroker', id }),

    play: async () => {
      report(
        await call(async () => {
          await sim.play();
          return { ok: true } as const;
        }),
      );
    },
    pause: async () => {
      report(
        await call(async () => {
          await sim.pause();
          return { ok: true } as const;
        }),
      );
    },
    step: async () => {
      const result = await call(() => sim.step());
      if ('ok' in result) {
        report(result);
        return null;
      }
      return result;
    },
    setSpeed: async (speed) => report(await call(() => sim.setSpeed(speed))),

    preview: async (t) => report(await call(() => sim.preview(t))),
    rewindTo: async (target) => {
      const result = await call(() => sim.rewindTo(target));
      if (!result.ok && result.reason === CANCELLED_REASON) return result;
      return report(result);
    },
    backToLive: async () => {
      report(
        await call(async () => {
          await sim.backToLive();
          return { ok: true } as const;
        }),
      );
    },
    continueFromHere: async () => report(await call(() => sim.continueFromHere())),
  };
}
