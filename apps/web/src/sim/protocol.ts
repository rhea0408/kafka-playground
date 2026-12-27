/**
 * The worker frame protocol (milestone M2 Q4, architecture §4.1): types shared by the sim host in
 * the worker and the main-thread client. Everything here is plain data, so it crosses
 * `postMessage` by structured clone. No DOM or worker globals: this file is type-checked under
 * both the DOM and the WebWorker lib.
 */

import {
  applyDiff,
  type Command,
  type CommandLogEntry,
  type DispatchResult,
  type EngineEvent,
  type EngineSnapshot,
  type SimTime,
  type SnapshotDiff,
} from '@kp/engine';
import type { TopologyInput } from '@kp/schema';
import type { LagSample } from './run-recorder.ts';

/** Sim speed limits (architecture §4.1: 0.25×–10×). */
export const MIN_SPEED = 0.25;
export const MAX_SPEED = 10;

/**
 * Events the host keeps for history and late subscribers (NFR-2.9). The main thread's event list
 * keeps the same number (simStore), so a late subscriber's history fills it exactly.
 */
export const EVENT_HISTORY_SIZE = 10_000;

/**
 * Records per partition the host's snapshots carry (engine `snapshotRecordsPerPartition`): the
 * Partition log tab's "Show older" reaches back this far (M2-T11). Diff frames only send newly
 * appended records, so a deeper window costs memory, not bandwidth.
 */
export const SNAPSHOT_RECORDS_PER_PARTITION = 200;

/** Result of a host call that can be refused. Same shape as the engine's `DispatchResult`. */
export type HostResult = DispatchResult;

/** Why the host refuses `dispatch` in the past (Q2). */
export const PAST_DISPATCH_REASON =
  'You are viewing the past. Go back to live, or continue from here, to change the run.';
/** Why `continueFromHere` waits after a `preview`. */
export const PREVIEW_REASON = 'Release the scrubber first: the preview is approximate.';
/** Why `continueFromHere` waits during a rebuild. */
export const REBUILDING_REASON = 'The past is being rebuilt. Wait for it, or go back to live.';
/** What a `rewindTo` resolves with when a newer request cancelled it: not an error to show. */
export const CANCELLED_REASON = 'Cancelled by a newer request.';

export interface InitOptions {
  readonly seed: number;
  readonly topology: TopologyInput;
  /** One-way network delay between machines, sim ms (engine default 1). Set by some scenes (M4-T12). */
  readonly networkDelayMs?: number;
}

/**
 * What the frame shows (M4b, architecture §4.7): the live run, or the past (a rebuilt moment of the
 * recorded run, or a keyframe preview while dragging). The past is read-only.
 */
export type SimMode = 'live' | 'past';

/** A rebuild of the past in progress (M4b-T2): sent only when it takes more than one slice. */
export interface RebuildProgress {
  /** 0 to 1: sim time rebuilt so far over the target time. */
  readonly progress: number;
}

interface FrameBase {
  /** Host-wide frame counter: increases with every frame sent, never reset. */
  readonly frame: number;
  /** Sim time of the snapshot the frame brings the subscriber to. */
  readonly t: SimTime;
  readonly playing: boolean;
  readonly speed: number;
  readonly mode: SimMode;
  /** Sim time at the live end of the run. Equal to `t` while live. */
  readonly liveT: SimTime;
  /** A rebuild of the past in progress, else null. */
  readonly rebuild: RebuildProgress | null;
  /**
   * Every event emitted since the previous frame, in order. Never dropped or repeated within a
   * mode; a full frame starts over.
   */
  readonly events: readonly EngineEvent[];
  /**
   * Lag samples of the live run recorded since the previous frame (M4b-T3), for the lag chart.
   * Only the live run records them; a full frame sends the whole series in `lagHistory`.
   */
  readonly lag: readonly LagSample[];
}

/**
 * Why a full frame was sent: `init` (init or reset), `subscribe` (a new subscriber), `preview` (a
 * keyframe while dragging), `past` (a rebuilt moment), `live` (back to live, by request or at the
 * end of the recorded run), `branch` (continue from here).
 */
export type FullFrameReason = 'init' | 'subscribe' | 'preview' | 'past' | 'live' | 'branch';

/**
 * A full snapshot: sent after `init` / `reset`, as the first frame of a new subscriber, and when
 * the mode or the viewed moment jumps (M4b). `history` holds the recent, already-delivered events
 * up to that moment (the past's own when in the past), for the event list only (don't animate
 * them). It is empty after `init` / `reset`.
 */
export interface FullFrame extends FrameBase {
  readonly kind: 'full';
  readonly reason: FullFrameReason;
  readonly snapshot: EngineSnapshot;
  readonly history: readonly EngineEvent[];
  /** Every lag sample of the live run kept so far (after a branch: only up to the branch). */
  readonly lagHistory: readonly LagSample[];
}

/** Changes since the previous frame: `applyDiff(previousSnapshot, diff)`. */
export interface DiffFrame extends FrameBase {
  readonly kind: 'diff';
  readonly diff: SnapshotDiff;
}

export type SimFrame = FullFrame | DiffFrame;

/** The snapshot a subscriber holds after `frame`, given the one it held before (null at first). */
export function applyFrame(prev: EngineSnapshot | null, frame: SimFrame): EngineSnapshot {
  if (frame.kind === 'full') return frame.snapshot;
  if (prev === null) throw new Error('Diff frame before a full frame');
  return applyDiff(prev, frame.diff);
}

export type FrameListener = (frame: SimFrame) => void;

export interface HostStatus {
  readonly initialised: boolean;
  readonly playing: boolean;
  readonly speed: number;
  /** Sim time of what is shown: the viewed moment in the past. */
  readonly t: SimTime;
  readonly mode: SimMode;
  /** Sim time at the live end of the run. */
  readonly liveT: SimTime;
  readonly rebuilding: boolean;
}

/**
 * Where to rewind to (M4b-T2): a sim time (every task and command at or before it applied), or
 * just before a logged command, by its index in `commandLog()` ("just before the kill": a kill
 * and other work can share one millisecond).
 */
export type RewindTarget = { readonly t: SimTime } | { readonly beforeCommand: number };

/** Result of `step()`: whether a task was processed, and the sim time after it. */
export interface StepResult {
  readonly stepped: boolean;
  readonly t: SimTime;
}

/**
 * What the worker exposes over Comlink. `SimHost` implements it directly; the worker only adds
 * proxy bookkeeping to `subscribe` / `unsubscribe`.
 */
export interface SimApi {
  init: (options: InitOptions) => HostResult;
  dispatch: (command: Command) => DispatchResult;
  play: () => void;
  pause: () => void;
  /** Pauses, then processes exactly one scheduled task. */
  step: () => StepResult;
  /** Pauses, then advances sim time by `ms` (a positive integer). */
  stepBy: (ms: number) => HostResult;
  setSpeed: (speed: number) => HostResult;
  /** Fresh engine from the same seed and initial topology; clears the command log. Pauses. */
  reset: () => void;
  /** Registers a frame listener and sends it a full frame at once. Returns a token. */
  subscribe: (onFrame: FrameListener) => number;
  unsubscribe: (token: number) => void;
  status: () => HostStatus;
  /** Accepted commands since `init` / `reset`, for replay and the T12 determinism test. */
  commandLog: () => readonly CommandLogEntry[];
  /**
   * FNV-1a hash of every event since `init` / `reset` (engine `hashEvents`), computed by replaying
   * the command log. Slow for long runs; meant for tests and diagnostics.
   */
  eventLogHash: () => string;
  /** The ring buffer's events, oldest first (the past's own while in the past). */
  eventHistory: () => readonly EngineEvent[];
  /**
   * Enters the past at `target` (M4b, architecture §4.7): pauses the live run, rebuilds that moment
   * by replaying the command log in slices that don't block the worker, then sends a full frame
   * (`reason: 'past'`). A target at or after the live end goes back to live. A newer `rewindTo`,
   * `backToLive`, `reset` or `init` cancels it: it then resolves `{ ok: false }`. In the past,
   * `play` / `step` / `stepBy` watch the recorded run (commands included) and `dispatch` is
   * refused; reaching the live end returns to live, paused.
   */
  rewindTo: (target: RewindTarget) => Promise<HostResult>;
  /**
   * While dragging the scrubber (M4b-T3): shows at once the newest keyframe at or before `t`
   * (`reason: 'preview'`, `mode: 'past'`). It can be up to one keyframe interval old; call
   * `rewindTo` on release for the exact state. Cancels a running rebuild. A time at or after the
   * live end goes back to live. Read-only like the past: play, step and dispatch wait for
   * `rewindTo`.
   */
  preview: (t: SimTime) => HostResult;
  /** Leaves the past (or cancels a rebuild): the live run, paused, unchanged. */
  backToLive: () => void;
  /**
   * Makes the viewed moment the new live run and drops the recorded run after it (Q1, Q3). The
   * command log then holds only the commands before that moment. Refused outside the past or
   * while a rebuild runs.
   */
  continueFromHere: () => HostResult;
}
