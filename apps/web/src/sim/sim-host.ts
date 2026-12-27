/**
 * SimHost: drives the engine in real time and pushes frames to the UI (architecture §4.1,
 * milestone M2 Q4/T4). It is a plain class with an injected wall clock and tick scheduler, so it
 * runs in Node tests with a fake clock; `sim.worker.ts` gives it `performance.now` and
 * `setTimeout` and exposes it over Comlink.
 *
 * Speed, pause and step live here and never reach the engine: they change how fast sim time is
 * driven, not what happens in it, so they are not commands and are not in the command log
 * (commands/index.ts). The engine only ever sees `runUntil(t)` / `step()` and real commands.
 *
 * Rewind (M4b, architecture §4.7, ADR 0007): the host holds up to two engines. The **live** engine
 * is the real run; it is paused and untouched while the player looks at the past. The **view**
 * engine is rebuilt by replaying the live command log (`createReplay`) and exists only in the
 * past. `continueFromHere` promotes it to live, which drops the rest of the recorded run.
 */

import {
  createEngine,
  createEventHasher,
  createReplay,
  diffSnapshot,
  isEmptyDiff,
  replayCommandLog,
  type Command,
  type CommandLogEntry,
  type DispatchResult,
  type Engine,
  type EngineEvent,
  type EngineOptions,
  type EngineSnapshot,
  type Replay,
  type SimTime,
} from '@kp/engine';
import {
  EVENT_HISTORY_SIZE,
  MAX_SPEED,
  MIN_SPEED,
  SNAPSHOT_RECORDS_PER_PARTITION,
  type DiffFrame,
  type FrameListener,
  type FullFrame,
  type FullFrameReason,
  type HostResult,
  type HostStatus,
  type InitOptions,
  type RewindTarget,
  type SimApi,
  type StepResult,
} from './protocol.ts';
import { RingBuffer } from './ring-buffer.ts';
import { RunRecorder, type Keyframe, type RunRecorderOptions } from './run-recorder.ts';

/** Minimum wall time between two run-loop frames: ~30 frames per second (architecture §4.1). */
export const FRAME_INTERVAL_MS = 33;

/**
 * Most wall time one tick may turn into sim time. A backgrounded tab throttles worker timers to
 * once a second or less; without a cap the next tick would jump minutes of sim time at once (and
 * a slow tick would make the next one slower). With the cap the sim just runs slower while the
 * tab is hidden.
 */
export const MAX_TICK_DELTA_MS = 250;

/** Most wall time one slice of a rebuild may take before it yields (M4b-T2, NFR-2.10). */
export const REBUILD_SLICE_MS = 50;

/** Sim time replayed in the first chunk of a rebuild; later chunks adapt to the measured cost. */
const FIRST_CHUNK_SIM_MS = 500;

export const PAST_DISPATCH_REASON =
  'You are viewing the past. Go back to live, or continue from here, to change the run.';
const PREVIEW_REASON = 'Release the scrubber first: the preview is approximate.';
const REBUILDING_REASON = 'The past is being rebuilt. Wait for it, or go back to live.';
const CANCELLED_REASON = 'Cancelled by a newer request.';

export interface SimHostOptions {
  /** Wall clock in ms (`performance.now` in the worker). Fractions are fine. */
  readonly now: () => number;
  /** Calls `tick` once, soon (`setTimeout(tick, 16)` in the worker). Returns a cancel function. */
  readonly scheduleTick: (tick: () => void) => () => void;
  /**
   * Calls `run` once, as soon as other messages had a chance to run (`setTimeout(run, 0)` in the
   * worker): how a rebuild yields between slices. Defaults to `scheduleTick`.
   */
  readonly scheduleSlice?: (run: () => void) => void;
  readonly frameIntervalMs?: number;
  readonly maxTickDeltaMs?: number;
  readonly historySize?: number;
  readonly rebuildSliceMs?: number;
  /** Keyframe and lag-sample intervals and limits (tests use small ones). */
  readonly recorder?: RunRecorderOptions;
}

/** The past: a replay of the recorded run and its own event history. */
interface View {
  readonly replay: Replay;
  readonly history: RingBuffer<EngineEvent>;
  /** The live command log when the replay was built (the recorded run). */
  readonly log: readonly CommandLogEntry[];
  readonly unlisten: () => void;
}

/** A rebuild in progress. */
interface Rebuild {
  readonly token: number;
  progress: number;
  /** What subscribers see while it runs (a reused view engine moves on underneath). */
  readonly shown: EngineSnapshot;
}

export class SimHost implements SimApi {
  readonly #now: () => number;
  readonly #scheduleTick: (tick: () => void) => () => void;
  readonly #scheduleSlice: (run: () => void) => void;
  readonly #frameIntervalMs: number;
  readonly #maxTickDeltaMs: number;
  readonly #historySize: number;
  readonly #sliceMs: number;

  /** The live engine. */
  #engine: Engine | null = null;
  #initial: InitOptions | null = null;
  #unlisten: (() => void) | null = null;
  /** The live run's recent events. */
  #history: RingBuffer<EngineEvent>;

  /** Keyframes and lag samples of the live run (M4b-T3). */
  readonly #recorder: RunRecorder;
  /** The past being shown, or null while live. */
  #view: View | null = null;
  /** A keyframe shown while dragging; replaces what the view shows until `rewindTo` settles. */
  #preview: Keyframe | null = null;
  #rebuild: Rebuild | null = null;
  /** Increases with every rebuild and every request that cancels one. */
  #rebuildToken = 0;

  /** Events since the last frame, from the engine shown. Bounded by one tick's work. */
  #pending: EngineEvent[] = [];

  readonly #subscribers = new Map<number, FrameListener>();
  #nextToken = 1;
  #frame = 0;
  /** What every subscriber holds (the base of the next diff); null without subscribers. */
  #lastSent: EngineSnapshot | null = null;
  #lastFrameWall = Number.NEGATIVE_INFINITY;

  #playing = false;
  #speed = 1;
  #lastWall = 0;
  /** Sub-millisecond sim time not yet run: the sim clock is an integer, wall deltas are not. */
  #carry = 0;
  #cancelTick: (() => void) | null = null;

  constructor(options: SimHostOptions) {
    this.#now = options.now;
    this.#scheduleTick = options.scheduleTick;
    this.#scheduleSlice =
      options.scheduleSlice ??
      ((run) => {
        options.scheduleTick(run);
      });
    this.#frameIntervalMs = options.frameIntervalMs ?? FRAME_INTERVAL_MS;
    this.#maxTickDeltaMs = options.maxTickDeltaMs ?? MAX_TICK_DELTA_MS;
    this.#historySize = options.historySize ?? EVENT_HISTORY_SIZE;
    this.#sliceMs = options.rebuildSliceMs ?? REBUILD_SLICE_MS;
    this.#history = new RingBuffer(this.#historySize);
    this.#recorder = new RunRecorder(options.recorder);
  }

  init(options: InitOptions): HostResult {
    // Keep our own copy: reset() rebuilds from it, and the caller may change its object later.
    const initial = structuredClone(options);
    let engine: Engine;
    try {
      engine = createEngine(engineOptions(initial));
    } catch (error) {
      return { ok: false, reason: error instanceof Error ? error.message : String(error) };
    }
    this.#initial = initial;
    this.#install(engine);
    return { ok: true };
  }

  reset(): void {
    const initial = this.#initial;
    if (initial === null) throw new Error('SimHost: call init() first');
    this.#install(createEngine(engineOptions(initial)));
  }

  dispatch(command: Command): DispatchResult {
    const engine = this.#requireEngine();
    if (this.#rebuild !== null) return { ok: false, reason: REBUILDING_REASON };
    if (this.#inPast()) return { ok: false, reason: PAST_DISPATCH_REASON };
    const result = engine.dispatch(command);
    // While playing, the next run-loop frame carries the change. While paused there is no next
    // frame, so send one now: the user must see the topology change.
    if (result.ok && !this.#playing) this.#flush(false);
    return result;
  }

  play(): void {
    this.#requireEngine();
    if (this.#playing || this.#rebuild !== null || this.#preview !== null) return;
    this.#playing = true;
    this.#lastWall = this.#now();
    this.#flush(true);
    this.#scheduleNext();
  }

  pause(): void {
    this.#requireEngine();
    if (!this.#playing) return;
    this.#stop();
    this.#flush(true);
  }

  step(): StepResult {
    const live = this.#requireEngine();
    if (this.#rebuild !== null || this.#preview !== null) {
      return { stepped: false, t: this.#shownTime() };
    }
    const wasPast = this.#view !== null;
    this.#stop();
    const view = this.#view;
    // Stopping a watch that just reached the live end already returned to live: don't step on.
    if (wasPast && view === null) return { stepped: false, t: live.now() };
    if (view === null) {
      const stepped = live.step();
      this.#flush(true);
      return { stepped, t: live.now() };
    }
    const stepped = !this.#atLiveEnd(view) && view.replay.step();
    if (this.#atLiveEnd(view)) {
      this.#enterLive('live');
      return { stepped, t: live.now() };
    }
    this.#flush(true);
    return { stepped, t: view.replay.engine.now() };
  }

  stepBy(ms: number): HostResult {
    const live = this.#requireEngine();
    if (!Number.isInteger(ms) || ms < 1) {
      return { ok: false, reason: `stepBy needs a whole number of ms ≥ 1, got ${String(ms)}` };
    }
    if (this.#rebuild !== null) return { ok: false, reason: REBUILDING_REASON };
    if (this.#preview !== null) return { ok: false, reason: PREVIEW_REASON };
    const wasPast = this.#view !== null;
    this.#stop();
    const view = this.#view;
    if (wasPast && view === null) return { ok: true }; // the watch reached the live end
    if (view === null) {
      this.#runLive(live.now() + ms);
    } else {
      const target = view.replay.engine.now() + ms;
      if (target >= live.now()) {
        this.#enterLive('live');
        return { ok: true };
      }
      view.replay.runUntil(target);
    }
    this.#flush(true);
    return { ok: true };
  }

  setSpeed(speed: number): HostResult {
    if (!Number.isFinite(speed) || speed < MIN_SPEED || speed > MAX_SPEED) {
      return {
        ok: false,
        reason: `Speed must be between ${String(MIN_SPEED)}× and ${String(MAX_SPEED)}×, got ${String(speed)}`,
      };
    }
    if (speed === this.#speed) return { ok: true };
    // Time up to now ran at the old speed.
    if (this.#playing) this.#advance();
    this.#speed = speed;
    if (this.#engine !== null) this.#flush(true);
    return { ok: true };
  }

  subscribe(onFrame: FrameListener): number {
    const token = this.#nextToken++;
    if (this.#engine !== null) {
      // Deliver what is pending to the existing subscribers first, so the new one's history
      // holds only delivered events and the next frame repeats none of them.
      this.#flush(false);
      this.#lastSent ??=
        this.#rebuild?.shown ?? this.#preview?.snapshot ?? this.#shown().getSnapshot();
      onFrame(this.#fullFrame('subscribe', this.#lastSent, this.#shownEvents()));
    }
    this.#subscribers.set(token, onFrame);
    return token;
  }

  unsubscribe(token: number): void {
    this.#subscribers.delete(token);
    if (this.#subscribers.size === 0) this.#lastSent = null;
  }

  status(): HostStatus {
    return {
      initialised: this.#engine !== null,
      playing: this.#playing,
      speed: this.#speed,
      t: this.#engine === null ? 0 : this.#shownTime(),
      mode: this.#inPast() ? 'past' : 'live',
      liveT: this.#engine?.now() ?? 0,
      rebuilding: this.#rebuild !== null,
    };
  }

  commandLog(): readonly CommandLogEntry[] {
    return [...this.#requireEngine().commandLog];
  }

  /**
   * Replays the live command log on a fresh engine to the same number of processed tasks and
   * hashes every event. Costs a full re-run, but only when called: hashing live would add ~60% to
   * the engine's CPU time at high rates (M2-decisions T4). The replay runs the same bundled
   * engine, which is what the browser-vs-Node determinism test (T12) needs. After a branch the
   * live log is the branch's log, so this is the branch's hash.
   */
  eventLogHash(): string {
    const engine = this.#requireEngine();
    const initial = this.#initial;
    if (initial === null) throw new Error('SimHost: call init() first');
    const hasher = createEventHasher();
    const replay = replayCommandLog(engineOptions(initial), engine.commandLog, (event) => {
      hasher.add(event);
    });
    // Count tasks, not time: after step() some tasks due at the current instant may still wait.
    while (replay.stepsProcessed() < engine.stepsProcessed() && replay.step()) {
      // step() does the work
    }
    return hasher.digest();
  }

  eventHistory(): readonly EngineEvent[] {
    return this.#shownEvents();
  }

  preview(t: SimTime): HostResult {
    const live = this.#requireEngine();
    if (!Number.isInteger(t) || t < 0) {
      return { ok: false, reason: `preview needs a whole sim time ≥ 0, got ${String(t)}` };
    }
    if (t >= live.now()) {
      this.backToLive();
      return { ok: true };
    }
    const keyframe = this.#recorder.keyframeAt(t);
    if (keyframe === undefined) return { ok: false, reason: 'Nothing recorded yet.' };
    this.#cancelRebuild();
    this.#stop();
    this.#flush(false); // deliver what was shown before the jump
    this.#preview = keyframe;
    this.#carry = 0;
    this.#pending = [];
    this.#sendFull('preview');
    return { ok: true };
  }

  async rewindTo(target: RewindTarget): Promise<HostResult> {
    const live = this.#requireEngine();
    const initial = this.#initial;
    if (initial === null) throw new Error('SimHost: call init() first');
    const log = live.commandLog;
    if ('t' in target) {
      if (!Number.isInteger(target.t) || target.t < 0) {
        return {
          ok: false,
          reason: `rewindTo needs a whole sim time ≥ 0, got ${String(target.t)}`,
        };
      }
      if (target.t >= live.now()) {
        this.backToLive();
        return { ok: true };
      }
    } else if (
      !Number.isInteger(target.beforeCommand) ||
      target.beforeCommand < 0 ||
      target.beforeCommand >= log.length
    ) {
      return {
        ok: false,
        reason: `rewindTo: no logged command ${String(target.beforeCommand)} (the log has ${String(log.length)})`,
      };
    }

    this.#stop();
    // Deliver the events of what was shown (the live run, or a watched past) before the rebuild.
    this.#flush(false);
    const shown =
      this.#rebuild?.shown ??
      this.#lastSent ??
      this.#preview?.snapshot ??
      this.#shown().getSnapshot();
    const token = ++this.#rebuildToken;
    const rebuild: Rebuild = { token, progress: 0, shown };
    this.#rebuild = rebuild;

    // Going forward in the past reuses the view engine; going back builds a new one.
    const current = this.#view;
    const view = current !== null && canReach(current, target) ? current : this.#newView(initial);
    try {
      const goal = 't' in target ? target.t : (view.log[target.beforeCommand]?.t ?? 0);
      // Time-based part: every chunk is a runUntil. Before a command, stop 1 ms short of its time
      // (commands before it at that time are applied by runToCommand below).
      const chunkGoal = 't' in target ? goal : Math.max(goal - 1, 0);
      let chunk = FIRST_CHUNK_SIM_MS;
      let sliceStart = this.#now();
      for (;;) {
        const engine = view.replay.engine;
        if (engine.now() >= chunkGoal) break;
        const to = Math.min(chunkGoal, engine.now() + chunk);
        const started = this.#now();
        view.replay.runUntil(to);
        const took = this.#now() - started;
        // Keep each chunk to about a fifth of a slice, so a slice rarely overshoots.
        if (took < this.#sliceMs / 10) chunk *= 2;
        else if (took > this.#sliceMs / 4) chunk = Math.max(1, Math.floor(chunk / 2));
        if (this.#now() - sliceStart >= this.#sliceMs) {
          rebuild.progress = goal === 0 ? 1 : Math.min(1, engine.now() / goal);
          this.#sendProgress();
          await new Promise<void>((resolve) => {
            this.#scheduleSlice(resolve);
          });
          if (this.#rebuildToken !== token) {
            if (current !== view) view.unlisten();
            return { ok: false, reason: CANCELLED_REASON };
          }
          sliceStart = this.#now();
        }
      }
      if ('t' in target) view.replay.runUntil(target.t);
      else view.replay.runToCommand(target.beforeCommand);
    } catch (error) {
      // A replay that throws (an engine bug: "replay diverged") must not leave the host stuck in
      // a rebuild. Show the live run, which is untouched, and report it.
      if (current !== view) view.unlisten();
      if (this.#rebuildToken === token) {
        this.#rebuild = null;
        this.#enterLive('live');
      }
      throw error;
    }
    this.#rebuild = null;
    this.#preview = null;
    if (current !== null && current !== view) current.unlisten();
    this.#view = view;
    this.#carry = 0;
    this.#pending = [];
    this.#sendFull('past');
    return { ok: true };
  }

  backToLive(): void {
    this.#requireEngine();
    const wasRebuilding = this.#rebuild !== null;
    this.#cancelRebuild();
    this.#stop(); // may itself reach the live end and return to live
    if (this.#view === null && this.#preview === null && !wasRebuilding) return;
    this.#enterLive('live');
  }

  continueFromHere(): HostResult {
    this.#requireEngine();
    if (this.#rebuild !== null) return { ok: false, reason: REBUILDING_REASON };
    if (this.#preview !== null) return { ok: false, reason: PREVIEW_REASON };
    this.#stop(); // a watch may reach the live end here, which leaves the past
    const view = this.#view;
    if (view === null) return { ok: false, reason: 'Not viewing the past.' };
    // The view engine becomes the live run. Its command log holds only the commands applied so
    // far, so it is already the branch's log; the recorded run after this moment is dropped.
    view.unlisten();
    this.#unlisten?.();
    this.#view = null;
    this.#engine = view.replay.engine;
    this.#history = view.history;
    // The recorded future is gone: its keyframes and lag samples too. A sample at exactly this
    // time is dropped as well (the branch may apply other commands in this millisecond) and is
    // recorded again when the branch runs through it.
    this.#recorder.truncateAfter(view.replay.engine.now() - 1);
    this.#listenLive(view.replay.engine);
    this.#carry = 0;
    this.#pending = [];
    this.#sendFull('branch');
    return { ok: true };
  }

  // ---------------------------------------------------------------------------------------------

  #requireEngine(): Engine {
    if (this.#engine === null) throw new Error('SimHost: call init() first');
    return this.#engine;
  }

  /** The engine whose state is shown: the view engine in the past, else the live one. */
  #shown(): Engine {
    return this.#view?.replay.engine ?? this.#requireEngine();
  }

  #shownHistory(): RingBuffer<EngineEvent> {
    return this.#view?.history ?? this.#history;
  }

  /** The event list for what is shown: a preview shows the live events up to its time. */
  #shownEvents(): EngineEvent[] {
    const preview = this.#preview;
    if (preview === null) return this.#shownHistory().toArray();
    return this.#history.toArray().filter((e) => e.t <= preview.t);
  }

  #inPast(): boolean {
    return this.#view !== null || this.#preview !== null;
  }

  /**
   * Runs the live engine to `target`, stopping at every recorder boundary on the way (M4b-T3).
   * Splitting runUntil doesn't change the run, and it makes the samples the same at any speed.
   */
  #runLive(target: SimTime): void {
    const live = this.#requireEngine();
    const recorder = this.#recorder;
    for (let b = recorder.nextBoundary(live.now()); b <= target;) {
      live.runUntil(b);
      recorder.record(b, () => live.getSnapshot());
      b = recorder.nextBoundary(b);
    }
    live.runUntil(target);
  }

  /** Sim time of what subscribers see (a rebuild may have moved the view engine on already). */
  #shownTime(): number {
    if (this.#rebuild !== null) return this.#rebuild.shown.t;
    if (this.#preview !== null) return this.#preview.t;
    return this.#shown().now();
  }

  /** True when the view has caught up with the live run: same tasks, every command applied. */
  #atLiveEnd(view: View): boolean {
    return (
      view.replay.done &&
      view.replay.engine.stepsProcessed() >= this.#requireEngine().stepsProcessed()
    );
  }

  #listenLive(engine: Engine): void {
    this.#unlisten = engine.on((event) => {
      this.#pending.push(event);
      this.#history.push(event);
    });
  }

  /** A fresh replay of the live run, not yet run. Its events reach frames only once shown. */
  #newView(initial: InitOptions): View {
    const log = [...this.#requireEngine().commandLog];
    const replay = createReplay(engineOptions(initial), log);
    const history = new RingBuffer<EngineEvent>(this.#historySize);
    const unlisten = replay.engine.on((event) => {
      history.push(event);
      if (this.#view?.replay === replay && this.#rebuild === null) this.#pending.push(event);
    });
    return { replay, history, log, unlisten };
  }

  #cancelRebuild(): void {
    this.#rebuildToken++;
    this.#rebuild = null;
  }

  /** Drops the past (if any) and shows the live run, paused, with a full frame. */
  #enterLive(reason: FullFrameReason): void {
    this.#playing = false;
    this.#cancelTick?.();
    this.#cancelTick = null;
    this.#view?.unlisten();
    this.#view = null;
    this.#preview = null;
    this.#carry = 0;
    this.#pending = [];
    this.#sendFull(reason);
  }

  /** Swaps in a fresh engine, paused, with empty logs, and sends every subscriber a full frame. */
  #install(engine: Engine): void {
    this.#cancelRebuild();
    this.#stop();
    this.#view?.unlisten();
    this.#view = null;
    this.#preview = null;
    this.#recorder.clear();
    this.#carry = 0;
    this.#unlisten?.();
    this.#engine = engine;
    this.#pending = [];
    this.#history = new RingBuffer(this.#historySize);
    this.#listenLive(engine);
    this.#lastSent = null;
    if (this.#subscribers.size === 0) return;
    const snapshot = engine.getSnapshot();
    this.#lastSent = snapshot;
    this.#send(this.#fullFrame('init', snapshot, []));
  }

  readonly #tick = (): void => {
    this.#cancelTick = null;
    if (!this.#playing) return;
    if (!this.#advance()) return; // reached the live end while watching the past
    if (this.#now() - this.#lastFrameWall >= this.#frameIntervalMs) this.#flush(false);
    this.#scheduleNext();
  };

  #scheduleNext(): void {
    this.#cancelTick ??= this.#scheduleTick(this.#tick);
  }

  /**
   * Runs the shown engine for the wall time since the last advance × speed. In the past, reaching
   * the live end returns to live, paused (Q1); then it returns false.
   */
  #advance(): boolean {
    const live = this.#requireEngine();
    const wall = this.#now();
    const delta = Math.min(Math.max(wall - this.#lastWall, 0), this.#maxTickDeltaMs);
    this.#lastWall = wall;
    const simMs = delta * this.#speed + this.#carry;
    const whole = Math.floor(simMs);
    this.#carry = simMs - whole;
    if (whole <= 0) return true;
    const view = this.#view;
    if (view === null) {
      this.#runLive(live.now() + whole);
      return true;
    }
    const target = view.replay.engine.now() + whole;
    if (target >= live.now()) {
      this.#enterLive('live');
      return false;
    }
    view.replay.runUntil(target);
    return true;
  }

  /** Stops the run loop (after running the time up to now). No frame. */
  #stop(): void {
    if (this.#playing) this.#advance();
    this.#playing = false;
    this.#cancelTick?.();
    this.#cancelTick = null;
  }

  /**
   * Sends a diff frame with the pending events. Skipped when nothing changed, unless `force`
   * (play state or speed changed, or the user stepped and expects an answer).
   */
  #flush(force: boolean): void {
    if (this.#subscribers.size === 0) {
      this.#pending = [];
      this.#recorder.takeNewLagSamples(); // a new subscriber gets the whole series anyway
      return;
    }
    const prev = this.#lastSent;
    if (prev === null) throw new Error('SimHost: subscribers without a base snapshot');
    if (this.#rebuild !== null || this.#preview !== null) {
      // A rebuild's view engine may be half-moved, and a preview is a fixed keyframe: send no
      // state, only an acknowledgement.
      if (force) this.#sendProgress();
      return;
    }
    const snapshot = this.#shown().getSnapshot();
    const diff = diffSnapshot(prev, snapshot);
    if (!force && this.#pending.length === 0 && isEmptyDiff(diff)) return;
    const frame: DiffFrame = { kind: 'diff', ...this.#frameBase(snapshot.t), diff };
    this.#lastSent = isEmptyDiff(diff) ? prev : snapshot;
    this.#send(frame);
  }

  /** A diff frame that changes nothing but reports rebuild progress. */
  #sendProgress(): void {
    const prev = this.#lastSent;
    if (this.#subscribers.size === 0 || prev === null) return;
    this.#send({ kind: 'diff', ...this.#frameBase(prev.t), diff: {} });
  }

  /** A full frame of what is shown now, with its history. */
  #sendFull(reason: FullFrameReason): void {
    if (this.#subscribers.size === 0) {
      this.#lastSent = null;
      return;
    }
    const snapshot = this.#preview?.snapshot ?? this.#shown().getSnapshot();
    this.#lastSent = snapshot;
    this.#send(this.#fullFrame(reason, snapshot, this.#shownEvents()));
  }

  #fullFrame(
    reason: FullFrameReason,
    snapshot: EngineSnapshot,
    history: readonly EngineEvent[],
  ): FullFrame {
    const base = this.#frameBase(snapshot.t);
    // The full series replaces what the subscriber had; the new samples are in it already.
    return {
      kind: 'full',
      reason,
      ...base,
      lag: [],
      snapshot,
      history,
      lagHistory: [...this.#recorder.lagSamples],
    };
  }

  /** Common frame fields; takes the pending events, so each one is sent exactly once. */
  #frameBase(t: number): Omit<DiffFrame, 'kind' | 'diff'> {
    const events = this.#pending;
    this.#pending = [];
    const rebuild = this.#rebuild;
    return {
      frame: ++this.#frame,
      t,
      playing: this.#playing,
      speed: this.#speed,
      mode: this.#inPast() ? 'past' : 'live',
      liveT: this.#engine?.now() ?? 0,
      rebuild: rebuild === null ? null : { progress: rebuild.progress },
      events,
      lag: this.#recorder.takeNewLagSamples(),
    };
  }

  #send(frame: DiffFrame | FullFrame): void {
    this.#lastFrameWall = this.#now();
    for (const listener of this.#subscribers.values()) listener(frame);
  }
}

/** Engine options for the host's runs (live, view and hash replays alike). */
function engineOptions(initial: InitOptions): EngineOptions {
  return {
    seed: initial.seed,
    topology: initial.topology,
    snapshotRecordsPerPartition: SNAPSHOT_RECORDS_PER_PARTITION,
    ...(initial.networkDelayMs === undefined ? {} : { networkDelayMs: initial.networkDelayMs }),
  };
}

/** Whether `view` can move forward to `target` without a rebuild from the start. */
function canReach(view: View, target: RewindTarget): boolean {
  const { replay } = view;
  if ('t' in target) return replay.engine.now() <= target.t;
  const entry = view.log[target.beforeCommand];
  return (
    entry !== undefined &&
    replay.nextCommand <= target.beforeCommand &&
    replay.engine.stepsProcessed() <= entry.afterStep &&
    replay.engine.now() <= entry.t
  );
}
