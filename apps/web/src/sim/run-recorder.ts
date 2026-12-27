/**
 * RunRecorder (M4b-T3, architecture §4.7, ADR 0007): what the host keeps about the live run for
 * the timeline. Keyframes (UI snapshots) let the scrubber show the past at once while dragging;
 * lag samples feed the lag chart (FR-6.3, FR-6.4).
 *
 * Samples are taken at exact sim times (multiples of the interval): the host splits its
 * `runUntil` at `nextBoundary()`, so the samples are the same at every speed. Memory is bounded
 * (NFR-2.9): when a series is full, every second sample is dropped and its interval doubles. The
 * first and the newest sample are always kept.
 */

import type { EngineSnapshot, SimTime } from '@kp/engine';

export const KEYFRAME_INTERVAL_MS = 1000;
export const LAG_INTERVAL_MS = 500;
export const MAX_KEYFRAMES = 600;
export const MAX_LAG_SAMPLES = 2400;

export interface Keyframe {
  readonly t: SimTime;
  readonly snapshot: EngineSnapshot;
}

/** One group's lag at one moment. */
export interface GroupLag {
  readonly groupId: string;
  /** Sum of the known partition lags: a lower bound while `uncommitted` > 0 (review F-5). */
  readonly totalLag: number;
  /** Partitions without a committed offset. */
  readonly uncommitted: number;
  /** Partitions the group's lag covers. `uncommitted === partitions` means nothing is known. */
  readonly partitions: number;
}

export interface LagSample {
  readonly t: SimTime;
  readonly groups: readonly GroupLag[];
}

export interface RunRecorderOptions {
  readonly keyframeIntervalMs?: number;
  readonly lagIntervalMs?: number;
  readonly maxKeyframes?: number;
  readonly maxLagSamples?: number;
}

/** A bounded series of samples at multiples of an interval that doubles when it is full. */
class Series<T extends { readonly t: SimTime }> {
  readonly #max: number;
  readonly #initialInterval: number;
  #interval: number;
  #items: T[] = [];

  constructor(interval: number, max: number) {
    if (!Number.isInteger(interval) || interval < 1) throw new RangeError('interval must be ≥ 1');
    if (!Number.isInteger(max) || max < 3) throw new RangeError('max must be ≥ 3');
    this.#initialInterval = interval;
    this.#interval = interval;
    this.#max = max;
  }

  get items(): readonly T[] {
    return this.#items;
  }

  get interval(): number {
    return this.#interval;
  }

  /**
   * The first sample time at or after `t` that is newer than the last sample. At or after: an
   * engine stopped mid-instant at a boundary (after a single step) still has that boundary ahead.
   */
  next(t: SimTime): SimTime {
    const last = this.#items.at(-1);
    const from = last === undefined ? t : Math.max(t, last.t + 1);
    return Math.ceil(from / this.#interval) * this.#interval;
  }

  isDue(t: SimTime): boolean {
    const last = this.#items.at(-1);
    return t % this.#interval === 0 && (last === undefined || last.t < t);
  }

  push(item: T): void {
    this.#items.push(item);
    if (this.#items.length < this.#max) return;
    // Full: keep every second sample from the first, plus the newest, and double the interval.
    const newest = this.#items[this.#items.length - 1];
    const kept = this.#items.filter((_, i) => i % 2 === 0);
    if (newest !== undefined && kept.at(-1) !== newest) kept.push(newest);
    this.#items = kept;
    this.#interval *= 2;
  }

  /** Drops every sample after `t`. */
  truncateAfter(t: SimTime): void {
    const keep = this.#items.findIndex((item) => item.t > t);
    if (keep >= 0) this.#items = this.#items.slice(0, keep);
  }

  /** The newest sample at or before `t`. */
  atOrBefore(t: SimTime): T | undefined {
    let lo = 0;
    let hi = this.#items.length - 1;
    let found: T | undefined;
    while (lo <= hi) {
      const mid = (lo + hi) >> 1;
      const item = this.#items[mid];
      if (item === undefined) break;
      if (item.t <= t) {
        found = item;
        lo = mid + 1;
      } else hi = mid - 1;
    }
    return found;
  }

  clear(): void {
    this.#items = [];
    this.#interval = this.#initialInterval;
  }
}

export class RunRecorder {
  readonly #keyframes: Series<Keyframe>;
  readonly #lag: Series<LagSample>;
  /** Lag samples recorded since the last `takeNewLagSamples()`. */
  #newLag: LagSample[] = [];

  constructor(options: RunRecorderOptions = {}) {
    this.#keyframes = new Series(
      options.keyframeIntervalMs ?? KEYFRAME_INTERVAL_MS,
      options.maxKeyframes ?? MAX_KEYFRAMES,
    );
    this.#lag = new Series(
      options.lagIntervalMs ?? LAG_INTERVAL_MS,
      options.maxLagSamples ?? MAX_LAG_SAMPLES,
    );
  }

  /** The next sim time after `now` at which the host must stop and call `record`. */
  nextBoundary(now: SimTime): SimTime {
    return Math.min(this.#keyframes.next(now), this.#lag.next(now));
  }

  /** Whether anything is due at exactly `t` (call `record` if so). */
  isDue(t: SimTime): boolean {
    return this.#keyframes.isDue(t) || this.#lag.isDue(t);
  }

  /**
   * Records what is due at `t`, from a snapshot of the live engine with every task and command at
   * or before `t` applied. `snapshot` is called only if something is due.
   */
  record(t: SimTime, snapshot: () => EngineSnapshot): void {
    const keyframeDue = this.#keyframes.isDue(t);
    const lagDue = this.#lag.isDue(t);
    if (!keyframeDue && !lagDue) return;
    const s = snapshot();
    if (keyframeDue) this.#keyframes.push({ t, snapshot: s });
    if (lagDue) {
      const sample = lagSample(s);
      this.#lag.push(sample);
      this.#newLag.push(sample);
    }
  }

  /** The newest keyframe at or before `t`. */
  keyframeAt(t: SimTime): Keyframe | undefined {
    return this.#keyframes.atOrBefore(t);
  }

  get keyframes(): readonly Keyframe[] {
    return this.#keyframes.items;
  }

  get keyframeIntervalMs(): number {
    return this.#keyframes.interval;
  }

  /** Every lag sample kept, oldest first. */
  get lagSamples(): readonly LagSample[] {
    return this.#lag.items;
  }

  /** Lag samples recorded since the last call, for the next frame. */
  takeNewLagSamples(): LagSample[] {
    const taken = this.#newLag;
    this.#newLag = [];
    return taken;
  }

  /** A branch at `t`: everything recorded after it belonged to the dropped future. */
  truncateAfter(t: SimTime): void {
    this.#keyframes.truncateAfter(t);
    this.#lag.truncateAfter(t);
    this.#newLag = this.#newLag.filter((s) => s.t <= t);
  }

  clear(): void {
    this.#keyframes.clear();
    this.#lag.clear();
    this.#newLag = [];
  }
}

export function lagSample(snapshot: EngineSnapshot): LagSample {
  return {
    t: snapshot.t,
    groups: snapshot.groups.map((g) => ({
      groupId: g.groupId,
      totalLag: g.totalLag,
      uncommitted: g.uncommitted,
      partitions: g.partitions.length,
    })),
  };
}
