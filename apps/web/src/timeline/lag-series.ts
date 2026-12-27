/**
 * Lag chart data (M4b-T7, B8): lag samples → one line per consumer group. Pure functions, so they
 * are tested without a DOM or uPlot.
 *
 * A group's lag is the sum, over its partitions, of the high watermark minus the committed offset
 * (what `kafka-consumer-groups --describe` shows as LAG). A partition with no committed offset has
 * no lag to add (the tool prints "-"), so while some partitions lack one the total is only a lower
 * bound (review F-5), and with none committed nothing is known:
 *
 * - `known` (every partition committed): drawn solid in the group's style;
 * - `lower` (some committed): drawn dotted and labelled "at least n";
 * - `unknown` (none committed, or no partitions): a gap. Never drawn as 0.
 */

import type { SimTime } from '@kp/engine';
import type { GroupLag, LagSample } from '../sim/run-recorder.ts';

export type LagState = 'known' | 'lower' | 'unknown';

export function lagState(g: GroupLag): LagState {
  if (g.partitions === 0 || g.uncommitted >= g.partitions) return 'unknown';
  return g.uncommitted > 0 ? 'lower' : 'known';
}

export interface GroupSeries {
  readonly groupId: string;
  /** Solid line: lag where every partition has a committed offset, else null (a gap). */
  readonly known: readonly (number | null)[];
  /**
   * Dotted line: the lower bound where some partitions have no committed offset. A known point
   * next to a lower-bound one is repeated here, so the dotted stretch joins the solid line.
   */
  readonly lower: readonly (number | null)[];
}

export interface LagSeries {
  /** Sample times in sim ms, oldest first. */
  readonly xs: readonly SimTime[];
  /** One entry per group, in order of first appearance. */
  readonly groups: readonly GroupSeries[];
}

/** Every group id in the samples, in order of first appearance. */
export function groupIds(samples: readonly LagSample[]): string[] {
  const seen = new Set<string>();
  for (const s of samples) for (const g of s.groups) seen.add(g.groupId);
  return [...seen];
}

/** The chart lines. A group missing from a sample (not created yet, or removed) is a gap there. */
export function lagSeries(samples: readonly LagSample[]): LagSeries {
  const ids = groupIds(samples);
  const groups = ids.map((groupId): GroupSeries => {
    const at = samples.map((s) => s.groups.find((g) => g.groupId === groupId));
    const states = at.map((g): LagState => (g === undefined ? 'unknown' : lagState(g)));
    const value = (i: number): number => at[i]?.totalLag ?? 0;
    const known = states.map((st, i) => (st === 'known' ? value(i) : null));
    const lower = states.map((st, i) => {
      if (st === 'lower') return value(i);
      const joinsLower = states[i - 1] === 'lower' || states[i + 1] === 'lower';
      return st === 'known' && joinsLower ? value(i) : null;
    });
    return { groupId, known, lower };
  });
  return { xs: samples.map((s) => s.t), groups };
}

export interface CurrentLag {
  readonly groupId: string;
  readonly state: LagState | 'gone';
  readonly totalLag: number;
}

/** Each group's lag in the newest sample (`gone` if it is no longer there), for the legend. */
export function currentLags(samples: readonly LagSample[]): CurrentLag[] {
  const newest = samples.at(-1);
  return groupIds(samples).map((groupId) => {
    const g = newest?.groups.find((x) => x.groupId === groupId);
    return g === undefined
      ? { groupId, state: 'gone', totalLag: 0 }
      : { groupId, state: lagState(g), totalLag: g.totalLag };
  });
}

/** "412", "at least 12", "unknown", "gone": a group's current lag in words. */
export function lagText(lag: CurrentLag): string {
  switch (lag.state) {
    case 'known':
      return String(lag.totalLag);
    case 'lower':
      return `at least ${String(lag.totalLag)}`;
    case 'unknown':
      return 'unknown';
    case 'gone':
      return 'gone';
  }
}

/** Below this much run, the x axis still spans it (as the event timeline does). */
export const MIN_SPAN_MS = 30_000;
/** Longer runs show this much, ending at the live end: the chart scrolls left. */
export const WINDOW_MS = 120_000;

/**
 * The visible time range: the whole run while it is short, else the last two minutes up to `end`.
 * A viewed moment in the past that falls before that window moves the window to it.
 */
export function lagDomain(end: SimTime, viewed: SimTime | null = null): [SimTime, SimTime] {
  if (end <= MIN_SPAN_MS) return [0, MIN_SPAN_MS];
  const span = Math.min(end, WINDOW_MS);
  let lo = end - span;
  if (viewed !== null && viewed < lo) lo = Math.max(0, viewed - span / 2);
  return [lo, lo + span];
}

/** Groups differ by dash pattern and a direct label, not color alone (canvas dash arrays, px). */
export const GROUP_DASHES: readonly (readonly number[])[] = [[], [10, 5], [10, 4, 2, 4], [18, 5]];
/** The lower-bound stretch: dotted, the same for every group. */
export const LOWER_DASH: readonly number[] = [1, 4];

/** Words for a dash pattern, for the legend's screen-reader text. */
export const DASH_NAMES: readonly string[] = ['solid', 'dashed', 'dash-dot', 'long dashes'];

export const groupStyle = (index: number) => ({
  dash: GROUP_DASHES[index % GROUP_DASHES.length] ?? [],
  dashName: DASH_NAMES[index % DASH_NAMES.length] ?? 'solid',
  /** Index into the chart's colors (status, primary): alternating, with the dash as the real cue. */
  color: index % 2,
});
