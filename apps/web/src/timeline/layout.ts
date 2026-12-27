/**
 * Event timeline layout (M4b-T5, B5): the time scale, tick marks, marker clusters and which
 * labels fit. Pure functions, so they are tested without a DOM.
 */

import type { SimTime } from '@kp/engine';
import { markerText, type Marker, type MarkerSeverity } from './markers.ts';

/** The axis always spans at least this much sim time, so a new run doesn't look stretched. */
export const MIN_DOMAIN_MS = 30_000;
/** Markers closer than this on screen become one cluster. */
export const CLUSTER_GAP_PX = 8;
/** Ticks are at least this far apart. */
export const MIN_TICK_GAP_PX = 64;
/** Label font: 10 px, about 5.6 px per character (wireframes 02, 03). */
export const LABEL_CHAR_PX = 5.6;
/** Gap kept between two labels in one row. */
export const LABEL_GAP_PX = 8;

export interface TimeScale {
  /** The axis runs from 0 to `end` (the live end, at least MIN_DOMAIN_MS). */
  readonly end: SimTime;
  readonly width: number;
  readonly x: (t: SimTime) => number;
  readonly t: (x: number) => SimTime;
}

/** The whole run fits the axis: 0 at the left, the live end (or 30 s) at the right. */
export function timeScale(liveT: SimTime, width: number): TimeScale {
  const end = Math.max(liveT, MIN_DOMAIN_MS);
  const w = Math.max(width, 1);
  return {
    end,
    width: w,
    x: (t) => (Math.min(Math.max(t, 0), end) / end) * w,
    t: (x) => Math.round((Math.min(Math.max(x, 0), w) / w) * end),
  };
}

const TICK_STEPS_MS = [
  1000, 2000, 5000, 10_000, 15_000, 30_000, 60_000, 120_000, 300_000, 600_000, 900_000, 1_800_000,
  3_600_000,
];

/** Tick times at round sim times, at least MIN_TICK_GAP_PX apart. */
export function ticks(scale: TimeScale): SimTime[] {
  const minStep = (MIN_TICK_GAP_PX / scale.width) * scale.end;
  const step =
    TICK_STEPS_MS.find((s) => s >= minStep) ?? Math.ceil(minStep / 3_600_000) * 3_600_000;
  const out: SimTime[] = [];
  for (let t = 0; t <= scale.end; t += step) out.push(t);
  return out;
}

/** "0:30", "1:05", "1:02:00": a tick label. */
export function tickLabel(t: SimTime): string {
  const s = Math.floor(t / 1000);
  const h = Math.floor(s / 3600);
  const m = Math.floor((s % 3600) / 60);
  const sec = String(s % 60).padStart(2, '0');
  return h > 0 ? `${String(h)}:${String(m).padStart(2, '0')}:${sec}` : `${String(m)}:${sec}`;
}

export interface Cluster {
  /** Screen x of the first marker. */
  readonly x: number;
  readonly markers: readonly Marker[];
  /** The strongest severity in it: danger decides the look. */
  readonly severity: MarkerSeverity;
  /** Events it stands for (merged counts included). */
  readonly count: number;
  /** The marker its label names: the first danger one, else the first. */
  readonly lead: Marker;
}

const rank: Record<MarkerSeverity, number> = { danger: 2, normal: 1, muted: 0 };

/** Groups markers (in time order) that are closer than `gap` px into clusters. */
export function clusterMarkers(
  markers: readonly Marker[],
  scale: TimeScale,
  gap = CLUSTER_GAP_PX,
): Cluster[] {
  const out: Cluster[] = [];
  let group: Marker[] = [];
  let lastX = Number.NEGATIVE_INFINITY;
  let firstX = 0;
  const close = () => {
    const first = group[0];
    if (first === undefined) return;
    let lead = first;
    let count = 0;
    for (const m of group) {
      count += m.count;
      if (rank[m.severity] > rank[lead.severity]) lead = m;
    }
    out.push({ x: firstX, markers: group, severity: lead.severity, count, lead });
  };
  for (const m of markers) {
    const x = scale.x(m.t);
    if (group.length > 0 && x - lastX < gap) {
      group.push(m);
    } else {
      close();
      group = [m];
      firstX = x;
    }
    lastX = x;
  }
  close();
  return out;
}

/**
 * The text drawn for a cluster: its lead marker, plus how many more it holds. Danger starts with
 * "⚠", so it is never shown by color alone (ui-spec, accessibility).
 */
export function clusterText(cluster: Cluster): string {
  const text = markerText(cluster.lead);
  const more = cluster.markers.length - 1;
  const full = more > 0 ? `${text} +${String(more)}` : text;
  return cluster.severity === 'danger' ? `⚠ ${full}` : full;
}

export interface PlacedLabel {
  readonly cluster: Cluster;
  readonly text: string;
  /** Left edge of the label. */
  readonly x: number;
  /** 0: below the axis, 1: above it. */
  readonly row: 0 | 1;
}

/**
 * Chooses which labels to draw: each goes below the axis, or above if that row is taken there,
 * or is left out. Danger labels get first pick, then the newest. Labels never overlap.
 */
export function placeLabels(clusters: readonly Cluster[], width: number): PlacedLabel[] {
  const order = [...clusters].sort((a, b) => rank[b.severity] - rank[a.severity] || b.x - a.x);
  const rows: [number, number][][] = [[], []];
  const placed: PlacedLabel[] = [];
  for (const cluster of order) {
    const text = clusterText(cluster);
    const w = text.length * LABEL_CHAR_PX;
    // Centre on the marker, kept inside the axis.
    const x = Math.min(Math.max(cluster.x - w / 2, 0), Math.max(width - w, 0));
    const span: [number, number] = [x - LABEL_GAP_PX / 2, x + w + LABEL_GAP_PX / 2];
    for (const row of [0, 1] as const) {
      const taken = rows[row];
      if (taken?.every(([a, b]) => span[1] <= a || span[0] >= b) === true) {
        taken.push(span);
        placed.push({ cluster, text, x, row });
        break;
      }
    }
  }
  return placed.sort((a, b) => a.cluster.x - b.cluster.x);
}
