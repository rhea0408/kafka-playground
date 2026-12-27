/**
 * Scrubber logic (M4b-T6, B6): where a key press goes and what the slider says. Pure functions, so
 * they are tested without a DOM.
 */

import { formatSimTime, type SimTime } from '@kp/engine';
import type { Marker } from './markers.ts';

/** ← / → move this much sim time. */
export const KEY_STEP_MS = 1000;

/** "≈ 00:41": a preview shows a keyframe up to one interval old, so only whole seconds. */
export function approxTime(t: SimTime): string {
  return `≈ ${formatSimTime(t).split('.')[0] ?? ''}`;
}

/** Where to go: a moment of the run, or back to live. */
export type ScrubTarget = { readonly t: SimTime } | 'live';

/** The newest marker at or before `t` (markers are in time order), else undefined. */
export function markerAtOrBefore(markers: readonly Marker[], t: SimTime): Marker | undefined {
  for (let i = markers.length - 1; i >= 0; i--) {
    const m = markers[i];
    if (m !== undefined && m.t <= t) return m;
  }
  return undefined;
}

/**
 * The slider's `aria-valuetext`: "41 seconds, after b1 crashed". The marker named is the newest at
 * or before the shown time; ", live" at the live end.
 */
export function sliderText(t: SimTime, live: boolean, markers: readonly Marker[]): string {
  const seconds = Math.floor(t / 1000);
  const marker = markerAtOrBefore(markers, t);
  const after = marker === undefined ? '' : `, after ${marker.label}`;
  return `${String(seconds)} ${seconds === 1 ? 'second' : 'seconds'}${after}${live ? ', live' : ''}`;
}

/**
 * Where a key on the slider goes from `base` (the shown or requested time), or null for a key the
 * slider doesn't handle. ← / → move 1 s, Shift+← / Shift+→ jump to the previous or next marker,
 * Home goes to the start, End back to live. Reaching the live end means live.
 */
export function keyTarget(
  key: string,
  shift: boolean,
  base: SimTime,
  liveT: SimTime,
  markers: readonly Marker[],
): ScrubTarget | null {
  const to = (t: SimTime): ScrubTarget => (t >= liveT ? 'live' : { t: Math.max(t, 0) });
  switch (key) {
    case 'ArrowLeft':
    case 'ArrowDown': {
      if (!shift) return to(base - KEY_STEP_MS);
      const prev = markers.findLast((m) => m.t < base);
      return prev === undefined ? { t: 0 } : to(prev.t);
    }
    case 'ArrowRight':
    case 'ArrowUp': {
      if (!shift) return to(base + KEY_STEP_MS);
      const next = markers.find((m) => m.t > base);
      return next === undefined ? 'live' : to(next.t);
    }
    case 'Home':
      return to(0);
    case 'End':
      return 'live';
    default:
      return null;
  }
}
