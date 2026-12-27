import { describe, expect, it } from 'vitest';
import type { GroupLag, LagSample } from '../sim/run-recorder.ts';
import {
  currentLags,
  groupIds,
  lagDomain,
  lagSeries,
  lagState,
  lagText,
  MIN_SPAN_MS,
  WINDOW_MS,
} from './lag-series.ts';

const g = (groupId: string, totalLag: number, uncommitted = 0, partitions = 3): GroupLag => ({
  groupId,
  totalLag,
  uncommitted,
  partitions,
});
const at = (t: number, ...groups: GroupLag[]): LagSample => ({ t, groups });

describe('lag chart data (M4b-T7)', () => {
  it('lagState: known, lower bound, unknown (F-5)', () => {
    expect(lagState(g('a', 4))).toBe('known');
    expect(lagState(g('a', 4, 1))).toBe('lower');
    expect(lagState(g('a', 0, 3))).toBe('unknown');
    expect(lagState(g('a', 0, 0, 0))).toBe('unknown');
  });

  it('known lag is solid; nothing committed is a gap, never 0', () => {
    const s = lagSeries([at(0, g('a', 0, 3)), at(500, g('a', 2)), at(1000, g('a', 5))]);
    expect(s.xs).toEqual([0, 500, 1000]);
    expect(s.groups[0]?.known).toEqual([null, 2, 5]);
    expect(s.groups[0]?.lower).toEqual([null, null, null]);
  });

  it('a lower-bound stretch is dotted and joins the solid line at both ends', () => {
    const s = lagSeries([
      at(0, g('a', 3)),
      at(500, g('a', 4, 1)),
      at(1000, g('a', 6, 1)),
      at(1500, g('a', 2)),
      at(2000, g('a', 1)),
    ]);
    expect(s.groups[0]?.known).toEqual([3, null, null, 2, 1]);
    expect(s.groups[0]?.lower).toEqual([3, 4, 6, 2, null]);
  });

  it('a group added or removed mid-run is a gap where it is missing', () => {
    const samples = [
      at(0, g('a', 1)),
      at(500, g('a', 2), g('b', 7)),
      at(1000, g('b', 8)),
      at(1500, g('b', 9)),
    ];
    expect(groupIds(samples)).toEqual(['a', 'b']);
    const s = lagSeries(samples);
    expect(s.groups.map((x) => x.known)).toEqual([
      [1, 2, null, null],
      [null, 7, 8, 9],
    ]);
    expect(currentLags(samples)).toEqual([
      { groupId: 'a', state: 'gone', totalLag: 0 },
      { groupId: 'b', state: 'known', totalLag: 9 },
    ]);
  });

  it('lagText says what is known', () => {
    expect(lagText({ groupId: 'a', state: 'known', totalLag: 412 })).toBe('412');
    expect(lagText({ groupId: 'a', state: 'lower', totalLag: 12 })).toBe('at least 12');
    expect(lagText({ groupId: 'a', state: 'unknown', totalLag: 0 })).toBe('unknown');
    expect(lagText({ groupId: 'a', state: 'gone', totalLag: 0 })).toBe('gone');
  });

  it('lagDomain: the whole short run, then the last two minutes, moved to a viewed moment', () => {
    expect(lagDomain(5000)).toEqual([0, MIN_SPAN_MS]);
    expect(lagDomain(60_000)).toEqual([0, 60_000]);
    expect(lagDomain(300_000)).toEqual([300_000 - WINDOW_MS, 300_000]);
    // Viewed inside the window: unchanged. Before it: the window is centred on it.
    expect(lagDomain(300_000, 250_000)).toEqual([180_000, 300_000]);
    expect(lagDomain(300_000, 100_000)).toEqual([40_000, 160_000]);
    expect(lagDomain(300_000, 10_000)).toEqual([0, WINDOW_MS]);
  });

  it('no samples: no groups', () => {
    expect(lagSeries([])).toEqual({ xs: [], groups: [] });
    expect(currentLags([])).toEqual([]);
  });
});
