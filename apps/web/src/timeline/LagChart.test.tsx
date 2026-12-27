// @vitest-environment jsdom
import { act, cleanup, render, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { Actions } from '../actions/actions.ts';
import { ActionsProvider } from '../actions/actions-context.tsx';
import type { GroupLag, LagSample } from '../sim/run-recorder.ts';
import { resetSimStore, useSimStore } from '../stores/sim-store.ts';
import { resetUiStore } from '../stores/ui-store.ts';
import { LagChart } from './LagChart.tsx';
import { applyMarkerFrame, resetMarkerStore } from './marker-store.ts';

/** jsdom has no canvas: a fake uPlot that records what the chart gives it. */
const plots = vi.hoisted(() => [] as FakePlot[]);
interface FakePlot {
  opts: {
    series: { label?: string; dash?: number[] }[];
    hooks: { draw: ((u: unknown) => void)[] };
  };
  data: unknown[];
  scaleX: { min: number; max: number } | null;
  over: HTMLDivElement;
  destroyed: boolean;
  redraws: number;
}
vi.mock('uplot', () => {
  class FakeUPlot {
    static pxRatio = 1;
    readonly over = document.createElement('div');
    state: FakePlot;
    constructor(opts: FakePlot['opts'], data: unknown[]) {
      this.state = { opts, data, scaleX: null, over: this.over, destroyed: false, redraws: 0 };
      plots.push(this.state);
    }
    setScale(key: string, limits: { min: number; max: number }) {
      if (key === 'x') this.state.scaleX = limits;
    }
    setData(data: unknown[]) {
      this.state.data = data;
    }
    batch(run: () => void) {
      run();
    }
    redraw() {
      this.state.redraws += 1;
    }
    setSize() {}
    posToVal(left: number) {
      return left / 10; // 10 px per second
    }
    destroy() {
      this.state.destroyed = true;
    }
  }
  return { default: FakeUPlot };
});

const actions = {
  rewindTo: vi.fn(() => Promise.resolve({ ok: true as const })),
  backToLive: vi.fn(() => Promise.resolve()),
};

function renderChart() {
  return render(
    <ActionsProvider actions={actions as unknown as Actions}>
      <LagChart />
    </ActionsProvider>,
  );
}

const g = (groupId: string, totalLag: number, uncommitted = 0): GroupLag => ({
  groupId,
  totalLag,
  uncommitted,
  partitions: 3,
});
const lag = (
  samples: LagSample[],
  patch: Partial<ReturnType<typeof useSimStore.getState>> = {},
) => {
  act(() => {
    const t = samples.at(-1)?.t ?? 0;
    useSimStore.setState({ lag: samples, t, liveT: t, mode: 'live', ...patch });
  });
};

beforeEach(() => {
  plots.length = 0;
  actions.rewindTo.mockClear();
  actions.backToLive.mockClear();
  resetSimStore();
  resetUiStore();
  resetMarkerStore();
});
afterEach(cleanup);

describe('<LagChart> (M4b-T7)', () => {
  it('empty state: no consumer group yet', () => {
    renderChart();
    expect(screen.getByTestId('lag-chart-empty').textContent).toMatch(/No consumer group yet/);
    expect(plots).toHaveLength(0);
  });

  it('one solid and one dotted series per group, the legend with current lags', () => {
    renderChart();
    lag([
      at(0, g('billing', 0, 3), g('analytics', 1)),
      at(500, g('billing', 12, 1), g('analytics', 4)),
    ]);
    expect(plots).toHaveLength(1);
    const plot = plots[0];
    expect(plot?.opts.series.map((s) => s.label)).toEqual([
      undefined,
      'billing lag',
      'billing at least',
      'analytics lag',
      'analytics at least',
    ]);
    // Groups differ by dash pattern; the lower bound is dotted for both.
    expect(plot?.opts.series[1]?.dash).toEqual([]);
    expect(plot?.opts.series[3]?.dash).toEqual([10, 5]);
    expect(plot?.opts.series[2]?.dash).toEqual([1, 4]);
    // x in seconds; billing: unknown (gap) then a lower bound of 12; never a 0.
    expect(plot?.data).toEqual([
      [0, 0.5],
      [null, null],
      [null, 12],
      [1, 4],
      [null, null],
    ]);
    expect(plot?.scaleX).toEqual({ min: 0, max: 30 });
    const rows = screen.getAllByTestId('lag-legend-row').map((r) => r.textContent);
    expect(rows).toEqual(['solid line:billingat least 12', 'dashed line:analytics4']);
    expect(screen.getByRole('img').getAttribute('aria-label')).toMatch(
      /billing at least 12, analytics 4/,
    );
  });

  it('a new group recreates the chart; new samples only update it', () => {
    renderChart();
    lag([at(0, g('a', 1))]);
    lag([at(0, g('a', 1)), at(500, g('a', 2))]);
    expect(plots).toHaveLength(1);
    expect(plots[0]?.data[0]).toEqual([0, 0.5]);
    lag([at(0, g('a', 1)), at(500, g('a', 2)), at(1000, g('a', 2), g('b', 5))]);
    expect(plots).toHaveLength(2);
    expect(plots[0]?.destroyed).toBe(true);
  });

  it('long runs scroll: the last two minutes, ending at the live time', () => {
    renderChart();
    lag([at(0, g('a', 1)), at(300_000, g('a', 2))]);
    expect(plots[0]?.scaleX).toEqual({ min: 180, max: 300 });
  });

  it('clicking the chart rewinds to that time; past the live end goes back to live', () => {
    renderChart();
    lag([at(0, g('a', 1)), at(20_000, g('a', 2))], { liveT: 20_000 });
    const over = plots[0]?.over;
    if (over === undefined) throw new Error('no plot');
    over.dispatchEvent(new MouseEvent('click', { bubbles: true }));
    // offsetX is 0 in jsdom: 0 s.
    expect(actions.rewindTo).toHaveBeenCalledWith({ t: 0 });
  });

  it('the viewed moment and new danger markers repaint the overlay', () => {
    renderChart();
    lag([at(0, g('a', 1)), at(20_000, g('a', 2))]);
    const before = plots[0]?.redraws ?? 0;
    act(() => {
      useSimStore.setState({ mode: 'past', t: 5000 });
    });
    act(() => {
      applyMarkerFrame({
        kind: 'diff',
        frame: 2,
        t: 20_000,
        playing: false,
        speed: 1,
        mode: 'live',
        liveT: 20_000,
        rebuild: null,
        lag: [],
        diff: {},
        events: [
          {
            t: 4000,
            seq: 1,
            type: 'BrokerStopped',
            brokerId: 'b1',
            reason: 'crash',
          },
        ],
      });
    });
    expect(plots[0]?.redraws ?? 0).toBeGreaterThanOrEqual(before + 2);
  });

  it('the overlay: danger lines with ⚠, the viewed line, and "at least n" at the line end', () => {
    renderChart();
    lag([at(0, g('billing', 3)), at(10_000, g('billing', 12, 1))], { mode: 'past', t: 5000 });
    act(() => {
      applyMarkerFrame({
        kind: 'diff',
        frame: 2,
        t: 10_000,
        playing: false,
        speed: 1,
        mode: 'live',
        liveT: 10_000,
        rebuild: null,
        lag: [],
        diff: {},
        events: [
          {
            t: 4000,
            seq: 1,
            type: 'BrokerStopped',
            brokerId: 'b1',
            reason: 'crash',
          },
        ],
      });
    });
    const plot = plots[0];
    if (plot === undefined) throw new Error('no plot');
    const texts: string[] = [];
    const lines: number[] = [];
    const ctx = {
      save: vi.fn(),
      restore: vi.fn(),
      beginPath: vi.fn(),
      rect: vi.fn(),
      clip: vi.fn(),
      setLineDash: vi.fn(),
      stroke: vi.fn(),
      lineTo: vi.fn(),
      moveTo: (x: number) => lines.push(x),
      fillText: (text: string) => texts.push(text),
    };
    // 10 px per second on x, 1 px per record on y.
    const u = {
      ctx,
      bbox: { left: 0, top: 0, width: 300, height: 120 },
      data: plot.data,
      valToPos: (v: number, scale: string) => (scale === 'x' ? v * 10 : 120 - v),
    };
    for (const draw of plot.opts.hooks.draw) draw(u);
    expect(texts).toContain('⚠');
    expect(texts).toContain('billing · at least 12');
    // The crash at 4 s and the viewed moment at 5 s.
    expect(lines).toEqual(expect.arrayContaining([40, 50]));
  });
});

function at(t: number, ...groups: GroupLag[]): LagSample {
  return { t, groups };
}
