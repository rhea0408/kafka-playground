/**
 * Lag chart (M4b-T7, FR-6.3, B8; wireframe 05): one line per consumer group, sim time on x, lag in
 * records on y, the newest time at the right edge. Loaded only when its tab opens (it brings
 * uPlot), through `React.lazy` in the bottom panel.
 *
 * - Unknown lag (F-5): a stretch where some partitions have no committed offset is dotted and
 *   labelled "at least n"; with no committed offset at all the line has a gap, never a 0.
 * - Groups differ by dash pattern and a direct label at the line's end, as well as color.
 * - Danger markers (T4) are thin vertical lines with a "⚠", so "lag grows after the crash" shows.
 * - In the past a vertical line marks the viewed time. Clicking the chart rewinds there.
 * - The x axis spans the whole run while it is short, then the last two minutes, scrolling with
 *   sim time. Under reduced motion it moves only when a new sample arrives (no continuous scroll).
 */

import type { SimTime } from '@kp/engine';
import { useEffect, useMemo, useRef } from 'react';
import uPlot from 'uplot';
import 'uplot/dist/uPlot.min.css';
import { useActions } from '../actions/actions-context.tsx';
import { useSimStore } from '../stores/sim-store.ts';
import { useUiStore } from '../stores/ui-store.ts';
import {
  currentLags,
  groupStyle,
  lagDomain,
  lagSeries,
  lagText,
  LOWER_DASH,
  type CurrentLag,
  type LagSeries,
} from './lag-series.ts';
import { tickLabel } from './layout.ts';
import { useMarkerStore } from './marker-store.ts';
import { visibleMarkers } from './markers.ts';

/** What the draw hook paints over the lines; kept in a ref so it always sees the newest props. */
interface Overlay {
  readonly dangers: readonly SimTime[];
  readonly viewed: SimTime | null;
  readonly lags: readonly CurrentLag[];
  readonly lastIndex: readonly number[];
}

/** uPlot's data: x in seconds, then each group's solid and dotted series. */
export function chartData(series: LagSeries): uPlot.AlignedData {
  return [
    series.xs.map((t) => t / 1000),
    ...series.groups.flatMap((g) => [[...g.known], [...g.lower]]),
  ];
}

/** Index of each group's newest drawn point (solid or dotted), or -1. */
function lastDrawn(series: LagSeries): number[] {
  return series.groups.map((g) => {
    for (let i = series.xs.length - 1; i >= 0; i--) {
      if (g.known[i] != null || g.lower[i] != null) return i;
    }
    return -1;
  });
}

/** A color token's value (canvas strokes can't use var()); as the message overlay reads them. */
const cssVar = (el: Element, name: string): string =>
  getComputedStyle(el).getPropertyValue(name).trim();

export function LagChart() {
  const samples = useSimStore((s) => s.lag);
  const t = useSimStore((s) => s.t);
  const liveT = useSimStore((s) => s.liveT);
  const mode = useSimStore((s) => s.mode);
  const reduced = useUiStore((s) => s.reducedMotion);
  const showInternal = useUiStore((s) => s.showInternalTopics);
  const markers = useMarkerStore((s) => s.markers);
  const version = useMarkerStore((s) => s.version);

  const series = useMemo(() => lagSeries(samples), [samples]);
  const lags = useMemo(() => currentLags(samples), [samples]);
  const dangers = useMemo(
    () =>
      version >= 0
        ? visibleMarkers(markers, showInternal)
            .filter((m) => m.severity === 'danger')
            .map((m) => m.t)
        : [],
    [markers, version, showInternal],
  );

  if (series.groups.length === 0) {
    return (
      <p className="p-4 text-[12px] text-status/70" data-testid="lag-chart-empty">
        No consumer group yet. Add a consumer: its group’s lag (records written but not yet
        committed by the group) appears here.
      </p>
    );
  }

  const past = mode === 'past';
  // Live: the newest time is the right edge and scrolls with sim time; under reduced motion it
  // moves only with the samples. In the past the run ends at the live end.
  const end = past ? liveT : reduced ? (samples.at(-1)?.t ?? 0) : t;
  const domain = lagDomain(end, past ? t : null);
  const summary = lags.map((l) => `${l.groupId} ${lagText(l)}`).join(', ');

  return (
    <div className="flex h-full min-h-[164px] w-full" data-testid="lag-chart">
      <Plot
        series={series}
        domain={domain}
        overlay={{ dangers, viewed: past ? t : null, lags, lastIndex: lastDrawn(series) }}
        label={`Consumer lag over time, in records: ${summary}.${past ? ' Viewing the past.' : ''} Click to view a moment.`}
      />
      <Legend lags={lags} />
    </div>
  );
}

function Plot({
  series,
  domain,
  overlay,
  label,
}: {
  series: LagSeries;
  domain: readonly [SimTime, SimTime];
  overlay: Overlay;
  label: string;
}) {
  const actions = useActions();
  const ref = useRef<HTMLDivElement>(null);
  const plot = useRef<uPlot | null>(null);
  const overlayRef = useRef(overlay);
  overlayRef.current = overlay;
  const liveT = useSimStore((s) => s.liveT);
  const pick = useRef<(t: SimTime) => void>(() => undefined);
  pick.current = (at) => {
    if (at >= liveT) void actions.backToLive();
    else void actions.rewindTo({ t: Math.max(0, at) });
  };

  const groupKey = series.groups.map((g) => g.groupId).join('\u0000');
  const data = useMemo(() => chartData(series), [series]);
  const dataRef = useRef(data);
  dataRef.current = data;
  const domainRef = useRef(domain);
  domainRef.current = domain;

  // A new chart when the set of groups changes (uPlot's series are fixed at creation).
  useEffect(() => {
    const el = ref.current;
    if (el === null) return;
    const ids = groupKey === '' ? [] : groupKey.split('\u0000');
    const colors = [cssVar(el, '--color-status'), cssVar(el, '--color-primary')];
    const danger = cssVar(el, '--color-danger');
    const dangerText = cssVar(el, '--color-danger-text');
    const grid = cssVar(el, '--color-grid');
    const muted = cssVar(el, '--color-border');
    const font = '10px "JetBrains Mono", ui-monospace, monospace';
    const axis = { stroke: muted, font, grid: { stroke: grid, width: 1 }, ticks: { show: false } };
    const rect = el.getBoundingClientRect();

    const drawOverlay = (u: uPlot) => {
      const o = overlayRef.current;
      const { ctx } = u;
      const { left, top, width, height } = u.bbox;
      const px = uPlot.pxRatio;
      ctx.save();
      ctx.beginPath();
      ctx.rect(left, top, width, height);
      ctx.clip();
      // uPlot leaves the last series' dash on the context: the overlay lines are solid.
      ctx.setLineDash([]);
      ctx.font = `${String(10 * px)}px "JetBrains Mono", ui-monospace, monospace`;
      // Failures: thin danger lines, with a "⚠" so the color isn't the only signal.
      ctx.lineWidth = px;
      ctx.strokeStyle = danger;
      ctx.fillStyle = dangerText;
      ctx.textAlign = 'center';
      ctx.textBaseline = 'top';
      for (const at of o.dangers) {
        const x = u.valToPos(at / 1000, 'x', true);
        if (x < left || x > left + width) continue;
        ctx.beginPath();
        ctx.moveTo(x, top + 12 * px);
        ctx.lineTo(x, top + height);
        ctx.stroke();
        ctx.fillText('⚠', x, top);
      }
      // The viewed moment in the past.
      if (o.viewed !== null) {
        const x = u.valToPos(o.viewed / 1000, 'x', true);
        ctx.lineWidth = 2 * px;
        ctx.strokeStyle = colors[1] ?? '';
        ctx.beginPath();
        ctx.moveTo(x, top);
        ctx.lineTo(x, top + height);
        ctx.stroke();
      }
      // Direct labels at each line's newest point, right-aligned, nudged apart vertically.
      ctx.textAlign = 'right';
      ctx.textBaseline = 'bottom';
      const labels = ids
        .map((id, gi) => {
          const i = o.lastIndex[gi] ?? -1;
          const y = (u.data[1 + gi * 2]?.[i] ?? u.data[2 + gi * 2]?.[i]) as number | null;
          if (i < 0 || y == null) return null;
          const lag = o.lags[gi];
          const text = `${id} · ${lag === undefined ? String(y) : lagText(lag)}`;
          const x = Math.min(u.valToPos(u.data[0][i] ?? 0, 'x', true), left + width);
          return { text, x, y: u.valToPos(y, 'y', true) - 4 * px, color: colors[gi % 2] };
        })
        .filter((l) => l !== null)
        .sort((a, b) => a.y - b.y);
      for (let k = 1; k < labels.length; k++) {
        const prev = labels[k - 1];
        const cur = labels[k];
        if (prev !== undefined && cur !== undefined && cur.y - prev.y < 12 * px) {
          cur.y = prev.y + 12 * px;
        }
      }
      for (const l of labels) {
        ctx.fillStyle = l.color ?? '';
        ctx.fillText(l.text, l.x - 4 * px, Math.max(l.y, top + 12 * px));
      }
      ctx.restore();
    };

    const opts: uPlot.Options = {
      width: Math.max(rect.width, 200),
      height: Math.max(rect.height, 120),
      legend: { show: false },
      // A vertical hover line shows where a click goes; no horizontal one.
      cursor: { y: false, drag: { x: false, y: false, setScale: false }, points: { show: false } },
      scales: {
        x: { time: false, auto: false },
        y: {
          range: (_u, _min, max) => [0, Math.max(10, Number.isFinite(max) ? max * 1.15 : 10)],
        },
      },
      axes: [
        { ...axis, size: 22, values: (_u, splits) => splits.map((s) => tickLabel(s * 1000)) },
        { ...axis, size: 40 },
      ],
      series: [
        {},
        ...ids.flatMap((id, i): uPlot.Series[] => {
          const style = groupStyle(i);
          const stroke = colors[style.color] ?? '';
          return [
            {
              label: `${id} lag`,
              stroke,
              width: 2,
              dash: [...style.dash],
              points: { show: false },
            },
            {
              label: `${id} at least`,
              stroke,
              width: 1.5,
              dash: [...LOWER_DASH],
              points: { show: false },
            },
          ];
        }),
      ],
      hooks: { draw: [drawOverlay] },
    };
    const u = new uPlot(opts, dataRef.current, el);
    const [lo, hi] = domainRef.current;
    u.setScale('x', { min: lo / 1000, max: hi / 1000 });
    const onClick = (event: MouseEvent) => {
      pick.current(Math.round(u.posToVal(event.offsetX, 'x') * 1000));
    };
    u.over.addEventListener('click', onClick);
    u.over.style.cursor = 'pointer';
    plot.current = u;

    const observer = new ResizeObserver(() => {
      const r = el.getBoundingClientRect();
      if (r.width > 0 && r.height > 0) u.setSize({ width: r.width, height: r.height });
    });
    observer.observe(el);
    return () => {
      observer.disconnect();
      u.over.removeEventListener('click', onClick);
      u.destroy();
      plot.current = null;
    };
  }, [groupKey]);

  // New samples or a moved window: new data, then the x range (setData rescales y only).
  useEffect(() => {
    const u = plot.current;
    if (u === null) return;
    u.batch(() => {
      u.setData(data);
      u.setScale('x', { min: domain[0] / 1000, max: domain[1] / 1000 });
    });
  }, [data, domain[0], domain[1]]);

  // The viewed moment, markers and labels changed without new data: repaint the overlay.
  useEffect(() => {
    plot.current?.redraw(false, false);
  }, [overlay.viewed, overlay.dangers, overlay.lags]);

  return (
    <div
      ref={ref}
      role="img"
      aria-label={label}
      className="relative min-w-0 flex-1 py-1 pl-2"
      data-testid="lag-plot"
      // The danger lines are canvas pixels: their count is readable here (e2e).
      data-danger-count={overlay.dangers.length}
    />
  );
}

/** Legend on the right (wireframe 05): each group's line style, its current lag, and what lag is. */
function Legend({ lags }: { lags: readonly CurrentLag[] }) {
  return (
    <aside
      aria-label="Lag chart legend"
      className="flex w-[184px] shrink-0 flex-col gap-1 overflow-y-auto border-l border-divider px-3 py-2 text-[11px] text-status"
    >
      <h3 className="text-[11px] font-semibold text-status/70">Lag by group</h3>
      <ul className="flex flex-col gap-1">
        {lags.map((l, i) => {
          const style = groupStyle(i);
          return (
            <li key={l.groupId} className="flex items-center gap-1.5" data-testid="lag-legend-row">
              <svg width="22" height="6" aria-hidden="true" className="shrink-0">
                <line
                  x1="0"
                  x2="22"
                  y1="3"
                  y2="3"
                  strokeWidth="2"
                  strokeDasharray={style.dash.join(' ')}
                  className={style.color === 0 ? 'stroke-status' : 'stroke-primary'}
                />
              </svg>
              <span className="sr-only">{style.dashName} line:</span>
              <span className="min-w-0 flex-1 truncate">{l.groupId}</span>
              <span className="font-mono">{lagText(l)}</span>
            </li>
          );
        })}
      </ul>
      <p className="mt-auto leading-snug text-status/70">
        Lag: records written to the topic that the group hasn’t committed yet. Dotted: at least that
        many (some partitions have no committed offset). ⚠: a failure.
      </p>
    </aside>
  );
}
