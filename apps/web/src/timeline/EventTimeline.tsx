/**
 * Event timeline (M4b-T5, FR-6.3, B5): the run from 0 to the live end, with markers for the
 * important events and a playhead at the shown sim time. Sizes from wireframes 02 and 03, in
 * content coordinates (the 36 px tab bar above is not counted): axis at y = 54, normal markers
 * 2 × 18, danger markers 4 × 34 with a bold "⚠" label, playhead 2 × 60, time in mono at the top
 * left. The axis stretches with the panel.
 *
 * Only this component reads the sim time, so 30 frames per second re-render the timeline, not
 * the whole bottom panel.
 */

import { formatSimTime } from '@kp/engine';
import { useEffect, useMemo, useRef, useState } from 'react';
import { useSimStore } from '../stores/sim-store.ts';
import { useUiStore } from '../stores/ui-store.ts';
import {
  clusterMarkers,
  placeLabels,
  tickLabel,
  ticks,
  timeScale,
  type Cluster,
} from './layout.ts';
import { useMarkerStore } from './marker-store.ts';
import { markerTooltip, visibleMarkers } from './markers.ts';

/** Axis inset from the panel's left and right edges (wireframe: 40 px). */
export const AXIS_INSET_PX = 40;
/** Axis width before the panel has been measured (and in jsdom): the wireframe's 740 px. */
export const DEFAULT_AXIS_WIDTH = 740;
const HEIGHT = 164;
const AXIS_Y = 54;

/** Width of an element, kept up to date with a ResizeObserver. */
function useWidth<T extends Element>() {
  const ref = useRef<T>(null);
  const [width, setWidth] = useState(0);
  useEffect(() => {
    const el = ref.current;
    if (el === null) return;
    const measure = () => {
      setWidth(el.getBoundingClientRect().width);
    };
    measure();
    const observer = new ResizeObserver(measure);
    observer.observe(el);
    return () => {
      observer.disconnect();
    };
  }, []);
  return [ref, width] as const;
}

export function EventTimeline() {
  const t = useSimStore((s) => s.t);
  const liveT = useSimStore((s) => s.liveT);
  const mode = useSimStore((s) => s.mode);
  const markers = useMarkerStore((s) => s.markers);
  const version = useMarkerStore((s) => s.version);
  const showInternal = useUiStore((s) => s.showInternalTopics);
  const [ref, measured] = useWidth<HTMLDivElement>();

  const axisWidth = measured > 0 ? measured - 2 * AXIS_INSET_PX : DEFAULT_AXIS_WIDTH;
  const scale = useMemo(() => timeScale(liveT, axisWidth), [liveT, axisWidth]);
  // `version` changes when a merged marker changes in place, `markers` when one is added.
  const shown = useMemo(
    () => (version >= 0 ? visibleMarkers(markers, showInternal) : []),
    [markers, version, showInternal],
  );
  const clusters = useMemo(() => clusterMarkers(shown, scale), [shown, scale]);
  const labels = useMemo(() => placeLabels(clusters, scale.width), [clusters, scale.width]);
  const tickTimes = ticks(scale);
  const playX = scale.x(t);
  const past = mode === 'past';
  const dangers = clusters.reduce(
    (n, c) => n + c.markers.filter((m) => m.severity === 'danger').length,
    0,
  );

  return (
    <div ref={ref} className="relative h-full min-h-[164px] w-full" data-testid="event-timeline">
      <p className="absolute left-10 top-2.5 font-mono text-[10px] text-status/70">
        t = {formatSimTime(t)}
        {past ? ` of ${formatSimTime(liveT)}` : ''}
      </p>
      {shown.length === 0 && (
        <p className="absolute left-10 top-[120px] text-[12px] text-status/70">
          No events yet. Failures, elections, rebalances and your changes appear here as they
          happen.
        </p>
      )}
      <svg
        className="absolute left-0 top-0 overflow-visible"
        width={scale.width + 2 * AXIS_INSET_PX}
        height={HEIGHT}
        role="img"
        aria-label={`Event timeline from 0:00 to ${tickLabel(scale.end)}: ${String(shown.length)} markers, ${String(dangers)} failures. ${past ? `Viewing ${formatSimTime(t)}.` : 'Live.'}`}
      >
        <g transform={`translate(${String(AXIS_INSET_PX)} 0)`}>
          <line
            x1={0}
            x2={scale.width}
            y1={AXIS_Y}
            y2={AXIS_Y}
            strokeWidth={2}
            className="stroke-border"
          />
          {tickTimes.map((tick) => (
            <g key={tick} className="fill-status/60 stroke-border">
              <line x1={scale.x(tick)} x2={scale.x(tick)} y1={AXIS_Y + 1} y2={AXIS_Y + 5} />
              <text
                x={scale.x(tick)}
                y={HEIGHT - 14}
                textAnchor="middle"
                className="stroke-none font-mono text-[9px]"
              >
                {tickLabel(tick)}
              </text>
            </g>
          ))}
          {clusters.map((c) => (
            <ClusterMark key={c.lead.seq} cluster={c} />
          ))}
          {labels.map((l) => (
            <text
              key={l.cluster.lead.seq}
              x={l.x}
              y={l.row === 0 ? (l.cluster.severity === 'danger' ? 98 : 80) : 38}
              className={
                l.cluster.severity === 'danger'
                  ? 'fill-danger-text text-[10px] font-bold'
                  : l.cluster.severity === 'muted'
                    ? 'fill-status/60 text-[10px]'
                    : 'fill-status/80 text-[10px]'
              }
              aria-hidden
            >
              {l.text}
            </text>
          ))}
          {past && (
            <>
              {/* The future after the viewed moment is drawn lighter. */}
              <rect
                x={playX}
                y={20}
                width={Math.max(scale.width - playX, 0)}
                height={HEIGHT - 32}
                className="fill-surface/60"
                data-testid="timeline-future"
              />
              <line
                x1={scale.width}
                x2={scale.width}
                y1={AXIS_Y - 14}
                y2={AXIS_Y + 14}
                strokeWidth={2}
                className="stroke-status"
                data-testid="timeline-live-end"
              />
              <text
                x={scale.width}
                y={AXIS_Y - 18}
                textAnchor="end"
                className="fill-status font-mono text-[9px]"
              >
                live {formatSimTime(liveT)}
              </text>
            </>
          )}
          <rect
            x={playX - 1}
            y={AXIS_Y - 30}
            width={2}
            height={60}
            className="fill-primary"
            data-testid="timeline-playhead"
          />
        </g>
      </svg>
    </div>
  );
}

/** One marker or cluster: size and weight say danger, never color alone. */
function ClusterMark({ cluster }: { cluster: Cluster }) {
  const danger = cluster.severity === 'danger';
  const muted = cluster.severity === 'muted';
  const w = danger ? 4 : 2;
  const h = danger ? 34 : muted ? 12 : 18;
  const tooltip = markerTooltip(cluster.markers).join('\n');
  return (
    <g data-testid="timeline-marker" data-severity={cluster.severity}>
      <title>{tooltip}</title>
      <rect
        x={cluster.x - w / 2}
        y={AXIS_Y - h / 2}
        width={w}
        height={h}
        className={danger ? 'fill-danger' : muted ? 'fill-border' : 'fill-status/70'}
      />
      {cluster.markers.length > 1 && (
        <circle
          cx={cluster.x}
          cy={AXIS_Y - h / 2 - 3}
          r={2}
          className={danger ? 'fill-danger' : 'fill-status/70'}
        />
      )}
    </g>
  );
}
