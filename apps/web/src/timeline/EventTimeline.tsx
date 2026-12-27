/**
 * Event timeline (M4b-T5, FR-6.3, B5): the run from 0 to the live end, with markers for the
 * important events and a playhead at the shown sim time. Sizes from wireframes 02 and 03, in
 * content coordinates (the 36 px tab bar above is not counted): axis at y = 54, normal markers
 * 2 × 18, danger markers 4 × 34 with a bold "⚠" label, playhead 2 × 60, time in mono at the top
 * left. The axis stretches with the panel.
 *
 * Only this component reads the sim time, so 30 frames per second re-render the timeline, not
 * the whole bottom panel.
 *
 * Scrubber (M4b-T6, B6): the playhead has a 14 × 50 handle. Dragging it shows keyframe previews (at
 * most one per animation frame) and rewinds to the exact moment on release; clicking the axis or a
 * marker rewinds without a drag. The handle is a `role="slider"`: ← / → 1 s, Shift+← / → previous
 * or next marker, Home the start, End live, Esc cancels a drag. The state changes at once, with no
 * easing, so there is nothing to turn off under reduced motion.
 */

import { formatSimTime, type SimTime } from '@kp/engine';
import {
  useCallback,
  useEffect,
  useMemo,
  useRef,
  useState,
  type KeyboardEvent,
  type MouseEvent,
  type PointerEvent,
} from 'react';
import { useActions } from '../actions/actions-context.tsx';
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
import { markerTooltip, visibleMarkers, type Marker } from './markers.ts';
import { approxTime, keyTarget, sliderText, type ScrubTarget } from './scrub.ts';

/** Axis inset from the panel's left and right edges (wireframe: 40 px). */
export const AXIS_INSET_PX = 40;
/** Axis width before the panel has been measured (and in jsdom): the wireframe's 740 px. */
export const DEFAULT_AXIS_WIDTH = 740;
const HEIGHT = 164;
const AXIS_Y = 54;
/** Scrubber handle (B6): 14 × 50, centred on the playhead. */
const HANDLE_W = 14;
const HANDLE_H = 50;

const requestFrame = (run: () => void): number =>
  typeof requestAnimationFrame === 'function' ? requestAnimationFrame(run) : setTimeout(run, 16);
const cancelFrame = (id: number): void => {
  if (typeof cancelAnimationFrame === 'function') cancelAnimationFrame(id);
  else clearTimeout(id);
};

/** A drag of the handle in progress. */
interface Drag {
  readonly pointerId: number;
  /** Time under the pointer. */
  readonly t: SimTime;
  /** Where the run was shown before the drag, for Esc. */
  readonly from: ScrubTarget;
  /** Whether a preview was sent (Esc then has something to undo). */
  readonly previewed: boolean;
}

/**
 * The scrubber's state and commands. `target` is a requested moment still being rebuilt: the
 * playhead shows it at once, and the next key press counts from it.
 */
function useScrubber(liveT: SimTime) {
  const actions = useActions();
  const [drag, setDrag] = useState<Drag | null>(null);
  const [target, setTarget] = useState<SimTime | null>(null);
  const request = useRef(0);
  const frame = useRef<{ id: number; t: SimTime } | null>(null);

  const cancelPreview = useCallback(() => {
    if (frame.current !== null) cancelFrame(frame.current.id);
    frame.current = null;
  }, []);
  useEffect(() => cancelPreview, [cancelPreview]);

  const go = useCallback(
    (to: ScrubTarget) => {
      cancelPreview();
      const id = ++request.current;
      if (to === 'live' || to.t >= liveT) {
        setTarget(null);
        void actions.backToLive();
        return;
      }
      setTarget(to.t);
      void actions.rewindTo({ t: to.t }).finally(() => {
        if (request.current === id) setTarget(null);
      });
    },
    [actions, cancelPreview, liveT],
  );

  /** At most one preview per animation frame: the newest time wins. */
  const preview = useCallback(
    (t: SimTime) => {
      if (frame.current !== null) {
        frame.current.t = t;
        return;
      }
      const pending = { id: 0, t };
      pending.id = requestFrame(() => {
        frame.current = null;
        void actions.preview(pending.t);
      });
      frame.current = pending;
    },
    [actions],
  );

  return { drag, setDrag, target, go, preview, cancelPreview };
}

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
  const previewing = useSimStore((s) => s.previewing);
  const [ref, measured] = useWidth<HTMLDivElement>();
  const scrub = useScrubber(liveT);
  const { drag, setDrag, target, go, preview, cancelPreview } = scrub;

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
  // The handle follows the pointer while dragging and a requested moment while it is rebuilt.
  const shownT = drag?.t ?? target ?? t;
  const playX = scale.x(shownT);
  const past = mode === 'past' || drag !== null || target !== null;
  const approx = drag !== null || (previewing && target === null);
  /** Sim time under a client x (clamped to the run). */
  const timeAt = (clientX: number): SimTime => {
    const left = ref.current?.getBoundingClientRect().left ?? 0;
    return Math.min(scale.t(clientX - left - AXIS_INSET_PX), liveT);
  };

  const onAxisClick = (event: MouseEvent) => {
    go({ t: timeAt(event.clientX) });
  };
  const onMarkerClick = (marker: Marker) => {
    // The marker's own event: the state right after it (everything at its time applied).
    go({ t: marker.t });
  };

  const onHandleDown = (event: PointerEvent<HTMLDivElement>) => {
    if (event.button !== 0) return;
    event.preventDefault();
    event.currentTarget.focus();
    event.currentTarget.setPointerCapture(event.pointerId);
    setDrag({
      pointerId: event.pointerId,
      t: shownT,
      from: past ? { t: shownT } : 'live',
      previewed: false,
    });
  };
  const onHandleMove = (event: PointerEvent<HTMLDivElement>) => {
    if (drag?.pointerId !== event.pointerId) return;
    const at = timeAt(event.clientX);
    if (at === drag.t) return;
    setDrag({ ...drag, t: at, previewed: true });
    preview(at);
  };
  const onHandleUp = (event: PointerEvent<HTMLDivElement>) => {
    if (drag?.pointerId !== event.pointerId) return;
    setDrag(null);
    if (drag.previewed) go({ t: drag.t });
  };
  const cancelDrag = () => {
    if (drag === null) return;
    setDrag(null);
    cancelPreview();
    if (drag.previewed) go(drag.from);
  };
  const onHandleKey = (event: KeyboardEvent<HTMLDivElement>) => {
    if (event.key === 'Escape') {
      if (drag !== null) {
        event.preventDefault();
        cancelDrag();
      }
      return;
    }
    if (drag !== null) return;
    const to = keyTarget(event.key, event.shiftKey, shownT, liveT, shown);
    if (to === null) return;
    event.preventDefault();
    if (to === 'live' && !past) return;
    go(to);
  };

  const dangers = clusters.reduce(
    (n, c) => n + c.markers.filter((m) => m.severity === 'danger').length,
    0,
  );

  return (
    <div ref={ref} className="relative h-full min-h-[164px] w-full" data-testid="event-timeline">
      <p className="absolute left-10 top-2.5 font-mono text-[10px] text-status/70">
        {/* A preview shows a keyframe up to one interval old: only "≈ mm:ss" until it settles. */}
        {approx ? `t ${approxTime(shownT)}` : `t = ${formatSimTime(shownT)}`}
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
        aria-label={`Event timeline from 0:00 to ${tickLabel(scale.end)}: ${String(shown.length)} markers, ${String(dangers)} failures. ${past ? `Viewing ${formatSimTime(shownT)}.` : 'Live.'}`}
      >
        <g transform={`translate(${String(AXIS_INSET_PX)} 0)`}>
          {/* Click anywhere along the axis to see that moment (the handle is the keyboard way). */}
          <rect
            x={0}
            y={20}
            width={scale.width}
            height={HEIGHT - 32}
            className="cursor-pointer fill-transparent"
            onClick={onAxisClick}
            data-testid="timeline-axis"
          />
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
            <ClusterMark key={c.lead.seq} cluster={c} onClick={onMarkerClick} />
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
                className="pointer-events-none fill-surface/60"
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
            className="pointer-events-none fill-primary"
            data-testid="timeline-playhead"
          />
        </g>
      </svg>
      <div
        role="slider"
        tabIndex={0}
        aria-label="Viewed time"
        aria-orientation="horizontal"
        aria-valuemin={0}
        aria-valuemax={liveT}
        aria-valuenow={shownT}
        aria-valuetext={sliderText(shownT, !past, shown)}
        title="Drag to look at an earlier moment. Arrow keys: 1 s; Shift+arrows: markers; End: live."
        data-testid="timeline-handle"
        className="absolute cursor-ew-resize touch-none rounded-[3px] border-2 border-surface bg-primary shadow focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-primary"
        style={{
          left: AXIS_INSET_PX + playX - HANDLE_W / 2,
          top: AXIS_Y - HANDLE_H / 2,
          width: HANDLE_W,
          height: HANDLE_H,
        }}
        onPointerDown={onHandleDown}
        onPointerMove={onHandleMove}
        onPointerUp={onHandleUp}
        onPointerCancel={cancelDrag}
        onKeyDown={onHandleKey}
      />
    </div>
  );
}

/** One marker or cluster: size and weight say danger, never color alone. Click: its moment. */
function ClusterMark({
  cluster,
  onClick,
}: {
  cluster: Cluster;
  onClick: (marker: Marker) => void;
}) {
  const danger = cluster.severity === 'danger';
  const muted = cluster.severity === 'muted';
  const w = danger ? 4 : 2;
  const h = danger ? 34 : muted ? 12 : 18;
  const tooltip = markerTooltip(cluster.markers).join('\n');
  return (
    <g
      data-testid="timeline-marker"
      data-severity={cluster.severity}
      className="cursor-pointer"
      onClick={() => {
        onClick(cluster.lead);
      }}
    >
      <title>{tooltip}</title>
      <rect
        x={cluster.x - w / 2}
        y={AXIS_Y - h / 2}
        width={w}
        height={h}
        className={danger ? 'fill-danger' : muted ? 'fill-border' : 'fill-status/70'}
      />
      {/* After the mark (tests read the first rect). A wider transparent hit area: the marks are 2–4 px wide. */}
      <rect
        x={cluster.x - 4}
        y={AXIS_Y - h / 2}
        width={8}
        height={h}
        className="fill-transparent"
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
