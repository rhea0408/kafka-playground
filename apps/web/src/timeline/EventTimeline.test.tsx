// @vitest-environment jsdom
import type { EngineEvent } from '@kp/engine';
import { act, cleanup, fireEvent, render, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it, vi } from 'vitest';
import type { Actions } from '../actions/actions.ts';
import { ActionsProvider } from '../actions/actions-context.tsx';
import { resetSimStore, useSimStore } from '../stores/sim-store.ts';
import { resetUiStore, setShowInternalTopics } from '../stores/ui-store.ts';
import { EventTimeline as Timeline } from './EventTimeline.tsx';
import { applyMarkerFrame, resetMarkerStore } from './marker-store.ts';

let seq = 0;
const ev = (t: number, payload: Record<string, unknown>): EngineEvent =>
  ({ t, seq: seq++, ...payload }) as EngineEvent;

/** Feeds events to the marker store as a live diff frame would. */
function liveEvents(events: EngineEvent[], liveT: number): void {
  act(() => {
    applyMarkerFrame({
      kind: 'diff',
      frame: 1,
      t: liveT,
      playing: false,
      speed: 1,
      mode: 'live',
      liveT,
      rebuild: null,
      events,
      lag: [],
      diff: {},
    });
    useSimStore.setState({ t: liveT, liveT, mode: 'live' });
  });
}

/** Fake actions: the scrubber's calls are recorded, rewinds resolve at once. */
function fakeActions() {
  return {
    preview: vi.fn(() => Promise.resolve({ ok: true as const })),
    rewindTo: vi.fn(() => Promise.resolve({ ok: true as const })),
    backToLive: vi.fn(() => Promise.resolve()),
  };
}
let actions = fakeActions();

/** The timeline with the fake actions above it. */
function EventTimeline() {
  return (
    <ActionsProvider actions={actions as unknown as Actions}>
      <Timeline />
    </ActionsProvider>
  );
}

beforeEach(() => {
  actions = fakeActions();
  resetSimStore();
  resetUiStore();
  resetMarkerStore();
});
afterEach(cleanup);

describe('EventTimeline', () => {
  it('empty run: an explanation, the playhead at 0, and no markers', () => {
    render(<EventTimeline />);
    expect(screen.getByText(/No events yet/)).toBeDefined();
    expect(screen.queryAllByTestId('timeline-marker')).toHaveLength(0);
    expect(screen.getByText('t = 00:00.000')).toBeDefined();
    expect(screen.getByTestId('timeline-playhead').getAttribute('x')).toBe('-1');
  });

  it('live: markers with danger by size and "⚠", the playhead at the live end', () => {
    render(<EventTimeline />);
    liveEvents(
      [
        ev(5000, { type: 'BrokerStopped', brokerId: 'b1', reason: 'crash' }),
        ev(14_000, { type: 'BrokerFenced', brokerId: 'b1', reason: 'session-timeout' }),
      ],
      20_000,
    );
    const marks = screen.getAllByTestId('timeline-marker');
    expect(marks.map((m) => m.dataset.severity)).toEqual(['danger', 'normal']);
    const [danger, normal] = marks.map((m) => m.querySelector('rect'));
    expect(danger?.getAttribute('width')).toBe('4');
    expect(danger?.getAttribute('height')).toBe('34');
    expect(normal?.getAttribute('height')).toBe('18');
    expect(screen.getByText('⚠ b1 crashed')).toBeDefined();
    expect(screen.getByText('b1 fenced')).toBeDefined();
    // Tooltip: the formatEvent line.
    expect(marks[0]?.querySelector('title')?.textContent).toMatch(/BrokerStopped/);
    // The axis is 30 s long (minimum): the playhead at 20 s is 2/3 along the 740 px axis.
    const x = Number(screen.getByTestId('timeline-playhead').getAttribute('x'));
    expect(x + 1).toBeCloseTo((740 * 20) / 30);
    expect(screen.queryByTestId('timeline-future')).toBeNull();
    expect(screen.getByRole('img').getAttribute('aria-label')).toMatch(
      /2 markers, 1 failures. Live/,
    );
  });

  it('past: the future after the playhead is lighter and the live end keeps its tick', () => {
    render(<EventTimeline />);
    liveEvents([ev(5000, { type: 'BrokerStopped', brokerId: 'b1', reason: 'crash' })], 60_000);
    act(() => {
      useSimStore.setState({ t: 15_000, liveT: 60_000, mode: 'past' });
    });
    expect(screen.getByText('t = 00:15.000 of 01:00.000')).toBeDefined();
    const future = screen.getByTestId('timeline-future');
    expect(Number(future.getAttribute('x'))).toBeCloseTo(740 / 4);
    expect(screen.getByTestId('timeline-live-end')).toBeDefined();
    expect(screen.getByText('live 01:00.000')).toBeDefined();
  });

  it('internal-topic markers appear only with the setting', () => {
    render(<EventTimeline />);
    liveEvents(
      [
        ev(1000, {
          type: 'IsrShrunk',
          topic: '__consumer_offsets',
          partition: 0,
          removed: ['b1'],
          isr: ['b2'],
          elr: [],
          partitionEpoch: 1,
        }),
      ],
      2000,
    );
    expect(screen.queryAllByTestId('timeline-marker')).toHaveLength(0);
    act(() => {
      setShowInternalTopics(true);
    });
    expect(screen.getAllByTestId('timeline-marker')).toHaveLength(1);
  });

  it('5,000 markers render as clusters, without a label pile-up', () => {
    render(<EventTimeline />);
    const events = Array.from({ length: 5000 }, (_, i) =>
      ev(i * 1200, { type: 'BrokerStarted', brokerId: `b${String(i % 3)}` }),
    );
    const started = performance.now();
    liveEvents(events, 6_000_000);
    expect(performance.now() - started).toBeLessThan(2000);
    const marks = screen.getAllByTestId('timeline-marker');
    expect(marks.length).toBeLessThan(200); // ~740 px / 8 px
    expect(screen.getAllByText(/started/).length).toBeLessThan(60);
  });

  describe('scrubber (M4b-T6)', () => {
    // jsdom has no pointer capture.
    beforeEach(() => {
      Element.prototype.setPointerCapture = vi.fn();
    });
    const handle = () => screen.getByRole('slider', { name: 'Viewed time' });
    const crashAndFence = () => {
      liveEvents(
        [
          ev(5000, { type: 'BrokerStopped', brokerId: 'b1', reason: 'crash' }),
          ev(14_000, { type: 'BrokerFenced', brokerId: 'b1', reason: 'session-timeout' }),
        ],
        20_000,
      );
    };

    it('the handle is a 14 × 50 slider at the playhead, with a spoken value', () => {
      render(<EventTimeline />);
      crashAndFence();
      const h = handle();
      expect(h.style.width).toBe('14px');
      expect(h.style.height).toBe('50px');
      expect(h.getAttribute('aria-valuemax')).toBe('20000');
      expect(h.getAttribute('aria-valuenow')).toBe('20000');
      expect(h.getAttribute('aria-valuetext')).toBe('20 seconds, after b1 fenced, live');
      act(() => {
        useSimStore.setState({ t: 6000, mode: 'past' });
      });
      expect(handle().getAttribute('aria-valuetext')).toBe('6 seconds, after b1 crashed');
    });

    it('keyboard: ← 1 s back, Shift+← the previous marker, Home the start, End live', async () => {
      render(<EventTimeline />);
      crashAndFence();
      // Live and End: nothing to do.
      fireEvent.keyDown(handle(), { key: 'End' });
      expect(actions.backToLive).not.toHaveBeenCalled();
      fireEvent.keyDown(handle(), { key: 'ArrowLeft' });
      expect(actions.rewindTo).toHaveBeenLastCalledWith({ t: 19_000 });
      fireEvent.keyDown(handle(), { key: 'Home' });
      expect(actions.rewindTo).toHaveBeenLastCalledWith({ t: 0 });

      // The rewinds settle (the requested moment is no longer pending), and the host shows 16 s.
      await act(async () => {
        await Promise.resolve();
        useSimStore.setState({ t: 16_000, mode: 'past' });
      });
      fireEvent.keyDown(handle(), { key: 'ArrowLeft', shiftKey: true });
      expect(actions.rewindTo).toHaveBeenLastCalledWith({ t: 14_000 });
      fireEvent.keyDown(handle(), { key: 'End' });
      expect(actions.backToLive).toHaveBeenCalledTimes(1);
    });

    it('a key press while a rewind is still rebuilding counts from the requested moment', () => {
      render(<EventTimeline />);
      crashAndFence();
      actions.rewindTo.mockImplementation(() => new Promise(() => undefined));
      fireEvent.keyDown(handle(), { key: 'ArrowLeft' });
      fireEvent.keyDown(handle(), { key: 'ArrowLeft' });
      expect(actions.rewindTo.mock.calls.map((c) => c)).toEqual([[{ t: 19_000 }], [{ t: 18_000 }]]);
      // The handle shows the requested moment at once.
      expect(handle().getAttribute('aria-valuenow')).toBe('18000');
    });

    it('dragging previews at most once per animation frame and rewinds on release', () => {
      vi.useFakeTimers();
      try {
        render(<EventTimeline />);
        crashAndFence();
        const h = handle();
        // jsdom has no layout: the panel's left edge is 0, the axis starts at 40 px.
        fireEvent.pointerDown(h, { pointerId: 1, button: 0, clientX: 40 + 493 });
        fireEvent.pointerMove(h, { pointerId: 1, clientX: 40 + 370 }); // 15 s on 740 px / 30 s
        fireEvent.pointerMove(h, { pointerId: 1, clientX: 40 + 185 }); // 7.5 s
        expect(screen.getByText('t ≈ 00:07 of 00:20.000')).toBeDefined();
        expect(actions.preview).not.toHaveBeenCalled();
        act(() => {
          vi.advanceTimersByTime(20);
        });
        expect(actions.preview).toHaveBeenCalledTimes(1);
        expect(actions.preview).toHaveBeenLastCalledWith(7500);
        fireEvent.pointerUp(h, { pointerId: 1, clientX: 40 + 185 });
        expect(actions.rewindTo).toHaveBeenCalledWith({ t: 7500 });
      } finally {
        vi.useRealTimers();
      }
    });

    it('Esc cancels a drag: back to where the run was shown (live here)', () => {
      vi.useFakeTimers();
      try {
        render(<EventTimeline />);
        crashAndFence();
        const h = handle();
        fireEvent.pointerDown(h, { pointerId: 1, button: 0, clientX: 40 + 493 });
        fireEvent.pointerMove(h, { pointerId: 1, clientX: 40 + 185 });
        fireEvent.keyDown(h, { key: 'Escape' });
        act(() => {
          vi.advanceTimersByTime(20);
        });
        expect(actions.preview).not.toHaveBeenCalled();
        expect(actions.backToLive).toHaveBeenCalledTimes(1);
        fireEvent.pointerUp(h, { pointerId: 1, clientX: 40 + 185 });
        expect(actions.rewindTo).not.toHaveBeenCalled();
      } finally {
        vi.useRealTimers();
      }
    });

    it('clicking a marker shows the moment right after its event; clicking the axis, that time', () => {
      render(<EventTimeline />);
      crashAndFence();
      const [crash] = screen.getAllByTestId('timeline-marker');
      if (crash === undefined) throw new Error('no marker');
      fireEvent.click(crash);
      expect(actions.rewindTo).toHaveBeenLastCalledWith({ t: 5000 });
      fireEvent.click(screen.getByTestId('timeline-axis'), { clientX: 40 + 74 });
      expect(actions.rewindTo).toHaveBeenLastCalledWith({ t: 3000 });
      // Beyond the live end: back to live (here: already live, so the host does nothing).
      fireEvent.click(screen.getByTestId('timeline-axis'), { clientX: 40 + 700 });
      expect(actions.backToLive).toHaveBeenCalledTimes(1);
    });
  });
});
