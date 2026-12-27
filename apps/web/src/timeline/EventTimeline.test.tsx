// @vitest-environment jsdom
import type { EngineEvent } from '@kp/engine';
import { act, cleanup, render, screen } from '@testing-library/react';
import { afterEach, beforeEach, describe, expect, it } from 'vitest';
import { resetSimStore, useSimStore } from '../stores/sim-store.ts';
import { resetUiStore, setShowInternalTopics } from '../stores/ui-store.ts';
import { EventTimeline } from './EventTimeline.tsx';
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

beforeEach(() => {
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
});
