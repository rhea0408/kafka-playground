import type { EngineEvent } from '@kp/engine';
import { describe, expect, it } from 'vitest';
import { MarkerLog, type Marker } from './markers.ts';
import { approxTime, keyTarget, markerAtOrBefore, sliderText } from './scrub.ts';

let seq = 0;
const ev = (t: number, payload: Record<string, unknown>): EngineEvent =>
  ({ t, seq: seq++, ...payload }) as EngineEvent;

function markers(): readonly Marker[] {
  const log = new MarkerLog();
  log.add([
    ev(5000, { type: 'BrokerStopped', brokerId: 'b1', reason: 'crash' }),
    ev(14_000, { type: 'BrokerFenced', brokerId: 'b1', reason: 'session-timeout' }),
  ]);
  return log.markers;
}

describe('scrubber helpers (M4b-T6)', () => {
  it('approxTime: whole seconds only', () => {
    expect(approxTime(41_200)).toBe('≈ 00:41');
    expect(approxTime(0)).toBe('≈ 00:00');
    expect(approxTime(6_065_000)).toBe('≈ 101:05');
  });

  it('markerAtOrBefore: the newest marker at or before t', () => {
    const m = markers();
    expect(markerAtOrBefore(m, 4999)).toBeUndefined();
    expect(markerAtOrBefore(m, 5000)?.t).toBe(5000);
    expect(markerAtOrBefore(m, 20_000)?.t).toBe(14_000);
  });

  it('sliderText: seconds, the last event and live', () => {
    const m = markers();
    const crashed = markerAtOrBefore(m, 5000)?.label ?? '';
    expect(sliderText(1000, false, m)).toBe('1 second');
    expect(sliderText(41_900, false, m)).toMatch(/^41 seconds, after /);
    expect(sliderText(6000, false, m)).toBe(`6 seconds, after ${crashed}`);
    expect(sliderText(20_000, true, [])).toBe('20 seconds, live');
  });

  it('keyTarget: arrows move 1 s, clamped at 0; the live end means live', () => {
    expect(keyTarget('ArrowLeft', false, 10_000, 20_000, [])).toEqual({ t: 9000 });
    expect(keyTarget('ArrowRight', false, 10_000, 20_000, [])).toEqual({ t: 11_000 });
    expect(keyTarget('ArrowLeft', false, 500, 20_000, [])).toEqual({ t: 0 });
    expect(keyTarget('ArrowRight', false, 19_500, 20_000, [])).toBe('live');
    expect(keyTarget('Home', false, 10_000, 20_000, [])).toEqual({ t: 0 });
    expect(keyTarget('End', false, 10_000, 20_000, [])).toBe('live');
    expect(keyTarget('a', false, 10_000, 20_000, [])).toBeNull();
  });

  it('keyTarget: Shift+arrows jump between markers', () => {
    const m = markers();
    expect(keyTarget('ArrowLeft', true, 20_000, 30_000, m)).toEqual({ t: 14_000 });
    expect(keyTarget('ArrowLeft', true, 14_000, 30_000, m)).toEqual({ t: 5000 });
    expect(keyTarget('ArrowLeft', true, 5000, 30_000, m)).toEqual({ t: 0 });
    expect(keyTarget('ArrowRight', true, 0, 30_000, m)).toEqual({ t: 5000 });
    expect(keyTarget('ArrowRight', true, 5000, 30_000, m)).toEqual({ t: 14_000 });
    expect(keyTarget('ArrowRight', true, 14_000, 30_000, m)).toBe('live');
  });
});
