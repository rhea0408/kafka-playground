import type { EngineEvent } from '@kp/engine';
import { describe, expect, it } from 'vitest';
import {
  CLUSTER_GAP_PX,
  clusterMarkers,
  clusterText,
  MIN_DOMAIN_MS,
  MIN_TICK_GAP_PX,
  placeLabels,
  tickLabel,
  ticks,
  timeScale,
} from './layout.ts';
import type { Marker, MarkerSeverity } from './markers.ts';

let seq = 0;
function marker(t: number, severity: MarkerSeverity = 'normal', label = `m${String(t)}`): Marker {
  const event = { t, seq, type: 'BrokerStarted', brokerId: 'b1' } as EngineEvent;
  return {
    group: 'broker',
    severity,
    label,
    key: label,
    internal: false,
    t,
    seq: seq++,
    lastT: t,
    count: 1,
    events: [event],
  };
}

describe('timeScale', () => {
  it('fits the whole run, with at least 30 s', () => {
    const small = timeScale(5000, 740);
    expect(small.end).toBe(MIN_DOMAIN_MS);
    expect(small.x(15_000)).toBe(370);
    const big = timeScale(65_000, 650);
    expect(big.end).toBe(65_000);
    expect(big.x(65_000)).toBe(650);
    expect(big.x(-5)).toBe(0);
    expect(big.x(99_999)).toBe(650);
    expect(big.t(325)).toBe(32_500);
    expect(big.t(-10)).toBe(0);
  });
});

describe('ticks', () => {
  it('sit at round sim times, at least 64 px apart, from 0', () => {
    for (const [liveT, width] of [
      [0, 740],
      [65_000, 740],
      [600_000, 740],
      [3_600_000, 300],
      [36_000_000, 740],
    ] as const) {
      const scale = timeScale(liveT, width);
      const ts = ticks(scale);
      expect(ts[0]).toBe(0);
      for (let i = 1; i < ts.length; i++) {
        const t = ts[i] ?? 0;
        expect(scale.x(t) - scale.x(ts[i - 1] ?? 0)).toBeGreaterThanOrEqual(MIN_TICK_GAP_PX - 1e-9);
        expect(t % 1000).toBe(0);
      }
      expect(ts.at(-1)).toBeLessThanOrEqual(scale.end);
    }
  });

  it('labels read as m:ss or h:mm:ss', () => {
    expect(tickLabel(0)).toBe('0:00');
    expect(tickLabel(65_000)).toBe('1:05');
    expect(tickLabel(3_720_000)).toBe('1:02:00');
  });
});

describe('clusterMarkers', () => {
  const scale = timeScale(100_000, 1000); // 100 ms per px

  it('joins markers closer than 8 px; danger decides the look', () => {
    const ms = [marker(1000), marker(1500, 'danger', 'b1 crashed'), marker(1700), marker(5000)];
    const clusters = clusterMarkers(ms, scale);
    expect(clusters.map((c) => c.markers.length)).toEqual([3, 1]);
    expect(clusters[0]).toMatchObject({ x: 10, severity: 'danger', count: 3 });
    expect(clusters[0]?.lead.label).toBe('b1 crashed');
    expect(clusterText(clusters[0] ?? (undefined as never))).toBe('⚠ b1 crashed +2');
    expect(clusterText(clusters[1] ?? (undefined as never))).toBe('m5000');
  });

  it('chains: each marker within 8 px of the previous one stays in the cluster', () => {
    const ms = [0, 700, 1400, 2100].map((t) => marker(t));
    expect(clusterMarkers(ms, scale, CLUSTER_GAP_PX)).toHaveLength(1);
    expect(clusterMarkers([marker(0), marker(800)], scale)).toHaveLength(2);
  });

  it('5,000 markers cluster quickly', () => {
    const ms = Array.from({ length: 5000 }, (_, i) => marker(i * 20));
    const started = performance.now();
    const clusters = clusterMarkers(ms, scale);
    expect(performance.now() - started).toBeLessThan(50);
    expect(clusters.reduce((n, c) => n + c.markers.length, 0)).toBe(5000);
  });
});

describe('placeLabels', () => {
  const scale = timeScale(100_000, 1000);

  it('never overlaps, uses the row above second, and keeps danger first', () => {
    const ms = [
      marker(10_000, 'normal', 'normal one'),
      marker(11_000, 'normal', 'normal two'),
      marker(12_000, 'danger', 'b1 crashed'),
      marker(13_000, 'normal', 'normal three'),
    ];
    const placed = placeLabels(clusterMarkers(ms, scale), scale.width);
    expect(placed.find((p) => p.text === '⚠ b1 crashed')?.row).toBe(0);
    expect(placed.length).toBeLessThan(4);
    for (const row of [0, 1]) {
      const spans = placed
        .filter((p) => p.row === row)
        .map((p) => [p.x, p.x + p.text.length * 5.6])
        .sort((a, b) => (a[0] ?? 0) - (b[0] ?? 0));
      for (let i = 1; i < spans.length; i++) {
        expect(spans[i]?.[0]).toBeGreaterThanOrEqual(spans[i - 1]?.[1] ?? 0);
      }
    }
  });

  it('keeps labels inside the axis', () => {
    const placed = placeLabels(
      clusterMarkers([marker(0, 'normal', 'at the very start'), marker(100_000)], scale),
      scale.width,
    );
    for (const p of placed) {
      expect(p.x).toBeGreaterThanOrEqual(0);
      expect(p.x + p.text.length * 5.6).toBeLessThanOrEqual(scale.width + 1e-9);
    }
  });
});
