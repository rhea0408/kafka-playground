/**
 * M4b end to end (T8): the event timeline, scrubbing into the past, watching a failure again,
 * branching with "Continue from here", the lag chart, and the worker's event-log hash after a
 * branch. The player's way in every step: toolbar buttons, clicks on the timeline and the
 * keyboard on the scrubber.
 */

import { hashEvents, replayCommandLog, type CommandLogEntry, type EngineEvent } from '@kp/engine';
import { expect, test, type Page } from '@playwright/test';
import type { HostStatus } from '../src/sim/protocol.ts';
import { sceneById } from '../src/stores/default-scene.ts';
import { toTopologyInput } from '../src/stores/topology-store.ts';

interface SimHook {
  readonly seed: number;
  readonly status: () => Promise<HostStatus>;
  readonly commandLog: () => Promise<readonly CommandLogEntry[]>;
  readonly eventLogHash: () => Promise<string>;
  readonly eventHistory: () => Promise<readonly EngineEvent[]>;
}
type HookWindow = { __kp?: { sim?: SimHook } };

test.use({ viewport: { width: 1440, height: 900 } });

const node = (page: Page, id: string) => page.locator(`.react-flow__node[data-id="${id}"]`);

function readSim<K extends Exclude<keyof SimHook, 'seed'>>(
  page: Page,
  method: K,
): Promise<Awaited<ReturnType<SimHook[K]>>> {
  return page.evaluate(async (m) => {
    const sim = (window as unknown as HookWindow).__kp?.sim;
    if (sim === undefined) throw new Error('window.__kp.sim is missing');
    return (await sim[m]()) as never;
  }, method);
}

const status = (page: Page) => readSim(page, 'status');
const simTime = async (page: Page): Promise<number> => (await status(page)).t;

async function open(page: Page, scene: string, waitFor: string): Promise<void> {
  await page.goto(`/?debug&scene=${scene}`);
  await expect(node(page, waitFor)).toBeVisible();
  await expect(page.getByRole('button', { name: 'Play' })).toBeVisible();
}

async function speed10(page: Page): Promise<void> {
  for (const next of ['2×', '5×', '10×']) {
    await page.getByRole('button', { name: /^Speed / }).click();
    await expect(page.getByRole('button', { name: new RegExp(`^Speed ${next}`) })).toBeVisible();
  }
}

async function runPast(page: Page, t: number, timeout = 30_000): Promise<void> {
  await expect.poll(() => simTime(page), { timeout }).toBeGreaterThan(t);
}

async function pause(page: Page): Promise<void> {
  await page.getByRole('button', { name: 'Pause' }).click();
  await expect(page.getByRole('button', { name: 'Play' })).toBeVisible();
}

/** The broker that leads orders-0, from the topic node's leader badge ("L b2"). */
async function leaderOfP0(page: Page): Promise<string> {
  const badge = node(page, 'orders').locator('[data-partition-row="0"] [data-slot="leader"]');
  const text = (await badge.textContent()) ?? '';
  const match = /^L (b\d)$/.exec(text.trim());
  if (match?.[1] === undefined) throw new Error(`no leader in "${text}"`);
  return match[1];
}

function brokerButton(page: Page, broker: string, action: 'Kill' | 'Stop' | 'Restart') {
  const toolbar = page.getByRole('toolbar', { name: `Actions for broker ${broker}` });
  return toolbar.getByRole('button', { name: `${action} broker ${broker}` });
}

/** Every marker's tooltip, in time order (a cluster lists up to 8 events). */
async function markerText(page: Page): Promise<string> {
  const titles = await page.getByTestId('timeline-marker').locator('title').allTextContents();
  return titles.join('\n');
}

/** Clicks the timeline's axis at sim time `t`, below the markers and their labels. */
async function clickTimelineAt(page: Page, t: number): Promise<void> {
  const { liveT } = await status(page);
  const end = Math.max(liveT, 30_000);
  const box = await page.getByTestId('timeline-axis').boundingBox();
  if (box === null) throw new Error('no timeline axis');
  await page.mouse.click(box.x + (t / end) * box.width, box.y + 100);
}

/** Waits until the past at `t` is shown exactly (the rebuild is done). */
async function expectPastAt(page: Page, check: (t: number) => boolean): Promise<void> {
  await expect
    .poll(async () => {
      const s = await status(page);
      return s.mode === 'past' && !s.rebuilding && check(s.t);
    })
    .toBe(true);
  await expect(page.getByTestId('past-banner')).toBeVisible();
  await expect(page.getByTestId('past-banner')).not.toContainText('Rebuilding');
}

/** Hash of the run in Node: the scene's topology, the worker's seed and command log. */
async function nodeHash(page: Page, scene: string, log: readonly CommandLogEntry[], t: number) {
  const seed = await page.evaluate(() => (window as unknown as HookWindow).__kp?.sim?.seed ?? -1);
  const state = sceneById(scene)?.state();
  if (state === undefined) throw new Error('scene');
  const replayed: EngineEvent[] = [];
  replayCommandLog({ seed, topology: toTopologyInput(state) }, log, (e) =>
    replayed.push(e),
  ).runUntil(t);
  return hashEvents(replayed);
}

test('failover: markers in order, the past before the crash, and watching it happen again', async ({
  page,
}) => {
  await open(page, 'failover', 'b3');
  await page.getByRole('tab', { name: 'Event timeline' }).click();
  await speed10(page);
  await page.getByRole('button', { name: 'Play' }).click();
  await runPast(page, 4000);
  const leader = await leaderOfP0(page);
  await node(page, leader).hover();
  await brokerButton(page, leader, 'Kill').click();
  // The controller fences it ~9 s later and elects a new leader for orders-0.
  await expect.poll(() => leaderOfP0(page), { timeout: 30_000 }).not.toBe(leader);
  await runPast(page, (await simTime(page)) + 1000);
  await pause(page);

  // 1. Markers: crashed, then fenced, then the new leader of orders-0, in time order.
  const text = await markerText(page);
  const crashed = text.search(new RegExp(`BrokerStopped\\s+${leader}\\s+crash`));
  const fenced = text.search(new RegExp(`BrokerFenced\\s+${leader}`));
  const elected = text.search(/LeaderElected\s+orders-0/);
  expect(crashed).toBeGreaterThanOrEqual(0);
  expect(fenced).toBeGreaterThan(crashed);
  expect(elected).toBeGreaterThan(crashed);
  await expect(page.getByText(`⚠ ${leader} crashed`)).toBeVisible();

  const before = {
    status: await status(page),
    hash: await readSim(page, 'eventLogHash'),
    leader: await leaderOfP0(page),
    topic: await node(page, 'orders').textContent(),
  };
  const [kill] = await readSim(page, 'commandLog');
  if (kill === undefined) throw new Error('no kill in the command log');

  // 2. Click 2 s before the crash, then step 1 s forward with the keyboard: still before it.
  await clickTimelineAt(page, kill.t - 2000);
  await expectPastAt(page, (t) => t < kill.t - 1000);
  const clickedAt = await simTime(page);
  const slider = page.getByRole('slider', { name: 'Viewed time' });
  await slider.focus();
  await page.keyboard.press('ArrowRight');
  await expectPastAt(page, (t) => t === clickedAt + 1000);
  await expect(slider).toHaveAttribute('aria-valuetext', /seconds/);
  await expect(page.getByTestId('past-banner')).toContainText('VIEWING THE PAST');

  // The broker is running, the old leader has its badge, and Kill is disabled (not hidden).
  await expect(node(page, leader)).toContainText('Running');
  expect(await leaderOfP0(page)).toBe(leader);
  await node(page, leader).hover();
  await expect(brokerButton(page, leader, 'Kill')).toHaveAttribute('aria-disabled', 'true');
  // Playwright treats aria-disabled as disabled too: force the click, nothing may happen.
  await brokerButton(page, leader, 'Kill').click({ force: true });
  expect(await readSim(page, 'commandLog')).toHaveLength(1);

  // 3. Play: the recorded kill happens again; at the live end the banner goes and the state is
  // the one before going back.
  await page.getByRole('button', { name: 'Play' }).click();
  await expect.poll(async () => (await status(page)).mode, { timeout: 30_000 }).toBe('live');
  await expect(page.getByTestId('past-banner')).toHaveCount(0);
  const after = await status(page);
  expect(after.t).toBe(before.status.liveT);
  expect(after.playing).toBe(false);
  expect(await readSim(page, 'eventLogHash')).toBe(before.hash);
  expect(await leaderOfP0(page)).toBe(before.leader);
  expect(await node(page, 'orders').textContent()).toBe(before.topic);
});

test('branch: continue before the crash, kill another broker, and the worker hash equals Node', async ({
  page,
}) => {
  await open(page, 'failover', 'b3');
  await page.getByRole('tab', { name: 'Event timeline' }).click();
  await speed10(page);
  await page.getByRole('button', { name: 'Play' }).click();
  await runPast(page, 4000);
  const first = await leaderOfP0(page);
  await node(page, first).hover();
  await brokerButton(page, first, 'Kill').click();
  await expect.poll(() => leaderOfP0(page), { timeout: 30_000 }).not.toBe(first);
  await pause(page);
  const [kill] = await readSim(page, 'commandLog');
  if (kill === undefined) throw new Error('no kill in the command log');

  // 4. Back to 1 s before the kill, then make it the live run: the kill is dropped.
  await clickTimelineAt(page, kill.t - 1000);
  await expectPastAt(page, (t) => t < kill.t);
  await page.getByRole('button', { name: /^Continue from here/ }).click();
  await expect(page.getByTestId('past-banner')).toHaveCount(0);
  expect((await status(page)).mode).toBe('live');
  expect(await readSim(page, 'commandLog')).toEqual([]);
  await expect(node(page, first)).toContainText('Running');

  // Kill another broker on the branch.
  const other = ['b1', 'b2', 'b3'].find((b) => b !== first) ?? 'b1';
  await node(page, other).hover();
  await brokerButton(page, other, 'Kill').click();
  await page.getByRole('button', { name: 'Play' }).click();
  await runPast(page, (await simTime(page)) + 12_000);
  await pause(page);

  // Only the new failure is on the timeline.
  const text = await markerText(page);
  expect(text).toMatch(new RegExp(`BrokerStopped\\s+${other}\\s+crash`));
  expect(text).not.toMatch(new RegExp(`BrokerStopped\\s+${first}\\s+crash`));
  await expect(page.getByText(`⚠ ${first} crashed`)).toHaveCount(0);

  // 6. The worker's hash after the branch equals a Node replay of the branch's command log.
  const log = await readSim(page, 'commandLog');
  expect(log.map((e) => e.command)).toEqual([{ type: 'KillBroker', id: other }]);
  const { t } = await status(page);
  expect(await readSim(page, 'eventLogHash')).toBe(await nodeHash(page, 'failover', log, t));
});

test('crash and duplicates: the lag chart rises after the kill and shows the danger line', async ({
  page,
}) => {
  await open(page, 'crash', 'orders');
  await page.getByRole('tab', { name: 'Lag chart' }).click();
  await speed10(page);
  await page.getByRole('button', { name: 'Play' }).click();
  // After the first auto-commits (every 5 s), so the group's lag is known.
  await runPast(page, 15_000);
  await pause(page);
  const legend = page.getByTestId('lag-legend-row').first();
  const lagNow = async (): Promise<number> => {
    const match = /(\d+)$/.exec(((await legend.textContent()) ?? '').trim());
    if (match?.[1] === undefined) throw new Error('no known lag in the legend');
    return Number(match[1]);
  };
  await expect(legend).toHaveText(/\d+$/);
  const atKill = await lagNow();

  // 5. Kill c1 while paused, then watch at 1× for 8 s (before the 10 s session timeout).
  await page.locator('.react-flow__node [data-consumer-row="c1"]').hover();
  await page.getByRole('button', { name: 'Kill consumer c1' }).click();
  const killedAt = await simTime(page);
  for (let i = 0; i < 3; i++)
    await page.getByRole('button', { name: /^Speed / }).click({ modifiers: ['Shift'] });
  await expect(page.getByRole('button', { name: /^Speed 1×/ })).toBeVisible();
  await page.getByRole('button', { name: 'Play' }).click();
  await expect
    .poll(() => simTime(page), { timeout: 20_000, intervals: [50] })
    .toBeGreaterThan(killedAt + 8000);
  await pause(page);

  // Nobody reads c1's partitions and nobody commits them: the lag climbs.
  expect(await lagNow()).toBeGreaterThan(atKill);
  const plot = page.getByTestId('lag-plot');
  await expect(plot).toHaveAttribute('data-danger-count', /^[1-9]/);
  await expect(plot).toHaveAttribute('aria-label', /Consumer lag over time/);
});
