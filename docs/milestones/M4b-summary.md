# M4b summary: Rewind, event timeline, scrubber and lag chart

M4b (`M4b-rewind-timeline.md`, T0–T10) was built from 2026-12-27. Every task was **merged into `develop` after green CI** (PRs #61–#70, and #71 for this summary). On Rhea's choice, T1 and T2 merged on green CI after an independent subagent review instead of waiting for her review; the review's fixes are in T1 and T2-7. **Review these first: #62 (`createReplay`), #63 (the host's past, watch and branch) and #67 (the past canvas and read-only UI).** Every decision is in `M4b-decisions.md` (P1–P3, Q1–Q7, T1-x … T9-x). The learning checkpoints are in `M4b-learning-checkpoints.md` (T1, T2, T6, T7). Tests: 935 unit and property tests (39 schema, 420 engine, 476 web; perf scripts are skipped unless asked for) and 38 Playwright tests (3 new in `timeline.spec.ts`).

## 1. Built
- **`@kp/engine`:** `createReplay(options, log)`, a replay that stops anywhere (`runUntil(t)`, `step()`, `runToCommand(i)`, `nextCommand`, `done`). It throws "replay diverged" instead of showing a wrong past. `replayCommandLog` wraps it. A property test compares replay against the live run at times, commands and steps (1,000 cases nightly).
- **Worker host** (`apps/web/src/sim/sim-host.ts`): a live engine and a view engine. `rewindTo({ t } | { beforeCommand })`, `preview(t)`, `backToLive()` and `continueFromHere()`. Rebuilds run in slices of at most 50 ms, with progress and cancel. In the past, `dispatch` is refused and play, step and stepBy watch the recorded run. `RunRecorder` keeps a keyframe every 1 s and a lag sample every 500 ms, bounded at 600 and 2,400. Frames carry `mode`, `liveT`, `rebuild` and `lag`; full frames also carry `reason` and `lagHistory`.
- **UI** (`apps/web/src/timeline/`):
  - markers and `markerStore`;
  - `EventTimeline` (SVG, clusters, two label rows);
  - the scrubber (a `role="slider"` handle; drag, click and keys);
  - `PastBanner`;
  - the read-only past (`useReadOnly`, `editButtonProps`, a disabled properties fieldset);
  - `past-topology` (the canvas of the viewed moment);
  - `LagChart` (uPlot, loaded with its tab).
- **simStore** gained `mode`, `liveT`, `rebuild`, `lag` and `previewing`.
- **Commands:** the perf scripts. `KP_PERF=1 pnpm --filter @kp/web exec vitest run scripts/rewind.perf.test.ts` (`KP_PERF_LONG=1` adds the simulated hour), and the engine's `scripts/replay.perf.test.ts`; both are listed in CLAUDE.md.
- **Docs:** ADR 0007, NFR-2.10, architecture §4.4, §4.7 and §5, ui-spec (playhead color, past banner, bottom panel contents), animations B5, B6 and B8.

## 2. Deviations
- T1 and T2 merged after a subagent review rather than Rhea's review (her choice, P1).
- `preview` arrived in T3 rather than T2, because it needs keyframes (T2-1).
- The unknown-lag stretch is **dotted**, not dashed, because dashes tell groups apart (T7-2).
- The lag chart shows the whole run up to 2 minutes, then a scrolling 2-minute window (T7-1).
- In the past, dragging nodes is off too (T6-3). Reset in the past starts from the live canvas (T6-2).
- Internal-topic markers are kept and filtered when drawn, so turning the setting on later shows them (T4-1).

## 3. Simplifications added
- **Rewind (M4b):** real Kafka can't rewind a cluster. Resetting a group's offsets re-reads records, but it doesn't bring back an earlier cluster state. Rewind is a simulator tool, built on determinism.

## 4. Open issues / tech debt
- **NFR-2.9, needs Rhea's confirmation:** everything M4b adds is bounded: keyframes (≈ 44 kB each, at most 600), lag samples and the event history. The engine's logs still grow by about 27 MB per simulated hour at 25 msg/s, because retention arrives only in v0.4 (`simplifications.md`). I read NFR-2.9 ("bounded event history, ring buffers") as met by M4b. The alternative is to bring retention forward.
- **Perf numbers come from Node** (same V8, frames cloned as `postMessage` does), not the browser worker. A Chromium spot check is worth doing if the reference laptop differs from Rhea's.
- **Moving a consumer-group node isn't saved.** `moveNode` accepts only component ids, so the node snaps back to the scene's position on the next topology change. This predates M4b (M3) and was found while building T6.
- **One unexplained failure:** one engine test failed in one of 7 full `pnpm test` runs at T10 and did not reproduce in the next 6. Watch CI and nightly.
- **Lost markers:** markers older than the 10,000-event history are lost when a page subscribes again (T4-4).
- The lag chart's canvas isn't focusable. The timeline slider is the keyboard way to move in time (T7-5).

## 5. Fidelity status
The harness starts in M5. The rewind itself is checked by the replay property test and by the e2e test where the worker hash after a branch equals a Node replay.

## 6. Numbers (Rhea's laptop: i7-13850HX, WSL2, Node 22; NFR-2.10)
- **Preview:** median 4.1 ms, max 18 ms (target 100 ms).
- **Settle after a 10-minute run:** worst 892 ms (target 1.5 s).
- **Replay:** 1 / 10 / 60 sim-minutes take 90 ms / 804 ms / 5.0 s.
- **Recorder cost per live frame at 10×:** 0.8 → 0.9 ms (median).

Engine checkpoints aren't needed (ADR 0007 stands).

## 7. Questions / suggestions for M5
- Confirm the NFR-2.9 reading above, or plan retention earlier.
- For M6 "Try again": use `rewindTo({ beforeCommand })`, then `continueFromHere()`, then send the player's config changes again (plan, "What M6 will use").
- Fix the group-node position bug (small; UI only).
- `docs/milestones/M5-fidelity-harness.md` is still untracked, as Rhea asked. Commit it when the M5 plan is final.
