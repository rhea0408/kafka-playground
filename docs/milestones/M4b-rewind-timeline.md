# Milestone 4b: Rewind, event timeline, scrubber and lag chart

**Goal:** the player can go back in time. A timeline in the bottom panel shows what happened in the run. Dragging along it shows the canvas as it was at that moment. From there the player can watch it happen again, return to the present, or continue from that point with a different choice. A lag chart shows how far each consumer group fell behind.

**Baseline:** `develop` at `9ed8c67`. **Order:** M4b → M5 → M6 (Rhea, 2026-12-27). M6 levels need rewind for "scrub back to watch how it happened" (FR-7.4) and "Try again" (FR-7.14).

**Done when** (architecture §11, M4b):
- Rewinding to any time gives a snapshot and an event list identical to the original run at that time (property test, including broker kills).
- In the "Leader failover" scene, Playwright kills a broker, scrubs back to before the kill, sees the broker running and the old leader, watches the failure again, and returns to the present with nothing changed.
- "Continue from here" starts a new branch from that moment, and the discarded future is gone from the timeline, the event list and the lag chart.
- The timeline shows markers for the important events, and works with the keyboard and a screen reader.
- The lag chart shows lag per group over sim time and never draws unknown lag as 0.
- `pnpm lint && pnpm typecheck && pnpm test:coverage` and Playwright are green in CI. The worker hash still equals the Node hash, also after a branch.

**In scope:** FR-6.3 (Event timeline, Lag chart), the lag part of FR-6.4, B5, B6, B8, architecture §4.7. Host support for FR-7.4 and FR-7.14.

**Out of scope:**
- Auto-pause, banners for failures, "Replay last 5 s" and "Try again" as buttons (M6). M4b builds and tests the operations behind them.
- Saving runs or replay files (M8, NFR-4.5), undo/redo of canvas edits (FR-1.1), comparing two runs (FR-4.9).
- Other metric charts (throughput, latency): v0.2.
- Timeline zoom.

**Process:** one branch per task (`m4b-t<k>`), one PR into `develop`, tasks in order. PRs for **T1 and T2 wait for Rhea's review**: T1 changes the engine's public API, and T2 defines what "going back" means. The others merge on green CI. Log decisions in `docs/milestones/M4b-decisions.md`.

---

## Decisions to confirm before starting

| # | Question | Recommendation |
|---|---|---|
| Q1 | **What does Play do after rewinding?** The M4 sketch says it "continues from there". FR-7.4 says "watch how it happened", which means the original run, with the same kills and config changes. | **Both, as two separate actions.** Play **watches the recorded run** again, commands included. **"Continue from here"** makes that moment the new present and drops everything after it. |
| Q2 | **Can the player edit while looking at the past?** | **No.** The canvas is read-only in the past, with a banner that offers "Back to live" and "Continue from here". Otherwise one stray click could throw away the rest of the run. |
| Q3 | **Can a dropped future be restored?** | **Not in M4b.** "Continue from here" is explicit, and its button says what is dropped ("drops 00:42 of the run"). |
| Q4 | **How is the past rebuilt?** Architecture §4.7 plans serialised engine checkpoints. | **Replay plus view keyframes, no engine checkpoints.** The host keeps a UI snapshot of each sim-second. Dragging shows those at once. When the drag ends, the engine replays the command log to the exact time. See "Why no engine checkpoints". |
| Q5 | **How fast must it be?** (new NFR-2.10) | Dragging shows a new state within **100 ms**. The exact state after releasing is ready within **1.5 s** for a 10-minute run with 3 brokers and 25 msg/s on the reference laptop. Longer runs show progress and can be cancelled. |
| Q6 | **Which events become markers?** | Failures, elections, ISR changes, rebalances, lost records and player actions. Not per-record events, and not internal topics. Full list in T4. |
| Q7 | **What happens to the live run meanwhile?** | It **pauses and stays in memory**. "Back to live" is then instant, with nothing to rebuild. |

**New dependency:** `uplot` for the lag chart. It is in the approved stack (CLAUDE.md, architecture §2) but not installed yet. Nothing else.

### Why no engine checkpoints

Measured on `9ed8c67` in a small cloud machine, engine only, no UI:

| Scene | Replay per sim-minute | 10-minute run |
|---|---|---|
| 1 broker, 5 msg/s | 10–29 ms | 0.2 s |
| 1 broker, 100 msg/s | ≈ 130 ms | 1.3 s |
| 3 brokers, 25 msg/s | ≈ 70 ms | 0.7 s |
| 3 brokers, 105 msg/s | ≈ 330 ms | 3.3 s |
| 3 brokers, 505 msg/s | ≈ 1,600 ms | 16 s |

- Replay time grows linearly, and campaign scenes run at the low end. (The M4 summary estimated about 10 s for a busy 10-minute scene; that only applies at several hundred msg/s.)
- The sketch in the M4 plan asked for checkpoints when a busy 10-minute scene takes more than 1 s. At 105 msg/s it does. Keyframes make dragging instant anyway, so only the wait after releasing is affected.
- Engine state isn't easy to serialise today: random generators are closures, and `committedRecords` is a `WeakSet` that depends on object identity. A hand-written copy of about 15 nested maps would need care with every later engine change.
- Keyframes are cheap: 600 of them took **25 MB**, and each took about 0.1 ms to build.

If T9's measurements miss the target on the laptop, stop and ask. Checkpoints are then the next step.

---

## How it works

```
LIVE ──drag or marker──▶ PAST (read-only) ──Play──▶ watching the recorded run
  ▲                         │        │                       │
  │◀──────"Back to live"────┘        │              reaches the end
  │◀─────────────────────────────────┼───────────────────────┘
  └────"Continue from here"──────────┘   (this moment becomes the live run)
```

The worker's `SimHost` holds up to two engines:
- **Live engine:** the real run. It is paused and untouched while the player looks at the past.
- **View engine:** rebuilt from the same seed and topology by replaying the command log. It exists only in the past. "Continue from here" promotes it to live.

Vocabulary for code and docs: **live**, **past**, **preview** (a keyframe while dragging), **settle** (the exact rebuild), **branch** (continue from here).

---

### T0 · Prep and docs
- Record Q1–Q7 in `M4b-decisions.md` and copy this file to `docs/milestones/M4b-rewind-timeline.md`.
- **ADR 0007: rewind by deterministic replay** (number reserved in architecture §12). View keyframes instead of engine checkpoints, two engines, explicit branching.
- **Architecture:** rewrite §4.7 to match, and set the order in §11 to M4b → M5 → M6. Add NFR-2.10 to the non-functional requirements.
- **CLAUDE.md:** set "Current milestone" to M4b.

### T1 · Engine: a replay that can stop anywhere (Rhea reviews)
- Add `createReplay(options, log)` to `packages/engine/src/engine.ts` and export it:
  ```ts
  interface Replay {
    readonly engine: Engine;            // read it; don't dispatch until the replay is released
    runUntil(t: SimTime): void;         // applies logged commands due at or before t on the way
    step(): boolean;                    // one task or one logged command
    runToCommand(index: number): void;  // the state just before that command is applied
    readonly nextCommand: number;       // index of the next command to apply
    readonly done: boolean;             // every logged command was applied
  }
  ```
- `replayCommandLog` becomes a thin wrapper around it, so there is one replay implementation.
- **What "at time t" means:** every task and every command with time ≤ t has been applied. "Just before the failure" is `runToCommand(i)`, because a kill and other work can share the same millisecond.
- Commands go in at their exact `afterStep`, as today. A mismatch throws, as today.
- **After branching:** `engine.commandLog` holds only the commands applied so far, so it is already the branch's log.
- **Tests:**
  - property (general arbitraries and the broker arbitraries): record snapshots during a random run, then check that a replay to each of those times gives identical snapshots and an identical event hash. A prototype of this matched at all 138 sampled times of the cluster determinism scene;
  - many small `runUntil` calls give the same result as one large call;
  - `runToCommand` before a `KillBroker` shows the broker running;
  - branch: replay to a command, dispatch something else, then replay the branch's own log and get the same hash.
- **Learning checkpoint:** why can we rebuild a whole Kafka cluster from a seed and a short list of commands? What would break that?

### T2 · Host: past, watch and branch (Rhea reviews)
- **New `SimApi` methods:**
  - `preview(t)`: sends the newest keyframe at or before `t`. Used while dragging. Only the latest request counts.
  - `rewindTo(target)`: target is `{ t }` or `{ beforeCommand: index }`. Rebuilds the exact state and enters the past.
  - `backToLive()` and `continueFromHere()`.
- **Existing calls in the past:** `play` / `pause` / `step` / `stepBy` / `setSpeed` act on the view engine through the replay. `dispatch` is refused with a clear reason. Reaching the end of the recorded run returns to live, paused.
- **Long rebuilds must not block the worker:** run the replay in slices of at most 50 ms and yield between them. A new `rewindTo`, `preview` or `backToLive` cancels the one in progress. Report progress so the UI can show it.
- **Going forward in the past** reuses the view engine when the target is ahead of it. Going back rebuilds it.
- **Frames:** every frame gains `mode: 'live' | 'past'` and `liveT`, the time of the live end. Entering the past, previewing, returning and branching each send a **full** frame, which already clears the message dots. A full frame says why it was sent (`reason: 'init' | 'subscribe' | 'preview' | 'past' | 'live' | 'branch'`).
- **Event list in the past:** the replay fills its own ring buffer, so the full frame's `history` holds the last 10,000 events up to that moment.
- **Tests** (fake clock, as in `sim-host.test.ts`):
  - rewind and back to live: the next live frame and the event hash are the same as in a run that never went back;
  - watching from the past to the end gives the live state;
  - branch, then kill a different broker: the worker hash equals the Node hash of the branch's log;
  - a new drag cancels a running rebuild;
  - `dispatch` in the past changes nothing;
  - the "Try again" sequence for M6: `rewindTo({ beforeCommand: kill })`, `continueFromHere()`, `UpdateConfig`, then the same kill again.
- **Learning checkpoint:** after branching, the same seed gives a different future. Which part of the state made that happen?

### T3 · Run recorder: keyframes and lag samples
- A `RunRecorder` in `apps/web/src/sim/`, used by the host for the live run:
  - a **keyframe** (UI snapshot) every 1,000 sim-ms;
  - a **lag sample** every 500 sim-ms: per group `{ t, totalLag, uncommitted }`.
- Record at exact sim times. The host splits its `runUntil` at those boundaries. That doesn't change the outcome, and it makes the samples the same at every speed.
- **Bounded memory** (NFR-2.9): at 600 keyframes, drop every second one and double the interval. Do the same for lag samples at 2,400. The first and the newest are always kept.
- Branching cuts everything after the branch time. `init` and Reset clear it.
- Lag samples go to the UI with the frames. Keyframes stay in the worker, and only the previewed one crosses over (about 220 KB as JSON, roughly 1 ms to clone in the 3-broker scene).
- **Tests:** the same samples at 0.25× and 10×; thinning keeps the ends; a simulated hour stays under the limits; a branch leaves no later samples.

### T4 · Markers
- A pure module `apps/web/src/timeline/markers.ts` turns engine events into markers `{ t, seq, group, severity, label }`:

| Group | Events | Severity |
|---|---|---|
| Broker | `BrokerStopped`, `BrokerFenced`, `BrokerStarted`, `BrokerUnfenced` | crash: danger; others: normal |
| Leader | `LeaderElected` (not `initial`), `PartitionOffline` | offline and a real unclean election: danger. `lastKnownLeader: true` stays normal (FU-D1) |
| ISR | `IsrShrunk`, `IsrExpanded` | normal |
| Data | `RecordsTruncated` with `acked > 0`, `RecordsSkipped`, `DuplicateProcessed`, `ProduceFailed` | truncated and skipped: danger |
| Group | `RebalanceStarted`, `RebalanceCompleted`, `MemberRemoved`, `CoordinatorMoved` | normal |
| Consumer | `ConsumerStopped`, `ConsumerStarted` | crash: danger |
| Your changes | `ComponentAdded` / `Removed`, `ConfigUpdated` | muted |

- **Internal topics are hidden** through the existing `showInternalTopics` setting. A 1-broker restart alone creates about 100 such events.
- **Merge repeats:** events with the same type and subject in the same burst become one marker with a count ("DuplicateProcessed ×29").
- Markers come from **live** frames only. Watching the past must not add them twice. A branch removes markers by `seq`. Keep at most 5,000.
- **Labels** are short and in plain words, e.g. "b1 crashed", "P0 leader b1 → b2", "2 records lost". The tooltip has the `formatEvent` line.
- **Tests:** a table test for every event type (the exhaustive switch makes a new event type a compile error), merging, internal topics, branch.

### T5 · Event timeline (B5)
- Replaces the placeholder in `BottomPanel.tsx`. Sizes from wireframes 02 and 03: axis 740 px wide at y = 90, normal markers 2 × 18, danger markers 4 × 34 with a bold label, playhead 2 × 60, time in mono at the top left. The axis stretches with the panel.
- **Scale:** the whole run fits the axis, from 0 to the live end, with a minimum of 30 s. Ticks at round sim times.
- **Crowding:** markers closer than 8 px become one cluster with a count. Danger decides the cluster's look. Labels that would overlap are left out, danger first in line to stay. The tooltip lists up to 8 events, then "and n more".
- **Playhead** follows sim time while live. In the past, the part after the playhead is drawn lighter, and the live end keeps its own tick.
- Danger is never shown by color alone: size, bold text and a "⚠" in the label.
- **Color:** the wireframe's playhead orange (`#ea7a35`) has no token. Use `--color-primary` for the playhead and scrubber, so that orange stays reserved for danger. Note it in ui-spec.
- Update through a frame listener or a memoised component, so 30 frames per second don't re-render the whole panel.
- **Tests:** scale and clustering as pure functions; component tests for live, past, empty run, and 5,000 markers.

### T6 · Scrubber (B6) and the past in the UI
- **Dragging:** the playhead is a handle, 14 × 50. While dragging, call `preview` at most once per animation frame. On release, call `rewindTo`. Clicking the axis or a marker does the same without a drag. A marker goes to its own event, so the state right after it is shown.
- **While dragging,** the label says "≈ 00:41" because the keyframe can be up to one interval old (1 s, more in long runs). After settling it shows the exact time.
- **Banner** on the canvas (808 × 44, `--color-status`, wireframes 03 and 03b): **"VIEWING THE PAST · 00:41.200 of 01:05.000"**, with "Back to live" and "Continue from here (drops 00:23.800)". While rebuilding: "Rebuilding… 60%".
- **Read-only canvas:** no dragging from the palette, connecting, deleting, kill/stop/restart buttons, property edits or manual produce. Selecting, hovering, the partition log and the minimap still work. Controls are disabled with a tooltip that says why, not hidden. **Reset** and the scene picker stay enabled, and they end the past.
- **The canvas must show the past topology.** `topologyStore` is a separate copy that the engine doesn't update, so a component removed later would be missing:
  - on entering the past, set the live topology aside. Then set the store from the snapshot, which already has every config and connection;
  - keep the last known position of every component in this run, so removed ones come back in their place;
  - restore the saved topology on "Back to live". Keep the past one on "Continue from here".
- **Top bar:** Play, Pause, Step and speed work as usual on the recorded run. The clock shows the viewed time.
- **Keyboard:** the handle is a `role="slider"` with `aria-valuetext` ("41 seconds, after b1 crashed"). ←/→ move 1 s, Shift+←/→ jump to the previous or next marker, Home goes to the start, End returns to live, Esc cancels a drag.
- **Reduced motion:** no easing. The state changes at once.
- **Tests:** component tests for the banner, disabled controls and keyboard. A test that adds a consumer, removes a topic, rewinds to before both, and finds the original canvas with positions.
- **Learning checkpoint:** in the "Leader failover" scene, scrub to 5 s after the kill. The broker is down, but the partition still shows its old leader. Who doesn't know yet, and when do they find out?

### T7 · Lag chart (B8)
- Add `uplot`. One line per group, sim time on x, lag in records on y. The newest time is at the right edge.
- **Unknown lag** (`uncommitted > 0`, F-5): the total is only a lower bound. Draw that stretch dashed and label it "at least n". If no partition has a committed offset, leave a gap. Never draw 0.
- Groups differ by dash pattern and a direct label as well as color. Follow the ui-spec tokens.
- **Danger markers** from T4 appear as thin vertical lines, so "lag grows after the crash" is visible.
- In the past, a vertical line marks the viewed time, and clicking the chart rewinds there.
- Legend on the right (wireframe 05): group, current lag, and one sentence on what lag means.
- Load `uplot` only when the tab opens. Under reduced motion, redraw without scrolling.
- **Tests:** the data mapping (gaps, lower bounds, group added or removed mid-run), and a component test for the empty state "No consumer group yet".
- **Learning checkpoint:** a consumer crashes and its group's lag keeps rising for about 10 s before it falls. What is happening during those 10 s?

### T8 · End to end
- **Playwright** (new `timeline.spec.ts`):
  1. "Leader failover": kill the leader of P0 and wait for the new one. The markers "crashed", "fenced" and "leader" appear in order.
  2. Click before the crash: the broker is running, the old leader has its badge, the banner is visible and Kill is disabled.
  3. Play: the same failure happens again. At the end the banner goes away and the state equals the state before going back.
  4. Rewind again, "Continue from here", kill another broker: only the new failure is on the timeline.
  5. "Crash and duplicates": the lag chart rises after the kill and shows the danger line.
  6. The worker hash equals the Node hash after a branch.
- Use the keyboard for at least one of these tests.
- Existing scenes and e2e tests still pass unchanged.

### T9 · Performance and limits
- Add a perf script next to `cluster.perf.test.ts` that prints replay time for 1, 10 and 60 sim-minutes, keyframe memory, and preview latency.
- **Measure on Rhea's laptop** and put the numbers in the summary, against NFR-2.10.
- Check a simulated hour at 10× for memory growth (NFR-2.9).
- Check that recording adds no visible cost while playing live: compare frame times with and without the recorder in the 3-broker scene.

### T10 · Docs and summary
- `animations.md` (B5, B6, B8 built), `ui-spec.md` (timeline, scrubber, banner, lag chart), architecture §4.4, §4.7 and §5, the engine README (`createReplay`).
- `docs/simplifications.md`: one row. Real Kafka can't be rewound; this is a tool of the simulator. Resetting a consumer group's offsets re-reads old records, but it doesn't bring back an earlier cluster state.
- `M4b-learning-checkpoints.md`, `M4b-summary.md`, and "Current milestone" set to M5.

---

## What M6 will use

| M6 needs | From M4b |
|---|---|
| "Replay last 5 s" (wireframe 03) | `rewindTo({ t: now − 5000 })`, then `play` |
| Scrub back after an auto-pause (FR-7.4) | the timeline as built |
| "Try again" (FR-7.14): back to just before the failure, **with the player's new config** | `rewindTo({ beforeCommand })`, `continueFromHere()`, then send the config changes again |
| Replaying the same failure (same seed + same break) | send the logged break command again on the branch |

"Try again" must resend the config on purpose: rewinding also undoes config changes made after that moment. The T2 test covers this sequence.

## Risks

| Risk | What to do |
|---|---|
| The live run changes while the player looks at the past | The live engine gets no calls in that mode. The first T2 test proves it. |
| Two sources for the canvas (store and snapshot) drift apart | Only one function switches the topology, with the T6 test. Actions are refused by the host too, not only disabled in the UI. |
| Someone adds a frame field and forgets the past | `mode` is required in the frame type, so every consumer has to handle it at compile time. |
| Long Sandbox runs make settling slow | Progress and cancel (T2), measured in T9. |
| Playwright gets flaky on drag timing | Click and use the keyboard for state checks, and drag in one test only. |
