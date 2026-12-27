# M4b decisions log

M4b (`M4b-rewind-timeline.md`, tasks T0–T10) adds rewind, the event timeline, the scrubber and the lag chart. Rhea confirmed the plan's decisions Q1–Q7 on 2026-12-27 before work started. Every later decision goes here, with the alternatives and the reason.

## Review these first

| # | Decision | Why it matters |
|---|---|---|
| [P1](#process) | **Every M4b task PR merges into `develop` after green CI, including T1 and T2**, which the plan said should wait for review. Those two get an independent review by a subagent before merging. | Rhea asked on 2026-12-27 to "merge every task into develop", and chose this over the plan's review gate. Review T1 and T2 first afterwards. |
| [Q4](#plan-decisions-q1q7-confirmed-2026-12-27) | **Rewind replays the command log and keeps UI keyframes; there are no engine checkpoints.** | Departs from architecture §4.7 as first written. ADR 0007. |
| [Q1](#plan-decisions-q1q7-confirmed-2026-12-27) | **Play in the past watches the recorded run** (commands included); "Continue from here" is a separate action that drops the future. | Defines what "going back" means for M6's "Replay last 5 s" and "Try again". |

## Process

| # | Decision | Why |
|---|---|---|
| P1 | One branch per task (`m4b-t<k>`), one PR into `develop`, tasks in order. Every PR merges after green CI. T1 (engine API) and T2 (host semantics) first get an independent subagent review, whose findings are fixed or answered before the merge. | Rhea, 2026-12-27: "After every task, merge it into develop", and chose "merge all on green CI" over "T1/T2 wait for me". Same pattern as M4 R1. |
| P2 | `uplot` is approved for T7 (lag chart), loaded lazily when the tab opens. No other new dependency. | Rhea, 2026-12-27. It is in the approved stack but was not installed. |
| P3 | `docs/milestones/M5-fidelity-harness.md` stays out of the M4b PRs. | Rhea, 2026-12-27. |

## Plan decisions Q1–Q7 (confirmed 2026-12-27)

| # | Question | Decision |
|---|---|---|
| Q1 | What does Play do after rewinding? | **Both, as two actions.** Play **watches the recorded run** again, with the same kills and config changes. **"Continue from here"** makes the viewed moment the new present and drops everything after it. Reaching the end of the recorded run returns to live, paused. |
| Q2 | Can the player edit while looking at the past? | **No.** The canvas is read-only in the past, with a banner that offers "Back to live" and "Continue from here". The host refuses `dispatch` too, not only the UI. |
| Q3 | Can a dropped future be restored? | **Not in M4b.** The "Continue from here" button says how much it drops ("drops 00:42 of the run"). |
| Q4 | How is the past rebuilt? | **Replay plus view keyframes, no engine checkpoints.** The host keeps a UI snapshot of each sim-second for previews while dragging. When the drag ends, a second engine replays the command log to the exact time. See ADR 0007 and the plan's "Why no engine checkpoints". If T9 misses NFR-2.10 on Rhea's laptop, stop and ask; checkpoints are then the next step. |
| Q5 | How fast must it be? | New **NFR-2.10**: a preview within 100 ms while dragging; the exact state within 1.5 s after release for a 10-minute run with 3 brokers and 25 msg/s on the reference laptop. Longer runs show progress and can be cancelled. |
| Q6 | Which events become markers? | Failures, elections, ISR changes, rebalances, lost records and player actions. Not per-record events, and not internal topics. The full list is in T4. |
| Q7 | What happens to the live run meanwhile? | It **pauses and stays in memory**, so "Back to live" is instant. |

## T1 · Engine replay

| # | Decision | Alternatives | Why |
|---|---|---|---|
| T1-1 | `createReplay` copies the log it is given. A dispatch on `replay.engine` "releases" the replay: every later replay call throws `replay released`. A replayed command that is rejected or changes nothing throws `replay diverged`. | Keep the log by reference (a live engine's log would grow under the replay). Let a released replay go on silently. | Found by the independent review of PR #62 (P1). Branching is "dispatch on the replay's engine", so the release has to be explicit. |
| T1-2 | The replay property also records bursts of single `step()` calls (the host's Step button), so commands land between two tasks of one millisecond, and compares them with `replay.step()` by task count and command index. | Only `runUntil` and `dispatch` (the first version). | Review of PR #62: the Step button is the one way the host leaves same-millisecond work queued when a command arrives. |

## T2 · Host: past, watch and branch

| # | Decision | Alternatives | Why |
|---|---|---|---|
| T2-1 | **`preview(t)` moves to T3.** T2 builds `rewindTo`, `backToLive`, `continueFromHere` and the past modes of `play` / `step` / `stepBy`. The `'preview'` frame reason is already in the type. | A stub `preview` in T2 that rebuilds (slow) or sends nothing. | A preview shows a keyframe, and keyframes come from T3's run recorder. |
| T2-2 | **Rebuild progress rides on frames:** every frame has `rebuild: { progress } \| null`. A rebuild sends an empty diff frame with its progress after each slice, so a rebuild that fits in one slice (50 ms) sends none and the UI doesn't flash "Rebuilding…". | A separate progress callback, or a third frame kind (every consumer would need a new case). | One channel, and `applyFrame` needs no change. |
| T2-3 | **During a rebuild** `dispatch` and `stepBy` are refused, `play` and `step` do nothing, and `rewindTo` / `backToLive` / `reset` / `init` cancel it (the cancelled `rewindTo` resolves `{ ok: false }`). `rewindTo` pauses the live run first and delivers its pending events (Q7). | Queue the calls until the rebuild ends. | A rebuild replays a copy of the command log; a live dispatch meanwhile would make the past wrong. |
| T2-4 | **The live end:** `rewindTo({ t })` at or after the live time goes back to live. Watching (`play`, `stepBy`) returns to live, paused, when it would reach the live time; `step` does so once the view has applied every command and as many tasks as the live engine. | Stop just before the live end and stay in the past. | Q1: "Reaching the end of the recorded run returns to live, paused." At that point the two engines are in the same state, so showing the live one is exact. |
| T2-5 | **A cancelled forward rebuild** may leave the reused view engine ahead of what is shown. The next `rewindTo` checks the engine's real position (`canReach`) and rebuilds from the start if it is past the target. | Copy the view before moving it forward (no cheap copy exists, ADR 0007). | Correct in every case; the only cost is an occasional rebuild from the start. |
| T2-6 | **Branching keeps the view's event history** as the new live history, and the next live events continue its `seq` numbers. `continueFromHere` sends a full frame with `reason: 'branch'` and stays paused. | Clear the history on a branch. | The event list should still show what led up to this moment. |
| T2-7 | **Fixes from the independent review of PR #63 (P1):** while a rebuild runs, frames carry no state (a reused view engine is half-moved): `setSpeed` sends a progress frame and a new subscriber gets the snapshot shown when the rebuild started. Pending events of a watched past are delivered before a rebuild starts, never on a progress frame. A replay that throws ends the rebuild, shows the live run and rejects `rewindTo`. `step`, `stepBy`, `backToLive` and `continueFromHere` first stop a watch, which may reach the live end, and then act on what is left. | Leave them (the final full frame repairs the view). | Each one either showed a wrong moment or left the host stuck; the review had probes for all of them, now tests. |

## T3 · Run recorder

| # | Decision | Alternatives | Why |
|---|---|---|---|
| T3-1 | **Samples sit at multiples of their interval** (keyframes 1,000 ms, lag 500 ms), taken after `runUntil(boundary)`, so a sample is the state "at time t" as `replay.runUntil(t)` defines it. A boundary the engine reached mid-instant (after a single Step) is still ahead; one that a single Step jumped over is skipped, not recorded late. | Record at the actual time after the step (not a multiple: previews and the chart would mix two grids). | Exact and the same at every speed; Step only crosses a boundary when the run is idle. |
| T3-2 | **A keyframe may miss a command dispatched later in its own millisecond** (recorded at 4,000 ms, then a kill at 4,000 ms). The preview is approximate anyway ("≈"), and `rewindTo` on release shows the exact state, kill included. | Re-record the keyframe after each dispatch at a boundary time. | Rare and harmless; keeps the recorder out of `dispatch`. |
| T3-3 | **`preview(t)` is read-only and waits for `rewindTo`:** `dispatch` refused, `play` / `step` do nothing, `stepBy` and `continueFromHere` refused, `setSpeed` acknowledged with an empty frame. Its event list is the live history up to the keyframe's time. A preview at or after the live end goes back to live. A preview cancels a running rebuild and keeps the view engine (for reuse by the next `rewindTo`). | Let Play start from the keyframe (there is no engine at that moment). | The UI calls `rewindTo` when the drag ends (T6); until then nothing exact is available. |
| T3-4 | **A branch drops the recorder's samples after branch time − 1**, so a sample at exactly the branch time goes too, and is recorded again when the branch runs through it (the branch may apply other commands in that millisecond). | Truncate after the branch time. | After `rewindTo({ beforeCommand })` the sample at that time includes the dropped command. |
| T3-5 | **Lag samples ride on frames** (`lag`: new since the last frame; full frames: `lagHistory`, the whole series). The store keeps its own copy and thins it with the same rule at `MAX_LAG_SAMPLES`, so it stays bounded without the host resending the series. | Resend the series when the recorder thins. | One rule, no extra traffic; the chart only needs a bounded, ordered series. |

## T4 · Markers

| # | Decision | Alternatives | Why |
|---|---|---|---|
| T4-1 | **Internal-topic markers are kept, tagged `internal`, and filtered when drawn** (`visibleMarkers`, the `showInternalTopics` setting). | Drop them when the event arrives (the plan's wording). | Turning the setting on later would otherwise show nothing for the run so far. |
| T4-2 | **Beyond the T4 table:** `Connected` / `Disconnected` are "your changes" markers (muted) too, as player actions (Q6). `ConsumerStopped` with `reason: 'error'` (the application died on an error) is danger like a crash; `close` is normal. `RecordsTruncated` with `acked = 0` makes no marker (nothing acknowledged was lost). A `RebalanceCompleted` with no members reads "g empty". | Follow the table literally. | Every event type has a row in the exhaustive switch; these were the open cases. |
| T4-3 | **Merging:** same key (event type plus subject: broker, topic-partition, topic for truncation, group + consumer for duplicates and skips, producer, group, component, connection) and at most 1,000 ms (`MERGE_WINDOW_MS`) after the previous merged event. A merged marker keeps the first 8 events for its tooltip and the seq of every event, so a branch can take back exactly the ones after it. | A fixed burst grid; per-type windows. | Simple and matches "same type and subject in the same burst". |
| T4-4 | **`markerStore`** is fed by every frame after `applySimFrame`: live diff frames add, `init` clears, `branch` truncates after the last history event's seq, `subscribe` (live) rebuilds from the history it carries (the last 10,000 events: markers older than that are lost after a page-side resubscribe), past and preview frames change nothing. Merged markers change in place; the store publishes a `version`. | Recompute markers from the whole event list on every frame. | O(new events) per frame; the event list is capped anyway. |

## T5 · Event timeline

| # | Decision | Alternatives | Why |
|---|---|---|---|
| T5-1 | **SVG, one component that alone reads the sim time** (`EventTimeline`), with memoised scale, clusters and labels. The panel around it doesn't re-render per frame. | Canvas2D (like the message dots). | ≤ ~100 clusters on a 740 px axis; SVG keeps `<title>` tooltips and text accessible. |
| T5-2 | **Layout in content coordinates** (the 36 px tab bar not counted): axis at y = 54, labels below at 80 (danger 98, bold, "⚠") and above at 38, tick labels at the bottom in 9 px mono. The "t = …" label stays top left, and the above-the-axis row is placed under it (found in a screenshot: at the wireframe's height they overlapped). | The wireframe's exact y values. | Readable at 164 px of content. |
| T5-3 | **Labels:** danger first, then the newest; each goes below the axis, else above, else is left out (no overlap, estimated 5.6 px per character). A cluster's label names its lead marker (the first danger one) plus "+n". Muted "your changes" markers are 2 × 12 and grey. Clusters with several markers get a dot above. | Truncated labels. | The plan's "labels that would overlap are left out, danger first in line to stay". |
| T5-4 | **Playhead and scrubber use `--color-primary`**, noted in ui-spec. In the past a light veil covers the future and the live end keeps a tick with "live mm:ss.mmm". | The wireframe's orange `#ea7a35`. | The plan: orange stays reserved for danger. |

## T6 · Scrubber and the past in the UI

| # | Decision | Alternatives | Why |
|---|---|---|---|
| T6-1 | **One module switches the canvas** (`timeline/past-topology.ts`, fed every frame after `applySimFrame`). Entering the past sets the live `topologyStore` aside and builds it from the snapshot's configs and connections; it follows the snapshot while watching; a `live` frame restores the saved canvas; `branch` keeps the past one; `init` restores and starts a new run. Internal topics (`__consumer_offsets`) are left out. Positions: the last known one of every component in the run (watched through a store subscription, so a drag while paused counts), plus consumer groups' own node positions. | Let the canvas read the snapshot directly in the past. | The store stays the only source of nodes; a group node jumping across the canvas (found in a screenshot) showed the group positions were needed. |
| T6-2 | **Reset in the past starts from the live canvas**; the scene picker restores it first and then loads the scene. Both stay enabled and end the past. | Reset from the past canvas. | "The canvas as it is now" (M2 T5) means the run the player built, not a moment they are looking at. |
| T6-3 | **Read-only controls:** buttons get `aria-disabled` and the reason as their title (still focusable, so the tooltip can be read); the properties form sits in one `<fieldset disabled>` with a visible note (Delete also gets its own `disabled`); node dragging is off too, since a moved position would be lost on "Back to live". Selecting, hovering, the minimap and the partition log work. | `disabled` buttons (no tooltip on hover in some browsers, not focusable). | The plan: "disabled with a tooltip that says why, not hidden". |
| T6-4 | **Scrubber:** drag only from the 14 × 50 handle; clicking the axis or a marker rewinds (a cluster goes to its lead marker). A requested moment shows on the handle at once and is the base for the next key press while it rebuilds. Esc after a preview goes back to where the run was shown (live → `backToLive`, past → `rewindTo` that time). Shift+← with no earlier marker goes to 0; Shift+→ with no later one goes live. | Drag from anywhere on the axis. | Matches the plan; a held arrow key doesn't fight the rebuild. |
| T6-5 | **`previewing` in simStore** (true from a `preview` full frame to the next full frame): the banner and timeline say "≈ mm:ss", and Continue is disabled with the host's reason. The host's refusal texts moved to `protocol.ts`, so the UI can recognise a cancelled `rewindTo` (no toast) without importing the host. | Compare reason strings in the UI. | One definition, and the main bundle stays free of the host. |
| T6-6 | **Banner** in a React Flow panel 16 px from the top left; while it is shown, the controller chip moves below it (808 px of banner leave no room in the 840 px canvas). Nothing animates on a rewind, so reduced motion needs no change. | Overlay the chip. | Both stay readable. |

## T7 · Lag chart

| # | Decision | Alternatives | Why |
|---|---|---|---|
| T7-1 | **x range:** the whole run while it is under 2 minutes (at least 30 s, like the timeline), then the last 2 minutes, ending at the live time and scrolling with sim time each frame (B8). Under reduced motion the end moves only when a new sample arrives. In the past the range ends at the live end, or moves to the viewed moment if that is older. | Always the whole run (no scrolling). | B8 says the chart scrolls; 2 minutes keeps a 500 ms sample about 2.5 px wide. |
| T7-2 | **Unknown lag is dotted** (1 × 4 px), the same for every group, and labelled "at least n"; the groups themselves differ by solid, dashed, dash-dot and long-dash lines. A known point next to a lower-bound stretch is repeated in the dotted series so the two join. No committed offset at all, or a group missing from a sample (not created yet or removed): a gap. | Dashed, as the plan says. | Dashes already tell groups apart; dotted reads as "less sure" and stays distinct. |
| T7-3 | **Colors:** groups alternate `--color-status` and `--color-primary` (the dash pattern and the direct label are the real cues); failure lines use `--color-danger` with a "⚠" on top; the viewed time is a 2 px primary line. Canvas strokes can't use `var()`, so the tokens are read with `getComputedStyle` when the chart is created, as the message overlay does. | More hues. | ui-spec has no other series colors; never color alone. |
| T7-4 | **uPlot setup:** one chart per set of groups (recreated when a group appears; uPlot's series are fixed); new samples go through `setData`. Lines, danger lines, the viewed line and direct labels ("group · n", "group · at least n", right-aligned at the newest point, nudged apart) are drawn on uPlot's canvas in a draw hook. `React.lazy` in the bottom panel: uPlot and its CSS are a separate chunk (58 kB, 25 kB gzipped) loaded when the tab opens. | A wrapper library; drawing on a second canvas. | No other dependency; one canvas keeps the overlay aligned. |
| T7-5 | **Clicking the chart rewinds** (live or past; at or after the live end goes back to live). A vertical hover line shows where a click goes. The canvas isn't focusable: the timeline slider is the keyboard way, and the legend and the chart's `aria-label` carry the current values as text. | A focusable chart with its own keys. | One keyboard path for time (T6). |

## T9 · Performance and limits

Measured on Rhea's laptop (i7-13850HX, 15 GB, WSL2, Node 22), in Node rather than the browser worker: same V8, and every frame goes through `structuredClone` as `postMessage` does. Reference run: three brokers, RF 3, 25 msg/s, a broker kill and restart.

| What | Result | Target |
|---|---|---|
| Engine replay (`createReplay`), 1 / 10 / 60 sim-minutes | 90 ms / 804 ms / 5.0 s (≈ 85 ms per sim-minute) | — |
| Preview while dragging, after 10 sim-minutes (20 random times) | median 4.1 ms, max 18 ms | 100 ms (NFR-2.10) |
| Rebuild after a 10-minute run: to 9:30 / 5:00 / 0:30; 5:00 → 6:00 (reused view) | 892 / 464 / 47 ms; 111 ms | 1.5 s (NFR-2.10) |
| Live frame at 10× (333 sim-ms), without / with the recorder | median 0.8 / 0.9 ms, p95 1.6 / 1.6 ms | no visible cost |
| Keyframes: 10 / 60 sim-minutes | 302 / 452 kept (≤ 600), 13 / 20 MB as JSON, ≈ 44 kB each | bounded |
| Heap over a simulated hour at 10×, host + engine | +18.5 MB at 10 min → +47 MB at 60 min | NFR-2.9 |
| The engine alone over the same hour | +4.5 MB per 10 min, linear (+27 MB) | — |

| # | Decision | Alternatives | Why |
|---|---|---|---|
| T9-1 | **NFR-2.10 is met** with room to spare. Rebuild time is almost exactly replay time (≈ 85 ms per sim-minute) plus slicing; a 10-minute run settles in under 0.9 s at worst. | — | — |
| T9-2 | **NFR-2.9: what M4b adds is bounded** (keyframes ≤ 600 at ≈ 44 kB, lag samples ≤ 2,400, event history 10,000). The remaining linear growth is the engine's partition logs, which keep every record because retention isn't modelled until v0.4 (`docs/simplifications.md`, "Retention"): about 27 MB per simulated hour at 25 msg/s. Not an M4b regression; flagged in the summary. | Cap the logs now. | Retention is a planned v0.4 feature; capping logs without it would invent Kafka behaviour. |
| T9-3 | **Measurement scripts skip themselves** unless `KP_PERF=1` (web) or `KP_PERF_LONG=1` (60 sim-minutes, the hour), so CI stays fast; the always-on engine part (1 and 10 sim-minutes) is a loose regression guard. Commands are in CLAUDE.md. | Run everything in CI. | Tens of seconds per run, and shared CI runners make timings noisy. |
