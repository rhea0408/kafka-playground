# ADR 0007: Rewind by deterministic replay

- **Status:** Accepted
- **Date:** 2026-12-27
- **Milestone:** M4b (see `docs/milestones/M4b-rewind-timeline.md` Q1–Q7 and `docs/milestones/M4b-decisions.md`)

## Context

The player must be able to go back in time: drag along a timeline to see the canvas as it was, watch a failure happen again, and continue from an earlier moment with a different choice (FR-6.3, FR-7.4, FR-7.14). Architecture §4.7 planned this as "replay the command log from the nearest serialised engine checkpoint".

Real Kafka has nothing like this. It is a tool of the simulator, and it works only because the engine is deterministic: the same seed, topology and command log give a byte-identical event log (CLAUDE.md engine rule 2, NFR-4.1).

Measurements on `9ed8c67` (engine only, small cloud machine) put replay at roughly 70 ms per sim-minute for 3 brokers at 25 msg/s, so 0.7 s for a 10-minute run, growing linearly with load (3.3 s at 105 msg/s, 16 s at 505 msg/s). Engine state is hard to serialise today: the seeded random generators are closures, and `committedRecords` is a `WeakSet` that depends on object identity. A hand-written deep copy of about 15 nested maps would have to change with every later engine change.

## Decision

1. **Rebuild the past by replaying the command log from the start.** No engine checkpoints. The engine gains `createReplay(options, log)`, a replay that can stop at any sim time or just before any logged command; `replayCommandLog` becomes a wrapper around it.
2. **View keyframes for dragging.** While the run is live, the worker records a UI snapshot every 1,000 sim-ms (thinned to stay bounded, NFR-2.9). Dragging shows the newest keyframe at or before the cursor at once ("preview"). Releasing rebuilds the exact state ("settle").
3. **Two engines in the worker host.** The **live** engine is the real run; it is paused and untouched while the player looks at the past. The **view** engine is rebuilt by replay and exists only in the past. Play in the past watches the recorded run, commands included. "Back to live" drops the view engine. "Continue from here" promotes it to live and drops the rest of the recorded run.
4. **Branching is explicit.** The canvas is read-only in the past, and only "Continue from here" (whose button says how much it drops) changes the run. A dropped future cannot be restored in M4b.
5. **Long rebuilds don't block the worker.** The replay runs in slices of at most 50 ms, reports progress, and is cancelled by a newer request.

## Consequences

- Rewinding is exactly right by construction: the view engine is the same code on the same inputs, so its snapshots and events at time *t* equal the original run's. A property test checks this, including broker kills.
- No serialisation code to keep in step with the engine. Every later engine feature can be rewound for free, as long as determinism holds.
- Settling costs time linear in the run's length and load. Campaign scenes are well within NFR-2.10 (1.5 s for a 10-minute, 3-broker, 25 msg/s run). Busy Sandbox runs show progress and can be cancelled. If the measurements in M4b-T9 miss the target, engine checkpoints become the next step, and this ADR is revised.
- Keyframes cost memory (about 25 MB for 600 in the 3-broker scene), bounded by thinning.
- After a branch, the engine's command log holds only the commands applied so far, so it is already the branch's log, and the worker hash still equals the Node replay of that log.
- "Try again" (M6) must resend the player's config changes after branching on purpose, because rewinding also undoes config changes made after that moment.
