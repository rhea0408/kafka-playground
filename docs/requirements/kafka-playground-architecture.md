# Kafka Playground: Architecture (v0.2 draft, MVP focus)

Companion to the functional requirements v0.5, non-functional requirements v0.1, Real Kafka Lab and roadmap v0.3. UI layout, colors and animations: `docs/ui/ui-spec.md`, `docs/ui/animations.md`, `docs/ui/wireframes/`.

**Changes in v0.2:** UI tree updated from the wireframe review (right panel failure tabs, tabbed bottom panel, minimap), level YAML scoring updated to the three-star model, acks=all + minISR=1 loss case added, design tokens referenced.

---

## 1. High-level view

```
┌──────────────────────────── Browser ─────────────────────────────┐
│  Main thread (React)                    Web Worker               │
│  ┌──────────────────────────┐   cmds   ┌──────────────────────┐  │
│  │ Canvas (React Flow)      │ ───────▶ │ Simulation Engine    │  │
│  │ Message overlay (Canvas2D)│         │  (pure TS, seeded)   │  │
│  │ Panels: props, log, code │ ◀─────── │ Level Runtime        │  │
│  │ Dialogues / tips         │ events + │  (objectives, scoring)│ │
│  │ Zustand store            │ snapshots└──────────────────────┘  │
│  └──────────┬───────────────┘                                    │
│             │ IndexedDB (saves, progress, settings)              │
└─────────────┼────────────────────────────────────────────────────┘
              │ (v0.3) WebSocket
        ┌─────▼──────────┐        ┌──────────────────────────────┐
        │ Lab Bridge (Go)│ ─────▶ │ Kafka 4.x in Docker (3 KRaft) │
        └────────────────┘        └──────────────────────────────┘
                                  ▲
   MVP: Fidelity Harness ─────────┘ (Go runner vs TS engine runner, compared)
```

**Key principles**
- The **engine and level runtime are pure TypeScript with no DOM.** The same code runs in the browser worker, in Node for tests/CI, and in the fidelity harness.
- **One-way data flow:** the UI sends *commands*, and the worker returns *events* + *snapshots*. The UI never mutates simulation state.
- **Determinism:** seeded RNG, a single simulated clock, and commands stamped with simulated time. The same seed + same command log always gives the same run (NFR-4.1). This also powers "replay the same failure" in the Fix phase.

## 2. Tech stack

| Concern | Choice | Why |
|---|---|---|
| Build / dev server | Vite + TypeScript (strict) | Fast, standard |
| UI | React 18+ | Decision D8 |
| Node canvas | React Flow (`@xyflow/react`) | Mature drag/drop node-edge canvas; built-in minimap and controls |
| Message animation | Canvas2D overlay above React Flow | Hundreds of moving dots without DOM cost; PixiJS only if needed later |
| UI components | Radix UI primitives + Tailwind (shadcn/ui style) | Accessible, stable, themeable; tokens from ui-spec.md |
| App state | Zustand | Simple, works well with frequent snapshot updates |
| Worker messaging | Comlink | Typed RPC over postMessage |
| Schemas / validation | Zod | Topology, levels, saves, scenario files |
| Charts | uPlot | Fast time-series (lag, throughput) |
| Code panel | Shiki (read-only highlighting) | Lightweight; Monaco later for editable challenges |
| Persistence | IndexedDB via Dexie | Versioned schema + migrations |
| Tests | Vitest, fast-check (property tests), Playwright (UI smoke) | |
| Monorepo | pnpm workspaces (+ Turborepo if builds get slow) | |
| Real Kafka | `apache/kafka` 4.x image (KRaft), docker compose | Official image, no ZooKeeper |
| Go Kafka client | confluent-kafka-go | Same config names as Java (D6) |

## 3. Repository layout

```
kafka-playground/
├─ apps/
│  └─ web/                      React app (canvas, panels, dialogues, worker bootstrap)
├─ packages/
│  ├─ engine/                   Simulation engine (pure TS)
│  │  ├─ core/                  clock, event queue, seeded RNG, ids
│  │  ├─ model/                 Cluster, Broker, Topic, Partition, Replica, Producer, Consumer, Group
│  │  ├─ protocols/             produce, replication/ISR, controller/election, group coordinator, commits
│  │  ├─ commands/              command handlers (AddBroker, KillBroker, UpdateConfig, Produce…)
│  │  ├─ events/                typed domain events
│  │  └─ snapshot/              snapshot + diff builder for the UI
│  ├─ schema/                   Zod schemas shared by everything (topology, config, level, save, scenario)
│  ├─ level-runtime/            phases, steps, triggers, objectives, stars & quality checks (pure TS)
│  ├─ levels/                   level content (YAML) + assets + solution command logs; validated in CI
│  ├─ codegen/                  topology → Java / Go / CLI code with line→source mapping
│  └─ fidelity/                 scenario files + TS engine runner + result comparer
├─ lab/                         Go module
│  ├─ fidelity-runner/          (MVP) runs scenarios against real Kafka, writes result JSON
│  └─ bridge/                   (v0.3) Lab Bridge
├─ docker/
│  └─ compose.kraft-3.yml       3-broker KRaft cluster (+ toxiproxy later)
└─ docs/                        requirements, ui (spec, animations, wireframes), milestones, adr, simplifications
```

## 4. Simulation engine

### 4.1 Execution model: discrete-event simulation
- **Simulated clock** in milliseconds. The engine pops events from a **priority queue** ordered by `(time, sequence)`. The sequence number breaks ties so ordering is always deterministic.
- Every behavior is an event that schedules future events, e.g. `ProduceRequest@t` → `LeaderAppend@t+netDelay` → `FollowerFetch@t+fetchInterval` → `HighWatermarkAdvance` → `ProduceAck`.
- **Speed control** maps wall-clock to sim-clock (0.25×–10×). Step mode processes the next event (or the next N ms). Speed, pause and step belong to the **worker host**, not the engine: they change how fast the engine is driven, never the outcome, so they are not commands and are not in the command log (§4.4, ADR 0001).
- The worker runs the loop and pushes **frames** to the main thread (Comlink callback), at most one per ~33 ms while playing: each frame has a **snapshot diff** and **every domain event** since the previous frame, in order, none dropped. A full snapshot is sent after init / reset and to a new subscriber, with the recent event history from a bounded ring buffer (10,000 events, NFR-2.9). User actions send a frame at once. Details: `apps/web/src/sim/protocol.ts` and `apps/web/README.md`.

### 4.2 Core model (MVP)

```ts
Controller   { brokers: Map<id, { brokerEpoch, fenced, inControlledShutdown, session }> }  // M4, always up
Broker       { id, rack, status: 'running'|'shutting-down'|'stopped'|'crashed', incarnation,
               brokerEpoch, config: { replicaLagTimeMaxMs, replicaFetchWaitMaxMs, ... } }
Topic        { name, topicId, partitions: Partition[], rf, minIsr, uncleanLeaderElection }
Partition    { replicas: BrokerId[] (preferred first), isr, elr, lastKnownElr, leader: BrokerId|null,
               leaderEpoch, partitionEpoch, pendingIsr (maximal ISR during AlterPartition),
               replicaLogs: Map<BrokerId, { log, leo, hw, epochCache, producerState }>,
               followers: Map<BrokerId, { leo, lastCaughtUpTime, ... }> (leader's view),
               truncated, lostAcked }                                                         // M4
Record       { offset, key, value, ts, producerId, traceId, leaderEpoch, pid, producerEpoch, sequence }
Producer     { id, config: { acks, retries, deliveryTimeout, requestTimeout, retryBackoff(Max),
               idempotence, rate, keyStrategy }, senders: per partition { queue, inFlight (≤5),
               epoch, nextSeq }, pending, metadata (partition counts, leaders), stats }
ConsumerGroup{ id, state: 'Empty'|'PreparingRebalance'|'CompletingRebalance'|'Stable'|'Dead',
               generation, protocol (assignor), leader (member id), members (join order),
               committed: Map<partition, offset>, timers }   // coordinator side; stored in __consumer_offsets (M4)
GroupMember  { memberId, consumerId, metadata: { protocols, subscription, ownedPartitions,
               stickyUserData, sessionTimeoutMs, rebalanceTimeoutMs }, awaitingJoin, awaitingSync, assignment }
Consumer     { id, groupId, status: 'running'|'stopped'|'crashed', position: Map<partition, offset>,
               group: { memberId, generation, state: 'unjoined'|'preparing'|'completing'|'stable',
                        owned, rejoinNeeded, coordinator (FindCoordinator), commitsInFlight },
               batch, config: { autoCommit, commitInterval, commitMode, maxPollRecords,
               processingTimeMs, sessionTimeout, heartbeatInterval, maxPollInterval,
               partitionAssignmentStrategy } }
```

### 4.3 Protocols modelled in MVP (simplified, documented)

| Protocol | Behavior | Simplification |
|---|---|---|
| Partitioning | Key → `toPositive(murmur2(key)) mod partitions` (matches Java default); null key → sticky | Batching not modelled in MVP |
| Produce & acks | acks=0: no wait; acks=1: leader append; acks=all: parked (DelayedProduce) until the HW passes the record or `request.timeout.ms`; `NOT_ENOUGH_REPLICAS` if ISR < min(minIsr, RF) (M4) | One record per request; ≤ 5 in flight per partition |
| Producer retries & idempotence | Retriable errors are retried with KIP-580 backoff (none on a leader change, KIP-951) until `delivery.timeout.ms`; metadata refresh on InvalidMetadata errors and disconnects; idempotence (PID, epoch, sequence; 5-batch dedup; epoch bump on a gap) with acks=all (M4-T7) | No batching / `linger.ms`; epoch bump per partition |
| Replication | Followers long-poll the leader (`replica.fetch.wait.max.ms`), one fetcher per (follower, leader); the leader tracks each follower's LEO and last-caught-up time; HW = min LEO over the maximal ISR (+ caught-up joiners), frozen while ISR < minIsr (strict min ISR) (M4-T3, ADR 0005) | No byte limits; no per-record events (`ReplicaFetched` per fetch) |
| ISR | The leader removes followers not caught up within `replica.lag.time.max.ms` (checked every half of it) and re-adds caught-up ones, through AlterPartition to the controller, which bumps the partition epoch; ELR (KIP-966) on shrinks below minIsr (M4-T4) | |
| `__consumer_offsets` & coordinator failover | A real replicated internal topic (50 partitions, RF min(3, brokers)); the coordinator is its partition's leader; commits are answered at the HW; a new leader loads groups (Stable stays Stable, no rebalance); clients use FindCoordinator and handle `NOT_COORDINATOR` (M4-T8) | Loading is instant; SyncGroup doesn't wait for its record; no compaction |
| Controller & election | Brokers register and heartbeat; the controller fences one silent for `broker.session.timeout.ms`, removes it from every ISR and elects from the ISR, then the ELR, then the last known leader, then (unclean election on) any replica; controlled shutdown moves leaders first; preferred leader election; a restarted broker registers (clean/unclean), is unfenced by its first heartbeat and truncates by leader epoch (KIP-320) (M4-T5/T6) | One abstract KRaft controller quorum, always up (ADR 0005); exact session deadlines |
| Data loss | Records that exist only on a failed leader are truncated when it rejoins as a follower. Happens with acks=0/1. With acks=all it needs an **unclean election** (`unclean.leader.election.enable=true`, default false): with clean elections only ISR members (or, with Eligible Leader Replicas on as in 4.4, ELR members and the last known leader) can lead, so a partition that loses its last in-sync replica goes offline (no leader) until that broker returns with its data (M4 Q6, K1) | Truncation by leader epoch (KIP-101 / KIP-320) |
| Group coordinator | Classic protocol (ADR 0004): FindCoordinator via `__consumer_offsets` partition, JoinGroup / SyncGroup / Heartbeat / LeaveGroup, initial rebalance delay, rebalance and session timeouts, generations, the client leader running range / round-robin / sticky / cooperative-sticky; eager vs cooperative rebalancing; the poll timeout (zombies) | KIP-848 later; no static membership or rack-aware assignment; MEMBER_ID_REQUIRED round trip not modelled (simplifications) |
| Commits | Auto (interval) or the `commitMode` game setting (commitSync / commitAsync after processing, commitSync before processing); OffsetCommit validated by member and generation; on crash the new owner resumes from the last committed offset → `DuplicateProcessed` / `RecordsSkipped` (teaching aid) | Commits stored in coordinator memory, not a replicated `__consumer_offsets` |

**Game-time defaults:** real defaults (e.g. `session.timeout.ms` = 45 s) are too slow for gameplay. Levels can use shortened values, always shown as "game-tuned" with the real default beside them (NFR-3.3).

### 4.4 Commands (UI → engine)
Built (M1–M4): `AddComponent`, `RemoveComponent`, `Connect`, `Disconnect`, `UpdateConfig` (M2), `KillConsumer` (a crash, M3), `StopConsumer` (graceful close, M3), `RestartConsumer` (a new member, M3), `ProduceManual`, `KillBroker` (a crash), `StopBroker` (controlled shutdown) and `RestartBroker` (the process comes back with its log) (M4).
**Not commands:** `SetSpeed`, `Step`, `Pause` / `Play` and `Reset` are calls on the worker host (`setSpeed`, `step` / `stepBy`, `pause` / `play`, `init`); Reset re-initialises the engine from the current canvas. They never change what happens in the simulation, so they stay out of the command log. Rewind (`preview`, `rewindTo`, `backToLive`, `continueFromHere`; scrubber / "Try again", §4.7, built in M4b) replays the command log and so is a host operation too. In the past the host refuses `dispatch`, and the UI disables every control that would send a command.
`UpdateConfig { id, patch }` is validated with `@kp/schema` on the merged config: topic partitions can only grow (the KRaft controller's `InvalidPartitionsException` text otherwise), producer changes apply to the next record (a rate change restarts the send schedule), consumer changes apply from the next `poll()` (a `group.id` change closes the consumer and joins the other group, M3); ids, the replication factor and the broker configs can't change (see `docs/simplifications.md`, "Config changes at run time"). A patch that changes nothing is accepted without an event or log entry.
Each accepted command is appended to the **command log** as `{ t, afterStep, command }` (sim time plus the number of tasks already processed, so a command dispatched between two tasks of the same millisecond replays at the same place). The log is used for replay, save files, the failure replay in Fix, and CI playback.

### 4.5 Domain events (engine → UI and level runtime)
Built (M1–M2): `ComponentAdded`, `ComponentRemoved`, `Connected`, `Disconnected`, `ConfigUpdated` (M2, `{ id, before, after }`), `RecordProduced`, `RecordAppended`, `ProduceAcked`, `ProduceFailed`, `RecordConsumed`, `OffsetCommitted` (with `memberId`, `generation` since M3), `ConsumerStopped` (with `reason: crash | close | error` since M3), `ConsumerStarted`.
Built (M3, groups): `MemberJoined`, `MemberRemoved {reason}`, `RebalanceStarted {generation, reason}`, `RebalanceCompleted {generation, protocol, leader, members, leaderPartitionCounts}` (`leaderPartitionCounts`: the partition counts the leader assigned from, engine-only; M4-decisions N1), `PartitionsAssigned`, `PartitionsRevoked`, `PartitionsLost` (named after `ConsumerRebalanceListener`), `ConsumerIdle`, `CommitFailed {error}`, and the teaching-aid events `DuplicateProcessed` and `RecordsSkipped {from, to}`.
Built (M4, replication and failures, Q11): `BrokerStarted`, `BrokerStopped {reason: crash | shutdown}`, `BrokerFenced {reason}`, `BrokerUnfenced`, `ReplicaFetched {broker, leader, fromOffset, toOffset}` (one per follower fetch with records; no per-record or HW events), `IsrShrunk {removed, isr, elr}`, `IsrExpanded`, `LeaderElected {leader, previousLeader, leaderEpoch, reason: initial | failover | controlled-shutdown | preferred | unclean, lastKnownLeader}` (`lastKnownLeader` is true only for an `unclean` election of KIP-966's last known leader, which held the only copy and loses nothing; M4 follow-up D1), `PartitionOffline`, `RecordsTruncated {broker, from, to, acked, committed}` (the data-loss signal), `ProduceRetried {attempt, error, backoffMs}`, `CoordinatorMoved {from, to, state, generation}`; `OffsetCommitted` gained `acceptedAt`.
**No `LagChanged` event** (decided in M2, Q2): lag moves on almost every append, so one event per change would roughly double the event stream. The UI derives lag from snapshots (sum of HW − committed offset per partition, as `kafka-consumer-groups.sh` reports it) and drives the lag badge (A5) from that. When the level runtime (M6) needs a trigger, add a threshold event such as `LagThresholdCrossed`, emitted only when lag crosses a level-defined value.
Typed as a discriminated union in `packages/engine/events`. This single stream feeds the UI, animations (`docs/ui/animations.md`), tips, objectives, alerts, and later the AI tutor (NFR-8.4).

### 4.6 Invariants (property tests with fast-check)
- For every partition and replica: `hw ≤ leo`; the leader is in the ISR (or there is none), the ISR is a subset of the replicas, the ELR is disjoint from the ISR (M4)
- Log matching: every replica agrees with the leader below its own HW; leader and partition epochs only increase (M4)
- Idempotent producers never write a record twice into a log and keep their order (M4)
- Within one group generation, each partition is assigned to at most one consumer (M3)
- An eager assignment gives every partition the leader knew about (0 to its count − 1, `RebalanceCompleted.leaderPartitionCounts`) an owner; a cooperative one leaves such a partition unowned only while a member still holds it (KIP-429). Partitions beyond the leader's count may stay unowned: its metadata may not know the newest partitions yet (M3, corrected by M4-decisions N1)
- An accepted commit comes from a member of the current generation that owns the partition; generations never go backwards; a member only reads partitions the rebalance listener gave it (M3). Deliberately not an invariant: "two consumers never read one partition at the same time" (zombies can)
- With `acks=all`, effective `minIsr ≥ 2` and no unclean election, an acknowledged record is never truncated, under any number of broker failures (M4, stronger than "one failure")
- Without an unclean election of an out-of-sync replica, a record that was ever below a leader's HW is never truncated (any acks). A last-known-leader election (`lastKnownLeader`, always `reason: unclean`) doesn't count: it loses nothing committed (M4 follow-up D1). With `minIsr = 1` an acks=all record is still safe under clean elections: the partition goes offline instead (M4 Q6)
- Per partition, offsets are contiguous (a new leader may reuse offsets the old one gave out, which get truncated) and records with the same key keep produce order (retried non-idempotent records excepted)
- Liveness (M4): a killed broker is fenced within `broker.session.timeout.ms`; with every broker back, every partition has a leader and a full ISR and every producer record settles within `delivery.timeout.ms`; groups that keep up end Stable through coordinator moves

### 4.7 Rewind (scrubber and "Try again")
Rewind rebuilds the past by **replaying the command log from the start**; there are no serialised engine checkpoints (ADR 0007, M4b Q4). Replay is exact because the engine is deterministic: the same seed, topology and command log give the same snapshots and events at every sim time.

- **Engine:** `createReplay(options, log)` returns a replay that can stop anywhere: `runUntil(t)` applies every task and logged command with time ≤ t; `runToCommand(i)` stops just before logged command *i* (a kill and other work can share one millisecond). `replayCommandLog` is a wrapper around it.
- **Two engines in the worker host:** the **live** engine is the real run, paused and untouched while the player looks at the past (Q7). The **view** engine is rebuilt by replay and exists only in the past. Play in the past watches the recorded run, commands included (Q1). Reaching the end returns to live, paused.
- **Preview and settle:** while live, a run recorder keeps a UI keyframe every 1,000 sim-ms and a lag sample every 500 sim-ms, thinned to stay bounded (NFR-2.9). Dragging the scrubber shows the newest keyframe at or before the cursor (**preview**). Releasing rebuilds the exact state (**settle**) in slices of at most 50 ms, with progress, cancelled by a newer request (NFR-2.10).
- **Read-only past:** `dispatch` is refused in the past (Q2). **"Continue from here"** (branch) promotes the view engine to live and drops the rest of the recorded run, with its keyframes, lag samples and markers (Q3). The engine's command log then holds only the commands applied so far, so it is the branch's log.
- **Frames** carry `mode: 'live' | 'past'` and `liveT`; entering or leaving the past, previewing and branching send a full frame with a `reason`.
- **UI (M4b-T4–T7):** `markerStore` turns live events into timeline markers (merged within 1 s, at most 5,000; a branch drops the markers after it). The scrubber previews while dragging and settles on release. `past-topology` is the only place that switches `topologyStore` between the live canvas and the topology of the viewed moment (built from the snapshot, with the last known positions). The lag chart draws the recorder's lag samples (uPlot, loaded with its tab).
- **Measured (M4b-T9, NFR-2.10):** rebuilding costs about 85 ms per simulated minute of the reference run (3 brokers, 25 msg/s). After a 10-minute run the worst settle takes 0.9 s and a preview 4 ms (median). Engine checkpoints aren't needed for now. If settling misses NFR-2.10 for real scenes, they are the next step (revise ADR 0007).

## 5. UI architecture (apps/web)

```
App
├─ Home (continue card, campaign map)                         [wireframe 01]
├─ ModeShell (Campaign | Sandbox)
│  ├─ TopBar: back, title, phase stepper, sim controls (fixed, 8 px from right)
│  ├─ ObjectivesStrip (Campaign only)
│  ├─ Palette (unlocked items only in Campaign; failure tools in Break it)
│  ├─ CanvasView
│  │   ├─ React Flow (nodes = components, edges = connections)
│  │   ├─ MessageOverlay (Canvas2D animated dots, labeled by key)
│  │   ├─ Banners (auto-pause / replay; the past banner, M4b), warning toasts, hover toolbar
│  │   └─ Controls (zoom, fit, minimap toggle) + MiniMap (auto-shows when content off-screen)
│  ├─ RightPanel tabs: [What went wrong | Not quite]* · Properties · Code (Java/Go/CLI) · Partition log
│  │      * failure tab replaces nothing; it is added first while a failure/failed fix is active
│  ├─ BottomPanel tabs: Event timeline (scrubbable, M4b) · Event list · Lag chart (uPlot, lazy, M4b)   (same component everywhere)
│  └─ DialogueLayer: concept card, predict-then-run, debrief modal (3 stars / missed-star explanations)
└─ Stores (Zustand): topologyStore, simStore (latest snapshot, mode, lag samples), markerStore (M4b), levelStore, uiStore
```
- **Topology** (what's on the canvas) lives in the UI and is sent to the engine as commands. **Runtime state** (offsets, leaders, lag) comes only from engine snapshots. In the past the canvas shows the topology of the viewed moment instead, rebuilt from its snapshot (`past-topology`, M4b-T6); the live canvas comes back on "Back to live".
- Node components render from the snapshot: broker up/down, leader badges per partition, lag badges, ISR membership (dashed border = out of ISR).
- Connection rules live in `schema`, shared with the engine so UI and engine always agree.
- Colors come from the tokens in `docs/ui/ui-spec.md` (Tailwind theme / CSS variables).

## 6. Level runtime & content

Levels are YAML files validated by Zod. The runtime runs inside the worker next to the engine and subscribes to its events, which keeps it deterministic.

```yaml
id: w2-l7-acks
world: 2
title: "acks: how sure is 'sent'?"
unlocks: [producer.acks.all, topic.minIsr]
setup: { seed: 42, topology: ./w2-l7.topology.json, palette: [producer, consumer] }
phases:
  learn:
    conceptCard: cards/acks.md
    steps:
      - say: "Set the producer's acks to 1."
        highlight: producer-1.config.acks
        until: { config: { path: producer-1.acks, equals: "1" } }
      - predict:
          id: p1
          question: "If the leader dies right after acking, is the message safe?"
          options: [yes, no, depends]
          answer: depends
      - run: { untilEvent: ProduceAcked, count: 20 }
  break:
    prompt: "Kill the leader of orders-0 right after a write."
    doItForMe: { command: KillBroker, target: leaderOf(orders-0) }
    failureWhen: { event: RecordsTruncated }
    explain: dialogues/acks-loss.md
  fix:
    goal: "Survive the same failure with zero lost records."
    replay: sameBreak                    # rerun with the same seed + same break command
    passWhen: { noEvent: RecordsTruncated }
    notQuite:                            # shown when the replay still fails
      explain: dialogues/acks-not-quite.md
      hints:
        - { level: nudge, cost: free,    text: hints/acks-1.md }
        - { level: strong, cost: quality, text: hints/acks-2.md }
        - { level: solution, cost: maxOneStar }
stars:
  outcome: { passWhen: fix.passWhen }
  understanding: { predictionsFirstTry: [p1] }
  quality:
    maxFailedAttempts: 1
    maxPaidHints: 0
    budget: { maxBrokers: 3 }
    fragile:
      - when: { config: { path: topic.orders.minIsr, lt: 2 } }
        explain: "min.insync.replicas=1 lets acks=all succeed with a single copy."
```
- Triggers, objectives and star criteria are **declarative predicates** over events, config and snapshot fields, so no level-specific code is needed.
- Each level has `solution.commands.json`. CI plays it back headlessly and asserts 3 stars (NFR-4.3).

## 7. Code generation (code panel)

```
topology + configs → Component IR → templates (java/, go/, cli/) → lines[] with { text, sourcePath }
```
- Each generated line records which config field produced it (e.g. `producer-1.acks`), so the UI highlights exactly the lines a change affected and shows the per-line explanation tooltip.
- Templates are plain TS functions per language; adding a language needs no engine change.
- **Partitioner consistency:** the Java default partitioner uses murmur2, but librdkafka (used by confluent-kafka-go) defaults to a different hash. Generated Go code sets `"partitioner": "murmur2_random"` so the same key lands in the same partition in Java, Go and the simulator. This is also a learning tip in the panel.

## 8. Persistence

IndexedDB (Dexie) stores: `saves` (topology + configs + seed + command log), `progress` (best stars per criterion, unlocks, current level/phase, attempts), `settings` (reduced motion, tips). Every record carries a `schemaVersion`, with migration functions per version (NFR-5.4). Export/import uses the same JSON.

## 9. Fidelity Harness (MVP)

A correctness check for the engine, especially important because the code is AI-written.

```
packages/fidelity/scenarios/*.json   ← shared scenario definitions
        │                                     │
  TS runner (Node, engine)            Go runner (lab/fidelity-runner, real Kafka in Docker)
        │                                     │
  results/sim/<scenario>.json         results/real/<scenario>.json
        └──────────── comparer (per-field rules) ────────────┘
```

| Scenario | Compared |
|---|---|
| keys-to-partitions | exact partition per key (100 keys, 6 partitions) |
| ordering-per-key | same order per key, exact |
| group-assignment | number of partitions per consumer for 1–4 consumers (incl. an idle consumer) |
| leader-failover-acks-all | acked records lost = 0 (minISR = 2) |
| leader-failover-acks-1 | data loss *possible* (qualitative; real loss is timing-dependent) |
| isr-below-minisr | produce fails with NotEnoughReplicas |
| consumer-crash-autocommit | duplicates or skips occur (qualitative) |
| consumer-crash-manual-commit | no skips; duplicates bounded by the uncommitted batch |

- Comparison rules are **exact** for deterministic facts (partition mapping, counts, errors) and **qualitative** for timing-dependent ones (loss possible, duplicates > 0).
- Run locally with `docker compose -f docker/compose.kraft-3.yml up` + `pnpm fidelity`. It can also run in GitHub Actions, which supports Docker.
- The Go runner later grows into the Lab Bridge (v0.3).

## 10. Testing strategy

| Layer | Tool | What |
|---|---|---|
| Engine unit | Vitest | each protocol handler |
| Engine invariants | fast-check | §4.6 properties over random topologies + command sequences |
| Determinism | Vitest | same seed + commands → byte-identical event log |
| Levels | Vitest (headless) | solution playback earns 3 stars; schema validation |
| Codegen | Vitest snapshots | generated Java/Go/CLI per topology |
| UI | Playwright | smoke: drag, connect, play, complete level 1 |
| Fidelity | harness | sim vs real Kafka (§9) |

## 11. MVP build order (milestones)

| # | Milestone | Done when |
|---|---|---|
| M1 | Engine core: clock, queue, RNG, single broker, produce/consume, partitioning, offsets | unit + determinism tests pass (`docs/milestones/M1-engine-core.md`) |
| M2 | Web app shell: React Flow canvas, palette, properties, worker + Comlink, snapshot rendering, message overlay | a producer → topic → consumer flow animates |
| M3 | Consumer groups + rebalancing + commits | invariants pass; idle-consumer case visible |
| M4 | Multi-broker: replication, ISR, controller election, acks, broker failures, `__consumer_offsets` and coordinator failover (`docs/milestones/M4-replication.md`) | invariants pass; kill-broker works in UI |
| M4b | Rewind (replay from the command log), event timeline and scrubber, lag chart (split from M4, M4 Q1; independent of M5, needed by M6; `docs/milestones/M4b-rewind-timeline.md`) | rewinding gives the original snapshot at that time; Playwright scrubs a broker-kill scene |
| M5 | Fidelity harness + docker compose | all MVP scenarios agree |
| M6 | Level runtime (phases, Not quite, stars) + dialogues + World 1 | levels 1–5 playable; CI playback green |
| M7 | World 2 + code panel (Java/Go/CLI) | levels 6–10 playable |
| M8 | Sandbox, persistence, autosave, polish | MVP checklist complete |

Order after M4: **M4b → M5 → M6** (Rhea, 2026-12-27). M6 levels need rewind for "scrub back to watch how it happened" (FR-7.4) and "Try again" (FR-7.14).

## 12. Architecture decision records (to create in docs/adr)
1. Discrete-event simulation in a Web Worker
2. Pure-TS engine shared by browser, Node and harness
3. React + React Flow + Canvas2D overlay
4. Declarative YAML levels with predicate objectives and star criteria
5. murmur2 partitioner everywhere for cross-language consistency
6. Fidelity harness in MVP as an engine correctness check
7. Rewind by deterministic replay (written in M4b: replay from the start plus UI keyframes, no engine checkpoints)

Written so far: 0001–0003 (M2), 0008 message timing (M2), **0004 classic consumer group protocol (M3**, numbered as the M3 task list asked; this takes the number planned above for the level-YAML ADR, which gets the next free number when it is written), **0005 replication model (M4)**, **0007 rewind by deterministic replay (M4b)**.

