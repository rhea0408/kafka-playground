# @kp/engine

The Kafka Playground simulation engine: a deterministic, headless discrete-event simulation of
Kafka 4.x (KRaft) in pure TypeScript. The same code runs in the browser's Web Worker, in Node
tests and in the fidelity harness. It never touches the DOM, wall-clock time or `Math.random`
(enforced by ESLint and by a DOM-free `lib` in `tsconfig`).

```
pnpm --filter @kp/engine test        # unit + property tests
pnpm --filter @kp/engine demo        # headless event-log demo (-- --seed 7 --until 12000)
```

## Using it

```ts
import { createEngine, formatEvent } from '@kp/engine';

const engine = createEngine({
  seed: 42,
  topology: {
    brokers: [{ kind: 'broker', id: 'b1' }],
    topics: [{ kind: 'topic', id: 'orders', partitions: 3 }],
    producers: [{ kind: 'producer', id: 'p1', ratePerSec: 2 }],
    consumers: [{ kind: 'consumer', id: 'c1', autoOffsetReset: 'earliest' }],
    connections: [
      { from: 'p1', to: 'orders' },
      { from: 'orders', to: 'c1' },
    ],
  },
});
engine.on((event) => console.log(formatEvent(event)));
engine.runUntil(5000); // advance sim time
engine.dispatch({ type: 'KillConsumer', id: 'c1' }); // commands change state
const snapshot = engine.getSnapshot(); // plain JSON for the UI
```

| API                                                                               | What it does                                                                                                                           |
| --------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| `createEngine({ seed, topology, networkDelayMs?, snapshotRecordsPerPartition? })` | Builds an engine; the topology is validated with `@kp/schema`                                                                          |
| `dispatch(command)`                                                               | Validates and applies a command at the current sim time; returns `{ ok }` or `{ ok: false, reason }`                                   |
| `step()` / `runUntil(t)`                                                          | Runs the next scheduled task / every task up to and including `t`                                                                      |
| `on(listener)`                                                                    | Subscribes to the event stream; returns an unsubscribe function                                                                        |
| `getSnapshot()`                                                                   | Plain, JSON-serialisable copy of the state (offsets, records, lag, …); never changes afterwards                                        |
| `diffSnapshot(prev, next)` / `applyDiff(prev, diff)` / `isEmptyDiff(diff)`        | Compact, structured-clone-friendly diff between two snapshots (for worker → UI frames)                                                 |
| `commandLog`                                                                      | Every accepted command as `{ t, afterStep, command }`                                                                                  |
| `replayCommandLog(options, log)`                                                  | Rebuilds the exact same run on a fresh engine                                                                                          |
| `createReplay(options, log)`                                                      | A replay that stops anywhere: `runUntil(t)`, `step()`, `runToCommand(i)` (just before command i); rewind and branching (M4b, ADR 0007) |

Commands: `AddComponent`, `RemoveComponent`, `Connect`, `Disconnect`, `UpdateConfig`,
`ProduceManual`, `KillConsumer` (crash), `StopConsumer` (graceful close), `RestartConsumer`;
brokers (M4): `KillBroker` (crash), `StopBroker` (controlled shutdown), `RestartBroker`.
Events: `ComponentAdded`, `ComponentRemoved`, `Connected`, `Disconnected`, `ConfigUpdated`,
`RecordProduced`, `RecordAppended`, `ProduceAcked`, `ProduceFailed`, `RecordConsumed`,
`OffsetCommitted`, `ConsumerStopped`, `ConsumerStarted`; consumer groups (M3): `MemberJoined`,
`MemberRemoved`, `RebalanceStarted`, `RebalanceCompleted`, `PartitionsAssigned`,
`PartitionsRevoked`, `PartitionsLost`, `ConsumerIdle`, `CommitFailed`, `DuplicateProcessed`,
`RecordsSkipped`; replication and failures (M4): `BrokerStarted`, `BrokerStopped`,
`BrokerFenced`, `BrokerUnfenced`, `ReplicaFetched`, `IsrShrunk`, `IsrExpanded`, `LeaderElected`,
`PartitionOffline`, `RecordsTruncated` (the data-loss signal), `ProduceRetried`,
`CoordinatorMoved`.

`UpdateConfig { id, patch }` merges `patch` into the component's config and validates it with
`@kp/schema`. Topics can only grow (a decrease is rejected with Kafka's `InvalidPartitionsException`
wording); a producer rate change restarts its schedule from now; consumer changes apply from the
next `poll()` (a `group.id` change closes the consumer and joins the other group); ids, the
replication factor and the broker configs are rejected (min.insync.replicas and
unclean.leader.election.enable are dynamic topic configs, M4). A patch that changes nothing is accepted without an event and is not logged. Full rules
in `src/commands/update-config.ts`.

Snapshots are fresh copies, except log records, which are frozen when appended and shared. A
snapshot diff carries only what changed: changed producers, consumers, brokers and groups by id,
changed partition summaries with just the records above what `prev` held (logs are append-only),
removed ids, and the id order when it changed. A topic deleted and re-created with the same name
gets a new `topicId` (Kafka's topic ID, KIP-516) and is sent whole. `applyDiff` never mutates
`prev` and shares its unchanged parts; no change gives `{}`. Details in `src/snapshot/diff.ts`.

```ts
// Worker: send the whole snapshot once, then one diff per frame.
let prev = engine.getSnapshot();
postMessage(prev);
// … every frame:
const next = engine.getSnapshot();
postMessage(diffSnapshot(prev, next));
prev = next;
// UI: ui = applyDiff(ui, diff)
```

Trace ids (`RecordProduced.traceId` and onwards) look like `p1@3#7`: producer id, the producer's
incarnation (one per life; a removed and re-added producer gets a new one) and its record count.
They are unique for the whole run, so the UI can key message dots by them.

## Module map

```
src/
├─ core/          Kafka-free simulation kernel
│  ├─ rng.ts        seeded sfc32 PRNG; fork(label) gives independent streams
│  ├─ clock.ts      integer-ms sim clock
│  ├─ queue.ts      binary heap ordered by (time, seq)
│  └─ kernel.ts     the loop: clock + queue + RNG + ordered event stream
├─ model/         data and pure functions
│  ├─ partition.ts  one log per replica (LEO / HW / leader-epoch cache / producer state),
│  │                  ISR / ELR, truncation (M4)
│  ├─ placement.ts  replica placement (port of StripedReplicaPlacer, M4)
│  ├─ state.ts      engine state (brokers, KRaft controller, topics, producers, consumers,
│  │                  groups, parked fetches / produces / commits)
│  ├─ group.ts      a consumer group as its coordinator holds it (classic protocol, M3)
│  ├─ tasks.ts      scheduled work as plain data (ProducerTick, LeaderAppend, FetchRequest, …)
│  └─ context.ts    what handlers get: kernel, state, emit, config
├─ protocols/     Kafka behaviour, each with Kafka doc / source citations
│  ├─ partitioner.ts  murmur2 (ported from the Java client) + sticky partitioner
│  ├─ produce.ts      leader append, acks 0 / 1 / all, idempotent sequence checks (M4)
│  ├─ producer-client.ts  per-partition send queue, in-flight limit, retries with backoff,
│  │                  delivery / request timeouts, idempotent PID / epoch / sequence (M4)
│  ├─ replication.ts  follower fetchers, HW, ISR shrink / expand, DelayedProduce, KIP-320
│  │                  truncation (M4)
│  ├─ controller.ts   KRaft controller: registration, heartbeats, fencing, elections (ISR → ELR
│  │                  → unclean), AlterPartition, controlled shutdown, preferred leaders (M4)
│  ├─ consume.ts      poll(), fetch buffer, auto.offset.reset, commit modes, close vs crash,
│  │                  duplicate / skip detector (M3)
│  ├─ consumer-coordinator.ts  client side of the group protocol: join from poll(), heartbeats,
│  │                  poll timeout, eager / cooperative revocation, commits (M3)
│  ├─ group-coordinator.ts     broker side: group state machine, generations, timeouts,
│  │                  OffsetCommit validation (M3)
│  ├─ coordinator.ts  __consumer_offsets (50 partitions) and which broker coordinates a group
│  ├─ offsets-store.ts  commits and group metadata as records, answered at the HW; loading a
│  │                  group on coordinator failover (M4)
│  ├─ assignors/      range, roundrobin, sticky, cooperative-sticky (pure, ported from the client)
│  ├─ fetch.ts        broker side of the long poll (fetch.min.bytes / fetch.max.wait.ms)
│  ├─ metadata.ts     client metadata cache (metadata.max.age.ms): when clients see new partitions
│  └─ index.ts        runTask: the single task switch
├─ commands/      Command union (index.ts), handlers (apply.ts), UpdateConfig (update-config.ts),
│                 broker kill / stop / restart (broker-lifecycle.ts, M4)
├─ events/        Event union (index.ts) and one-line formatting (format.ts)
├─ snapshot/      getSnapshot() builder (consumer lag) and diff.ts (diffSnapshot / applyDiff)
├─ testing/       fast-check generators and scenario runner (tests only)
└─ engine.ts      createEngine / createReplay / replayCommandLog: wires the above together
scripts/demo.ts   headless demo (Node runs the TypeScript directly)
scripts/snapshot-diff.perf.test.ts   snapshot + diff benchmark (1,000 partitions, < one 33 ms frame)
scripts/cluster.perf.test.ts         3-broker RF 3 cluster throughput benchmark (M4)
```

## How an event flows through the engine

One keyed record, `acks=all`, with the default 1 ms network delay and a consumer whose fetch is
already waiting at the broker (the usual case):

```
t=500  ProducerTick task        (scheduled at startedAt + floor(n × 1000 / rate))
       ├─ chooseKey → "B"        (producer's seeded RNG stream)
       ├─ partitionForKey("B", 3) → 1        toPositive(murmur2(utf8)) % partitions (as the
       │                                     producer's cached metadata knows them)
       ├─ emit RecordProduced    traceId "p1@1#1"
       └─ schedule LeaderAppend at t+1, and the next ProducerTick
t=501  LeaderAppend task
       ├─ appendRecord(orders-1) → offset 4; LEO = HW = 5 (single replica)
       ├─ emit RecordAppended
       ├─ the HW moved: a parked FetchRequest for orders-1 now has ≥ fetch.min.bytes → answer it
       └─ schedule FetchResponse, then ProduceResponse, at t+1
t=502  FetchResponse task    → records go into the consumer's fetch buffer; the application is
       │                       blocked in poll(), so poll() continues:
       ├─ auto-commit positions from earlier polls if auto.commit.interval.ms has passed
       ├─ return buffered records, at most max.poll.records; emit RecordConsumed for each
       ├─ send the next FetchRequest (pipelining: it waits at the broker while the app works)
       └─ schedule the next poll() after records × processingTimeMs
t=502  ProduceResponse task  → emit ProduceAcked { offset: 4 }
```

With no data, a FetchRequest waits at the broker for up to `fetch.max.wait.ms` (500 ms) and then
returns empty; the consumer sends the next one. While blocked in `poll()` the consumer also wakes
up when an auto-commit is due.

Every arrow is a task in the `(time, seq)` queue, and every effect the outside world can see is an
event. The UI sends commands, renders events and snapshots, and never mutates engine state.

## Determinism

Same seed + same topology + same command log ⇒ byte-identical event log (NFR-4.1).

- All randomness comes from `createRng(seed)` and its `fork(label)` streams, using integer maths only.
- Time is the integer sim clock. Ties at one millisecond are broken by `seq` (scheduling order).
- State lives in insertion-ordered `Map`s and arrays. Iteration order follows the command log.
- Commands are logged with `afterStep`, the number of tasks run before them, so a command sent
  between two tasks of the same millisecond replays in exactly the same place.
- `determinism.test.ts` and the fast-check properties in `invariants.prop.test.ts` check this on
  every CI run.

Where the simulation differs from real Kafka is listed in `docs/simplifications.md`.
