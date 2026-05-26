# kafka-sim

An in-process Kafka simulator in TypeScript. Implements the mental model — topics, partitions, consumer groups, rebalancing, offset commit & replay, chaos injection — without any networking, ZooKeeper, or disk persistence. Intended for learning and demos.

## Install

```bash
cd kafka-sim
npm install
```

## Run the demo

```bash
npm run demo
```

A scripted scenario walks through: topic creation, key-based partitioning, consumer-group join and rebalance, offset commit, replay from earliest, and chaos-induced produce failures.

## Interactive REPL

```bash
npm run repl
```

Example session:

```
kafka-sim> topic create orders -p 4
kafka-sim> burst orders 12 --keys A,B,C
kafka-sim> consumer add c1 --group analytics --topic orders --from earliest --interval 300
kafka-sim> consumer add c2 --group analytics --topic orders --from earliest --interval 300
kafka-sim> status
kafka-sim> chaos produce-failure 0.3
kafka-sim> burst orders 10 --keys A,B,C
kafka-sim> chaos reset
kafka-sim> consumer seek c1 orders 0 earliest
kafka-sim> exit
```

Type `help` in the REPL for the full command list.

## Library usage

```ts
import { Broker, Producer, Consumer } from 'kafka-sim'

const broker = new Broker()
broker.createTopic('orders', { partitions: 4 })

const producer = new Producer(broker)
await producer.send({ topic: 'orders', key: 'user-1', value: '{"item":"book"}' })

const consumer = new Consumer(broker, { groupId: 'analytics', autoOffsetReset: 'earliest' })
consumer.subscribe(['orders'])
consumer.join()

const messages = await consumer.poll()
consumer.commit()
```

## What it simulates

- **Topics + partitions** — partitions are append-only logs with monotonically-increasing offsets.
- **Key-based partitioning** — same key always lands on the same partition (FNV-1a hash; real Kafka uses murmur2).
- **Consumer groups** — partitions are distributed across members. Round-robin (default) or range assignment.
- **Rebalancing** — generation bumps when members join or leave; assignments are recomputed and emitted as events.
- **Offset commit + replay** — `consumer.commit()` stores group offsets; `consumer.seek(tp, 'earliest' | 'latest' | N)` rewinds.
- **Chaos** — inject producer/consumer latency, random produce failures, random consumer crashes.
- **Event bus** — every state transition emits a `BrokerEvent` you can subscribe to with `broker.onEvent(...)`.

## What it does NOT simulate

- No TCP wire protocol — clients call the broker directly (in-process).
- No replication or multi-broker quorum.
- No persistence — restart loses everything.
- No exact Kafka semantics around transactions, idempotent producers, or compacted topics.

## Architecture

```
src/
├── core/
│   ├── broker.ts         Broker — owns topics, groups, chaos, event bus
│   ├── topic.ts          Topic — collection of partitions
│   ├── partition.ts      Partition — append-only log
│   ├── group.ts          ConsumerGroup — membership, assignment, offsets
│   ├── partitioner.ts    FNV-1a key hashing
│   ├── chaos.ts          Latency + failure injection
│   ├── events.ts         BrokerEventBus + BrokerEvent union
│   └── types.ts
├── client/
│   ├── producer.ts       Producer — sends records
│   └── consumer.ts       Consumer — subscribe/join/poll/commit/seek/leave
├── cli/
│   ├── index.ts          Top-level dispatcher
│   ├── demo.ts           Scripted scenario
│   ├── repl.ts           Interactive REPL
│   ├── events.ts         Event formatter
│   └── format.ts         ANSI helpers
└── index.ts              Public API
```
