import { Broker } from '../core/broker'
import { Consumer } from '../client/consumer'
import { Producer } from '../client/producer'
import { formatEvent } from './events'
import { c } from './format'

export async function runDemo(): Promise<void> {
  console.log(c.bold('\n=== kafka-sim demo ===\n'))
  const broker = new Broker({
    chaos: {
      producerLatencyMs: [2, 12],
      consumerLatencyMs: [1, 6],
    },
  })

  broker.onEvent((e) => console.log(formatEvent(e)))

  step('1. Create topic "orders" with 4 partitions')
  broker.createTopic('orders', { partitions: 4 })

  step('2. Producer sends 12 messages (3 distinct keys → sticky partitions)')
  const producer = new Producer(broker)
  const keys = ['user-A', 'user-B', 'user-C']
  for (let i = 0; i < 12; i++) {
    const key = keys[i % keys.length]
    await producer.send({ topic: 'orders', key, value: `order-${i}` })
  }

  step('3. Consumer c1 joins group "analytics" (gets all 4 partitions)')
  const c1 = new Consumer(broker, { groupId: 'analytics', memberId: 'c1', autoOffsetReset: 'earliest' })
  c1.subscribe(['orders'])
  c1.join()

  step('4. c1 polls and commits')
  let batch = await c1.poll()
  console.log(c.dim(`   c1 received ${batch.length} messages`))
  c1.commit()

  step('5. Consumer c2 joins → rebalance: 4 partitions split 2/2')
  const c2 = new Consumer(broker, { groupId: 'analytics', memberId: 'c2', autoOffsetReset: 'earliest' })
  c2.subscribe(['orders'])
  c2.join()

  step('6. Producer sends 8 more messages')
  for (let i = 12; i < 20; i++) {
    await producer.send({ topic: 'orders', key: keys[i % keys.length], value: `order-${i}` })
  }

  step('7. Both consumers poll concurrently')
  const [b1, b2] = await Promise.all([c1.poll(), c2.poll()])
  console.log(c.dim(`   c1 got ${b1.length}, c2 got ${b2.length}`))
  c1.commit()
  c2.commit()

  step('8. Consumer c3 joins → 4 partitions split 2/1/1')
  const c3 = new Consumer(broker, { groupId: 'analytics', memberId: 'c3', autoOffsetReset: 'earliest' })
  c3.subscribe(['orders'])
  c3.join()

  step('9. c1 leaves → rebalance reduces back to 2 consumers')
  c1.leave()

  step('10. Replay: new group "audit" with c4, seek to earliest')
  const c4 = new Consumer(broker, { groupId: 'audit', memberId: 'c4', autoOffsetReset: 'latest' })
  c4.subscribe(['orders'])
  c4.join()
  for (const tp of c4.assignment()) c4.seek(tp, 'earliest')
  const replay = await c4.poll()
  console.log(c.dim(`   c4 replayed ${replay.length} messages from offset 0`))

  step('11. Enable chaos: 30% produce failures')
  broker.setChaos({ produceFailureRate: 0.3 })
  let failures = 0
  for (let i = 20; i < 30; i++) {
    try {
      await producer.send({ topic: 'orders', key: keys[i % keys.length], value: `order-${i}` })
    } catch {
      failures++
    }
  }
  console.log(c.dim(`   ${failures}/10 produce attempts failed under chaos`))
  broker.setChaos({ produceFailureRate: 0 })

  step('12. Compacted topic: "user-state" with 2 partitions, --compact')
  broker.createTopic('user-state', { partitions: 2, compact: true })
  const stateProducer = new Producer(broker)
  // u1 updated 4 times, u2 updated 3 times, u3 updated once. Same key always
  // lands on the same partition.
  for (const v of ['v1', 'v2', 'v3', 'v4']) await stateProducer.send({ topic: 'user-state', key: 'u1', value: `u1=${v}` })
  for (const v of ['v1', 'v2', 'v3']) await stateProducer.send({ topic: 'user-state', key: 'u2', value: `u2=${v}` })
  await stateProducer.send({ topic: 'user-state', key: 'u3', value: 'u3=v1' })

  step('13. Snapshot before compaction (every write is in the log)')
  printPartitionDump(broker, 'user-state')

  step('14. Compact: keep only the latest message per key, preserving offsets')
  broker.compact('user-state')
  printPartitionDump(broker, 'user-state')

  step('15. Replay-from-earliest in a fresh group sees only the latest per key')
  const c5 = new Consumer(broker, { groupId: 'state-reader', memberId: 'c5', autoOffsetReset: 'earliest' })
  c5.subscribe(['user-state'])
  c5.join()
  const stateView = await c5.poll()
  for (const m of stateView) {
    console.log(c.dim(`   ${m.topic}/${m.partition}@${m.offset}  ${m.key}=${m.value}`))
  }

  step('16. Tombstone u2 → next compaction removes u2 from the log')
  await stateProducer.send({ topic: 'user-state', key: 'u2', value: null })
  broker.compact('user-state')
  printPartitionDump(broker, 'user-state')
  console.log(
    c.dim(
      "   u2's tombstone remains so consumers can observe the deletion; it'd be pruned after deleteRetentionMs.",
    ),
  )

  step('17. Final state')
  for (const t of broker.listTopics()) {
    console.log(c.bold(`   topic ${t.name}`))
    for (let p = 0; p < t.partitionCount; p++) {
      const hw = broker.highWatermark({ topic: t.name, partition: p })
      console.log(c.dim(`     P${p}  highWatermark=${hw}`))
    }
  }
  for (const g of broker.listGroups()) {
    console.log(c.bold(`   group ${g.groupId}  generation=${g.generation}  members=${g.members}`))
    const group = broker.group(g.groupId)
    for (const m of group.listMembers()) {
      console.log(
        c.dim(
          `     ${m.id}  assigned=[${m.assignment.map((tp) => `${tp.topic}/${tp.partition}`).join(',') || '∅'}]`,
        ),
      )
    }
  }

  console.log(c.bold('\n=== demo complete ===\n'))
  broker.close()
}

function step(label: string): void {
  console.log(c.bold(`\n>> ${label}`))
}

function printPartitionDump(broker: Broker, topicName: string): void {
  const topic = broker.topic(topicName)
  for (let p = 0; p < topic.partitionCount; p++) {
    const partition = topic.partition(p)
    const hw = partition.highWatermark
    const earliest = partition.earliestOffset
    const messages = partition.read(earliest, hw - earliest)
    const sketch =
      messages
        .map((m) => `@${m.offset} ${m.key}=${m.value === null ? c.yellow('∅') : m.value}`)
        .join('  ') || c.dim('(empty)')
    console.log(c.dim(`   ${topicName}/P${p}  hw=${hw}  ${sketch}`))
  }
}
