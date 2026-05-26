import { Chaos } from './chaos'
import { BrokerEventBus, type BrokerEvent } from './events'
import { ConsumerGroup, type TopicMetadata } from './group'
import { partitionForKey } from './partitioner'
import { Topic } from './topic'
import type {
  BrokerOptions,
  ChaosOptions,
  Message,
  ProducerRecord,
  RecordMetadata,
  TopicPartition,
} from './types'

export class Broker {
  private topics = new Map<string, Topic>()
  private groups = new Map<string, ConsumerGroup>()
  readonly events = new BrokerEventBus()
  readonly chaos: Chaos

  constructor(opts: BrokerOptions = {}) {
    this.chaos = new Chaos(opts.chaos)
  }

  // ---- topic admin ----

  createTopic(name: string, opts: { partitions?: number } = {}): Topic {
    if (this.topics.has(name)) return this.topics.get(name)!
    const topic = new Topic(name, opts.partitions ?? 1)
    this.topics.set(name, topic)
    this.events.emitEvent({ kind: 'topic.created', topic: name, partitions: topic.partitionCount })
    return topic
  }

  hasTopic(name: string): boolean {
    return this.topics.has(name)
  }

  topic(name: string): Topic {
    const t = this.topics.get(name)
    if (!t) throw new Error(`unknown topic: ${name}`)
    return t
  }

  topicMeta(name: string): TopicMetadata | undefined {
    const t = this.topics.get(name)
    return t ? { name: t.name, partitionCount: t.partitionCount } : undefined
  }

  listTopics(): TopicMetadata[] {
    return Array.from(this.topics.values()).map((t) => ({ name: t.name, partitionCount: t.partitionCount }))
  }

  // ---- produce ----

  async produce(record: ProducerRecord): Promise<RecordMetadata> {
    const topic = this.topics.get(record.topic)
    if (!topic) {
      this.events.emitEvent({ kind: 'produce.failed', topic: record.topic, reason: 'unknown topic' })
      throw new Error(`unknown topic: ${record.topic}`)
    }

    await this.chaos.produceLatency()

    if (this.chaos.shouldFailProduce()) {
      this.events.emitEvent({ kind: 'produce.failed', topic: record.topic, reason: 'chaos: induced failure' })
      this.events.emitEvent({ kind: 'chaos', what: 'produce.failed', detail: record.topic })
      throw new Error('chaos: produce failed')
    }

    const partitionId =
      record.partition ?? partitionForKey(record.key ?? null, topic.partitionCount)
    const partition = topic.partition(partitionId)
    const message = partition.append({
      key: record.key ?? null,
      value: record.value,
      headers: record.headers,
    })

    this.events.emitEvent({
      kind: 'message.appended',
      topic: topic.name,
      partition: partition.id,
      message,
    })

    return {
      topic: topic.name,
      partition: partition.id,
      offset: message.offset,
      timestamp: message.timestamp,
    }
  }

  // ---- fetch ----

  fetch(tp: TopicPartition, fromOffset: number, maxMessages: number): Message[] {
    const topic = this.topic(tp.topic)
    return topic.partition(tp.partition).read(fromOffset, maxMessages)
  }

  highWatermark(tp: TopicPartition): number {
    return this.topic(tp.topic).partition(tp.partition).highWatermark
  }

  resolveOffset(tp: TopicPartition, spec: 'earliest' | 'latest' | number): number {
    return this.topic(tp.topic).partition(tp.partition).resolveOffset(spec)
  }

  // ---- groups ----

  group(groupId: string): ConsumerGroup {
    let g = this.groups.get(groupId)
    if (!g) {
      g = new ConsumerGroup(groupId, this.events, (name) => this.topicMeta(name))
      this.groups.set(groupId, g)
    }
    return g
  }

  listGroups(): { groupId: string; generation: number; members: number }[] {
    return Array.from(this.groups.values()).map((g) => ({
      groupId: g.groupId,
      generation: g.generation,
      members: g.memberCount(),
    }))
  }

  // ---- chaos ----

  setChaos(opts: ChaosOptions): void {
    this.chaos.update(opts)
  }

  // ---- observability ----

  onEvent(handler: (e: BrokerEvent) => void): () => void {
    return this.events.onEvent(handler)
  }
}
