import type { Broker } from '../core/broker'
import type { AutoOffsetReset, Message, TopicPartition } from '../core/types'

export interface ConsumerOptions {
  groupId: string
  memberId?: string
  autoOffsetReset?: AutoOffsetReset
  maxPollRecords?: number
}

export interface ConsumedMessage extends Message {
  topic: string
  partition: number
}

export class Consumer {
  readonly groupId: string
  readonly memberId: string
  private subscribedTopics: string[] = []
  private positions = new Map<string, number>()
  private joined = false
  private readonly autoOffsetReset: AutoOffsetReset
  private readonly maxPollRecords: number
  private crashed = false

  constructor(private readonly broker: Broker, opts: ConsumerOptions) {
    this.groupId = opts.groupId
    this.memberId = opts.memberId ?? `c-${Math.random().toString(36).slice(2, 8)}`
    this.autoOffsetReset = opts.autoOffsetReset ?? 'latest'
    this.maxPollRecords = opts.maxPollRecords ?? 100
  }

  subscribe(topics: string[]): void {
    this.subscribedTopics = [...topics]
    if (this.joined) this.broker.group(this.groupId).join(this.memberId, this.subscribedTopics)
  }

  join(): void {
    if (this.crashed) throw new Error(`consumer ${this.memberId} has crashed`)
    this.broker.group(this.groupId).join(this.memberId, this.subscribedTopics)
    this.joined = true
    this.resetPositionsForNewAssignment()
  }

  leave(reason = 'leave'): void {
    if (!this.joined) return
    this.broker.group(this.groupId).leave(this.memberId, reason)
    this.joined = false
    this.positions.clear()
  }

  assignment(): TopicPartition[] {
    return this.broker.group(this.groupId).assignmentFor(this.memberId)
  }

  position(tp: TopicPartition): number {
    return this.positions.get(tpKey(tp)) ?? this.startingPosition(tp)
  }

  seek(tp: TopicPartition, offset: 'earliest' | 'latest' | number): void {
    const resolved = this.broker.resolveOffset(tp, offset)
    this.positions.set(tpKey(tp), resolved)
    this.broker.events.emitEvent({
      kind: 'consumer.seek',
      groupId: this.groupId,
      memberId: this.memberId,
      tp,
      offset: resolved,
    })
  }

  async poll(): Promise<ConsumedMessage[]> {
    if (this.crashed) throw new Error(`consumer ${this.memberId} has crashed`)
    if (!this.joined) this.join()
    await this.broker.chaos.consumeLatency()

    if (this.broker.chaos.shouldCrashConsumer()) {
      this.crashed = true
      this.broker.events.emitEvent({
        kind: 'chaos',
        what: 'consumer.crash',
        detail: `${this.groupId}/${this.memberId}`,
      })
      this.broker.group(this.groupId).leave(this.memberId, 'chaos-crash')
      this.joined = false
      return []
    }

    const assignment = this.assignment()
    const out: ConsumedMessage[] = []
    let remaining = this.maxPollRecords
    for (const tp of assignment) {
      if (remaining <= 0) break
      const pos = this.position(tp)
      const messages = this.broker.fetch(tp, pos, remaining)
      if (messages.length === 0) continue
      for (const m of messages) out.push({ ...m, topic: tp.topic, partition: tp.partition })
      // Advance to (last offset + 1), not pos + count — handles compacted gaps.
      this.positions.set(tpKey(tp), messages[messages.length - 1].offset + 1)
      remaining -= messages.length
    }
    if (out.length > 0) {
      this.broker.events.emitEvent({
        kind: 'consumer.fetched',
        groupId: this.groupId,
        memberId: this.memberId,
        count: out.length,
      })
    }
    return out
  }

  commit(specific?: { tp: TopicPartition; offset: number }[]): void {
    const group = this.broker.group(this.groupId)
    if (specific && specific.length > 0) {
      for (const { tp, offset } of specific) group.commit(tp, offset)
      return
    }
    for (const tp of this.assignment()) {
      const pos = this.positions.get(tpKey(tp))
      if (pos !== undefined) group.commit(tp, pos)
    }
  }

  lag(): { tp: TopicPartition; lag: number }[] {
    return this.assignment().map((tp) => ({
      tp,
      lag: Math.max(0, this.broker.highWatermark(tp) - this.position(tp)),
    }))
  }

  isCrashed(): boolean {
    return this.crashed
  }

  private resetPositionsForNewAssignment(): void {
    const group = this.broker.group(this.groupId)
    for (const tp of this.assignment()) {
      const k = tpKey(tp)
      if (this.positions.has(k)) continue
      const committed = group.committed(tp)
      if (committed !== undefined) this.positions.set(k, committed)
      else this.positions.set(k, this.startingPosition(tp))
    }
  }

  private startingPosition(tp: TopicPartition): number {
    return this.broker.resolveOffset(tp, this.autoOffsetReset)
  }
}

function tpKey(tp: TopicPartition): string {
  return `${tp.topic}/${tp.partition}`
}
