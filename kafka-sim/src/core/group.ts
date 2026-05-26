import type { AssignmentStrategy, TopicPartition } from './types'
import type { BrokerEventBus } from './events'

interface Member {
  id: string
  subscribedTopics: string[]
  assignment: TopicPartition[]
}

export interface TopicMetadata {
  name: string
  partitionCount: number
}

type TopicLookup = (topic: string) => TopicMetadata | undefined

export class ConsumerGroup {
  private members = new Map<string, Member>()
  private offsets = new Map<string, number>()
  private generationCounter = 0
  private strategy: AssignmentStrategy = 'roundrobin'

  constructor(
    readonly groupId: string,
    private readonly events: BrokerEventBus,
    private readonly lookupTopic: TopicLookup,
  ) {}

  get generation(): number {
    return this.generationCounter
  }

  setStrategy(s: AssignmentStrategy): void {
    this.strategy = s
  }

  join(memberId: string, subscribedTopics: string[]): void {
    const existing = this.members.get(memberId)
    if (existing) {
      existing.subscribedTopics = [...subscribedTopics]
    } else {
      this.members.set(memberId, { id: memberId, subscribedTopics: [...subscribedTopics], assignment: [] })
      this.events.emitEvent({ kind: 'group.member.joined', groupId: this.groupId, memberId })
    }
    this.rebalance()
  }

  leave(memberId: string, reason = 'leave'): void {
    if (!this.members.delete(memberId)) return
    this.events.emitEvent({ kind: 'group.member.left', groupId: this.groupId, memberId, reason })
    this.rebalance()
  }

  assignmentFor(memberId: string): TopicPartition[] {
    return this.members.get(memberId)?.assignment ?? []
  }

  hasMember(memberId: string): boolean {
    return this.members.has(memberId)
  }

  memberCount(): number {
    return this.members.size
  }

  listMembers(): { id: string; subscribedTopics: string[]; assignment: TopicPartition[] }[] {
    return Array.from(this.members.values()).map((m) => ({
      id: m.id,
      subscribedTopics: [...m.subscribedTopics],
      assignment: [...m.assignment],
    }))
  }

  commit(tp: TopicPartition, offset: number): void {
    this.offsets.set(tpKey(tp), offset)
    this.events.emitEvent({ kind: 'group.offset.committed', groupId: this.groupId, tp, offset })
  }

  committed(tp: TopicPartition): number | undefined {
    return this.offsets.get(tpKey(tp))
  }

  allCommittedOffsets(): { tp: TopicPartition; offset: number }[] {
    return Array.from(this.offsets.entries()).map(([k, offset]) => ({ tp: parseTpKey(k), offset }))
  }

  private rebalance(): void {
    this.generationCounter += 1
    this.events.emitEvent({
      kind: 'group.rebalance.start',
      groupId: this.groupId,
      generation: this.generationCounter,
    })

    for (const m of this.members.values()) m.assignment = []
    if (this.members.size === 0) {
      this.events.emitEvent({
        kind: 'group.rebalance.complete',
        groupId: this.groupId,
        generation: this.generationCounter,
        assignments: {},
      })
      return
    }

    const memberIds = Array.from(this.members.keys()).sort()
    const allTopics = new Set<string>()
    for (const m of this.members.values()) for (const t of m.subscribedTopics) allTopics.add(t)

    const assignmentByMember: Record<string, TopicPartition[]> = {}
    for (const id of memberIds) assignmentByMember[id] = []

    if (this.strategy === 'roundrobin') {
      const tps: TopicPartition[] = []
      for (const topic of Array.from(allTopics).sort()) {
        const meta = this.lookupTopic(topic)
        if (!meta) continue
        for (let p = 0; p < meta.partitionCount; p++) tps.push({ topic, partition: p })
      }
      let i = 0
      for (const tp of tps) {
        const subscribers = memberIds.filter((mid) =>
          this.members.get(mid)!.subscribedTopics.includes(tp.topic),
        )
        if (subscribers.length === 0) continue
        const chosen = subscribers[i % subscribers.length]
        assignmentByMember[chosen].push(tp)
        i++
      }
    } else {
      // range: contiguous slice of each topic's partitions to each subscribed member
      for (const topic of Array.from(allTopics).sort()) {
        const meta = this.lookupTopic(topic)
        if (!meta) continue
        const subs = memberIds.filter((mid) => this.members.get(mid)!.subscribedTopics.includes(topic))
        if (subs.length === 0) continue
        const perMember = Math.floor(meta.partitionCount / subs.length)
        const extra = meta.partitionCount % subs.length
        let cursor = 0
        for (let si = 0; si < subs.length; si++) {
          const count = perMember + (si < extra ? 1 : 0)
          for (let p = 0; p < count; p++) {
            assignmentByMember[subs[si]].push({ topic, partition: cursor + p })
          }
          cursor += count
        }
      }
    }

    for (const id of memberIds) this.members.get(id)!.assignment = assignmentByMember[id]

    this.events.emitEvent({
      kind: 'group.rebalance.complete',
      groupId: this.groupId,
      generation: this.generationCounter,
      assignments: assignmentByMember,
    })
  }
}

function tpKey(tp: TopicPartition): string {
  return `${tp.topic}/${tp.partition}`
}

function parseTpKey(k: string): TopicPartition {
  const idx = k.lastIndexOf('/')
  return { topic: k.slice(0, idx), partition: Number(k.slice(idx + 1)) }
}
