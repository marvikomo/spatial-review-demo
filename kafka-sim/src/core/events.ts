import { EventEmitter } from 'events'
import type { Message, TopicPartition } from './types'

export type BrokerEvent =
  | { kind: 'topic.created'; topic: string; partitions: number; compact: boolean }
  | { kind: 'message.appended'; topic: string; partition: number; message: Message }
  | { kind: 'produce.failed'; topic: string; reason: string }
  | {
      kind: 'topic.compacted'
      topic: string
      removed: number
      tombstonesPruned: number
      perPartition: { partition: number; removed: number; tombstonesPruned: number }[]
    }
  | { kind: 'group.member.joined'; groupId: string; memberId: string }
  | { kind: 'group.member.left'; groupId: string; memberId: string; reason: string }
  | { kind: 'group.rebalance.start'; groupId: string; generation: number }
  | {
      kind: 'group.rebalance.complete'
      groupId: string
      generation: number
      assignments: Record<string, TopicPartition[]>
    }
  | { kind: 'group.offset.committed'; groupId: string; tp: TopicPartition; offset: number }
  | { kind: 'consumer.fetched'; groupId: string; memberId: string; count: number }
  | { kind: 'consumer.seek'; groupId: string; memberId: string; tp: TopicPartition; offset: number }
  | { kind: 'chaos'; what: string; detail: string }

export class BrokerEventBus extends EventEmitter {
  emitEvent(e: BrokerEvent): void {
    this.emit('event', e)
    this.emit(e.kind, e)
  }
  onEvent(handler: (e: BrokerEvent) => void): () => void {
    this.on('event', handler)
    return () => this.off('event', handler)
  }
}
