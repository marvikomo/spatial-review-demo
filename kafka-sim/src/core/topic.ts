import { Partition, type PartitionCompactResult } from './partition'
import type { TopicConfig } from './types'

export class Topic {
  readonly partitions: Partition[]
  readonly config: Required<Pick<TopicConfig, 'compact' | 'compactionIntervalMs' | 'minCleanableHeadMessages'>> & {
    deleteRetentionMs?: number
  }

  constructor(readonly name: string, config: TopicConfig = {}) {
    const partitionCount = config.partitions ?? 1
    if (partitionCount < 1) throw new Error(`partitions must be >= 1, got ${partitionCount}`)
    this.partitions = Array.from({ length: partitionCount }, (_, i) => new Partition(name, i))
    this.config = {
      compact: config.compact ?? false,
      compactionIntervalMs: config.compactionIntervalMs ?? 0,
      minCleanableHeadMessages: config.minCleanableHeadMessages ?? 0,
      deleteRetentionMs: config.deleteRetentionMs,
    }
  }

  get partitionCount(): number {
    return this.partitions.length
  }

  partition(id: number): Partition {
    const p = this.partitions[id]
    if (!p) throw new Error(`partition ${id} not found in topic ${this.name}`)
    return p
  }

  compact(now: number = Date.now()): {
    perPartition: (PartitionCompactResult & { partition: number })[]
    removed: number
    tombstonesPruned: number
  } {
    if (!this.config.compact) {
      throw new Error(`topic ${this.name} is not configured for compaction`)
    }
    const perPartition = this.partitions.map((p) => ({
      partition: p.id,
      ...p.compact({
        minCleanableHeadMessages: this.config.minCleanableHeadMessages,
        deleteRetentionMs: this.config.deleteRetentionMs,
        now,
      }),
    }))
    return {
      perPartition,
      removed: perPartition.reduce((s, r) => s + r.removed, 0),
      tombstonesPruned: perPartition.reduce((s, r) => s + r.tombstonesPruned, 0),
    }
  }
}
