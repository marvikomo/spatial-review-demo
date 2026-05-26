export interface Message {
  offset: number
  key: string | null
  // null value is a tombstone (only meaningful on compacted topics)
  value: string | null
  timestamp: number
  headers?: Record<string, string>
}

export interface ProducerRecord {
  topic: string
  key?: string | null
  value: string | null
  partition?: number
  headers?: Record<string, string>
}

export interface RecordMetadata {
  topic: string
  partition: number
  offset: number
  timestamp: number
}

export interface TopicPartition {
  topic: string
  partition: number
}

export type AutoOffsetReset = 'earliest' | 'latest'

export interface BrokerOptions {
  chaos?: ChaosOptions
  rebalanceTimeoutMs?: number
  sessionTimeoutMs?: number
}

export interface ChaosOptions {
  producerLatencyMs?: [number, number]
  consumerLatencyMs?: [number, number]
  produceFailureRate?: number
  consumerCrashRate?: number
}

export type AssignmentStrategy = 'range' | 'roundrobin'

export interface TopicConfig {
  partitions?: number
  // log-compaction settings
  compact?: boolean
  // when > 0, broker auto-compacts on this interval (ms). 0 = manual only.
  compactionIntervalMs?: number
  // never compact the trailing N messages of a partition (the "active head")
  minCleanableHeadMessages?: number
  // tombstones can be removed entirely once older than this (ms). default keeps them.
  deleteRetentionMs?: number
}

export interface CompactionResult {
  topic: string
  perPartition: { partition: number; removed: number; tombstonesPruned: number }[]
  removed: number
  tombstonesPruned: number
}
