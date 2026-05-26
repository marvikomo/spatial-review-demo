export interface Message {
  offset: number
  key: string | null
  value: string
  timestamp: number
  headers?: Record<string, string>
}

export interface ProducerRecord {
  topic: string
  key?: string | null
  value: string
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
