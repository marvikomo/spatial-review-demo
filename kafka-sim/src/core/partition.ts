import type { Message } from './types'

export class Partition {
  private log: Message[] = []

  constructor(readonly topic: string, readonly id: number) {}

  append(record: Omit<Message, 'offset' | 'timestamp'> & { timestamp?: number }): Message {
    const message: Message = {
      offset: this.log.length,
      key: record.key,
      value: record.value,
      timestamp: record.timestamp ?? Date.now(),
      headers: record.headers,
    }
    this.log.push(message)
    return message
  }

  read(fromOffset: number, maxMessages: number): Message[] {
    if (fromOffset >= this.log.length) return []
    const end = Math.min(this.log.length, fromOffset + maxMessages)
    return this.log.slice(fromOffset, end)
  }

  get highWatermark(): number {
    return this.log.length
  }

  get earliestOffset(): number {
    return 0
  }

  resolveOffset(spec: 'earliest' | 'latest' | number): number {
    if (spec === 'earliest') return this.earliestOffset
    if (spec === 'latest') return this.highWatermark
    return spec
  }
}
