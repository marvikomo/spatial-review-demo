import type { Message } from './types'

export interface PartitionCompactOptions {
  minCleanableHeadMessages?: number
  deleteRetentionMs?: number
  now?: number
}

export interface PartitionCompactResult {
  removed: number
  tombstonesPruned: number
}

export class Partition {
  // After compaction, offsets become sparse: the index into `log` is not the
  // offset. Each Message carries its own offset; reads scan/search for the
  // first message with offset >= fromOffset.
  private log: Message[] = []
  private nextOffset = 0

  constructor(readonly topic: string, readonly id: number) {}

  append(record: Omit<Message, 'offset' | 'timestamp'> & { timestamp?: number }): Message {
    const message: Message = {
      offset: this.nextOffset,
      key: record.key,
      value: record.value,
      timestamp: record.timestamp ?? Date.now(),
      headers: record.headers,
    }
    this.nextOffset += 1
    this.log.push(message)
    return message
  }

  read(fromOffset: number, maxMessages: number): Message[] {
    if (this.log.length === 0) return []
    const start = this.findFirstAtOrAfter(fromOffset)
    if (start < 0) return []
    return this.log.slice(start, start + maxMessages)
  }

  // High watermark = next offset to be assigned (one past the latest message).
  get highWatermark(): number {
    return this.nextOffset
  }

  // Earliest available offset. After compaction this can be > 0 (and is not
  // necessarily the offset of log[0] in the strict sense, but `log[0].offset`
  // is the earliest still-present message).
  get earliestOffset(): number {
    return this.log.length === 0 ? this.nextOffset : this.log[0].offset
  }

  get messageCount(): number {
    return this.log.length
  }

  resolveOffset(spec: 'earliest' | 'latest' | number): number {
    if (spec === 'earliest') return this.earliestOffset
    if (spec === 'latest') return this.highWatermark
    return spec
  }

  // Log compaction. Per Kafka:
  //   - The "tail" (older messages) is compacted, keeping only the latest
  //     message per key.
  //   - The "head" (the last `minCleanableHeadMessages`) is left alone so
  //     active producers/consumers see a stable view of recent writes.
  //   - Tombstones (value=null) survive compaction so consumers can observe
  //     the deletion, but are eventually removed once older than
  //     `deleteRetentionMs`.
  //   - Records with null key cannot be compacted (no key to group by) and
  //     are passed through unchanged.
  //   - Offsets are NEVER renumbered — compaction creates gaps in the offset
  //     sequence, which consumers naturally skip when reading.
  compact(opts: PartitionCompactOptions = {}): PartitionCompactResult {
    const minHead = Math.max(0, opts.minCleanableHeadMessages ?? 0)
    const deleteRetentionMs = opts.deleteRetentionMs
    const now = opts.now ?? Date.now()

    if (this.log.length <= minHead) {
      return { removed: 0, tombstonesPruned: 0 }
    }
    const tailEnd = this.log.length - minHead
    const tail = this.log.slice(0, tailEnd)
    const head = this.log.slice(tailEnd)

    // First pass: find the latest message per key in the tail.
    const latestPerKey = new Map<string, number>()
    for (let i = 0; i < tail.length; i++) {
      const m = tail[i]
      if (m.key === null) continue
      latestPerKey.set(m.key, i)
    }

    // Second pass: build the compacted tail.
    let removed = 0
    let tombstonesPruned = 0
    const compactedTail: Message[] = []
    for (let i = 0; i < tail.length; i++) {
      const m = tail[i]
      if (m.key === null) {
        // null-key messages can't be compacted; pass through
        compactedTail.push(m)
        continue
      }
      if (latestPerKey.get(m.key) !== i) {
        // not the latest for this key — drop
        removed++
        continue
      }
      // latest for this key. If it's a tombstone, optionally prune.
      if (
        m.value === null &&
        deleteRetentionMs !== undefined &&
        now - m.timestamp > deleteRetentionMs
      ) {
        tombstonesPruned++
        removed++
        continue
      }
      compactedTail.push(m)
    }

    this.log = [...compactedTail, ...head]
    return { removed, tombstonesPruned }
  }

  // Binary search for first message with offset >= target.
  private findFirstAtOrAfter(target: number): number {
    let lo = 0
    let hi = this.log.length
    while (lo < hi) {
      const mid = (lo + hi) >>> 1
      if (this.log[mid].offset < target) lo = mid + 1
      else hi = mid
    }
    return lo >= this.log.length ? -1 : lo
  }
}
