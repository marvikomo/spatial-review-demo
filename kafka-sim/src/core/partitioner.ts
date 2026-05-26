// Kafka uses murmur2 for the default partitioner. For a simulator we use
// FNV-1a 32-bit, which is small, fast, and gives a good enough distribution.
function fnv1a32(s: string): number {
  let hash = 0x811c9dc5
  for (let i = 0; i < s.length; i++) {
    hash ^= s.charCodeAt(i)
    hash = Math.imul(hash, 0x01000193)
  }
  return hash >>> 0
}

export function partitionForKey(key: string | null | undefined, partitionCount: number): number {
  if (key === null || key === undefined) {
    // Sticky-ish: pick a random partition. Real Kafka uses a sticky partitioner
    // per producer; this is close enough for a simulator.
    return Math.floor(Math.random() * partitionCount)
  }
  return fnv1a32(key) % partitionCount
}
