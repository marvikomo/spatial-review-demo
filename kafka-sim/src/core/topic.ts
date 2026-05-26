import { Partition } from './partition'

export class Topic {
  readonly partitions: Partition[]

  constructor(readonly name: string, partitionCount: number) {
    if (partitionCount < 1) throw new Error(`partitionCount must be >= 1, got ${partitionCount}`)
    this.partitions = Array.from({ length: partitionCount }, (_, i) => new Partition(name, i))
  }

  get partitionCount(): number {
    return this.partitions.length
  }

  partition(id: number): Partition {
    const p = this.partitions[id]
    if (!p) throw new Error(`partition ${id} not found in topic ${this.name}`)
    return p
  }
}
