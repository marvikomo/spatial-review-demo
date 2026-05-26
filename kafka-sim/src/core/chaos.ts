import type { ChaosOptions } from './types'

export class Chaos {
  constructor(private opts: ChaosOptions = {}) {}

  update(opts: ChaosOptions): void {
    this.opts = { ...this.opts, ...opts }
  }

  get options(): Readonly<ChaosOptions> {
    return this.opts
  }

  async produceLatency(): Promise<void> {
    await sleepInRange(this.opts.producerLatencyMs)
  }

  async consumeLatency(): Promise<void> {
    await sleepInRange(this.opts.consumerLatencyMs)
  }

  shouldFailProduce(): boolean {
    return roll(this.opts.produceFailureRate)
  }

  shouldCrashConsumer(): boolean {
    return roll(this.opts.consumerCrashRate)
  }
}

function roll(rate: number | undefined): boolean {
  if (!rate || rate <= 0) return false
  return Math.random() < rate
}

async function sleepInRange(range: [number, number] | undefined): Promise<void> {
  if (!range) return
  const [lo, hi] = range
  const ms = lo + Math.random() * (hi - lo)
  if (ms <= 0) return
  await new Promise((r) => setTimeout(r, ms))
}
