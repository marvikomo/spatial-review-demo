import type { Broker } from '../core/broker'
import type { ProducerRecord, RecordMetadata } from '../core/types'

export class Producer {
  constructor(private readonly broker: Broker) {}

  async send(record: ProducerRecord): Promise<RecordMetadata> {
    return this.broker.produce(record)
  }

  async sendBatch(records: ProducerRecord[]): Promise<RecordMetadata[]> {
    const results: RecordMetadata[] = []
    for (const r of records) results.push(await this.broker.produce(r))
    return results
  }
}
