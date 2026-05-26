import type { BrokerEvent } from '../core/events'
import { c, ts } from './format'

export function formatEvent(e: BrokerEvent): string {
  switch (e.kind) {
    case 'topic.created':
      return `${ts()} ${c.cyan('topic.created')}    ${e.topic} (partitions=${e.partitions})`
    case 'message.appended':
      return `${ts()} ${c.green('append')}           ${e.topic}/${e.partition}@${e.message.offset} ${
        e.message.key !== null ? `key=${c.bold(e.message.key)} ` : ''
      }value=${truncate(e.message.value, 60)}`
    case 'produce.failed':
      return `${ts()} ${c.red('produce.failed')}   ${e.topic} (${e.reason})`
    case 'group.member.joined':
      return `${ts()} ${c.blue('group.join')}       ${e.groupId} +${e.memberId}`
    case 'group.member.left':
      return `${ts()} ${c.yellow('group.leave')}      ${e.groupId} -${e.memberId} (${e.reason})`
    case 'group.rebalance.start':
      return `${ts()} ${c.magenta('rebalance.start')}  ${e.groupId} gen=${e.generation}`
    case 'group.rebalance.complete': {
      const summary = Object.entries(e.assignments)
        .map(([m, tps]) => `${m}→[${tps.map((tp) => `${tp.topic}/${tp.partition}`).join(',') || '∅'}]`)
        .join('  ')
      return `${ts()} ${c.magenta('rebalance.done')}   ${e.groupId} gen=${e.generation}  ${summary}`
    }
    case 'group.offset.committed':
      return `${ts()} ${c.blue('commit')}           ${e.groupId} ${e.tp.topic}/${e.tp.partition}=${e.offset}`
    case 'consumer.fetched':
      return `${ts()} ${c.gray('fetch')}            ${e.groupId}/${e.memberId} got ${e.count}`
    case 'consumer.seek':
      return `${ts()} ${c.cyan('seek')}             ${e.groupId}/${e.memberId} ${e.tp.topic}/${e.tp.partition}→${e.offset}`
    case 'chaos':
      return `${ts()} ${c.red('chaos')}            ${e.what}: ${e.detail}`
  }
}

function truncate(s: string, n: number): string {
  return s.length <= n ? s : s.slice(0, n - 1) + '…'
}
