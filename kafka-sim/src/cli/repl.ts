import * as readline from 'readline'
import { Broker } from '../core/broker'
import { Consumer } from '../client/consumer'
import { Producer } from '../client/producer'
import type { BrokerEvent } from '../core/events'
import { formatEvent } from './events'
import { c } from './format'

interface ManagedConsumer {
  consumer: Consumer
  topics: string[]
  timer: NodeJS.Timeout | null
  autoCommit: boolean
}

export async function runRepl(): Promise<void> {
  const broker = new Broker()
  const producer = new Producer(broker)
  const consumers = new Map<string, ManagedConsumer>()
  let showEvents = true
  let unsub: (() => void) | null = null

  const subscribeEvents = (): void => {
    if (unsub) unsub()
    unsub = broker.onEvent((e: BrokerEvent) => {
      if (showEvents) process.stdout.write(formatEvent(e) + '\n')
    })
  }
  subscribeEvents()

  const rl = readline.createInterface({ input: process.stdin, output: process.stdout })
  rl.setPrompt(c.bold('kafka-sim> '))
  printBanner()
  rl.prompt()

  rl.on('line', async (raw) => {
    const line = raw.trim()
    if (!line) return rl.prompt()
    try {
      const done = await dispatch(line)
      if (done) {
        rl.close()
        return
      }
    } catch (err) {
      console.error(c.red(`error: ${(err as Error).message}`))
    }
    rl.prompt()
  })

  rl.on('close', () => {
    for (const m of consumers.values()) if (m.timer) clearInterval(m.timer)
    console.log(c.dim('\nbye'))
    process.exit(0)
  })

  async function dispatch(line: string): Promise<boolean> {
    const args = tokenize(line)
    const cmd = args.shift()!
    switch (cmd) {
      case 'help':
        printHelp()
        return false
      case 'exit':
      case 'quit':
        return true
      case 'events':
        showEvents = args[0] !== 'off'
        console.log(c.dim(`events: ${showEvents ? 'on' : 'off'}`))
        return false
      case 'topic':
        return handleTopic(args)
      case 'produce':
        return handleProduce(args)
      case 'burst':
        return handleBurst(args)
      case 'consumer':
        return handleConsumer(args)
      case 'chaos':
        return handleChaos(args)
      case 'status':
        return handleStatus()
      default:
        console.log(c.yellow(`unknown command: ${cmd}. type "help".`))
        return false
    }
  }

  function handleTopic(args: string[]): boolean {
    const sub = args.shift()
    if (sub === 'create') {
      const name = args.shift()
      if (!name) throw new Error('usage: topic create <name> [-p N] [--compact] [--min-head N] [--delete-retention-ms N]')
      const partitions = readFlagNumber(args, '-p') ?? 1
      const compact = consumeFlag(args, '--compact')
      const minHead = readFlagNumber(args, '--min-head') ?? 0
      const deleteRetentionMs = readFlagNumber(args, '--delete-retention-ms')
      broker.createTopic(name, {
        partitions,
        compact,
        minCleanableHeadMessages: minHead,
        deleteRetentionMs,
      })
      return false
    }
    if (sub === 'list') {
      for (const t of broker.listTopics()) {
        console.log(c.cyan(`  ${t.name}  partitions=${t.partitionCount}`))
      }
      return false
    }
    if (sub === 'compact') {
      const name = args.shift()
      if (!name) throw new Error('usage: topic compact <name>')
      const r = broker.compact(name)
      console.log(c.dim(`  compacted ${name}: removed=${r.removed} tombstonesPruned=${r.tombstonesPruned}`))
      return false
    }
    throw new Error('usage: topic create|list|compact')
  }

  async function handleProduce(args: string[]): Promise<boolean> {
    const topic = args.shift()
    if (!topic) throw new Error('usage: produce <topic> [-k key] -v <value> | --tombstone')
    const key = readFlagString(args, '-k') ?? null
    const tombstone = consumeFlag(args, '--tombstone')
    const value = readFlagString(args, '-v')
    if (!tombstone && value === undefined) throw new Error('produce: missing -v <value> (or --tombstone)')
    const meta = await producer.send({ topic, key, value: tombstone ? null : value! })
    console.log(c.dim(`  -> ${meta.topic}/${meta.partition}@${meta.offset}${tombstone ? ' (tombstone)' : ''}`))
    return false
  }

  async function handleBurst(args: string[]): Promise<boolean> {
    const topic = args.shift()
    if (!topic) throw new Error('usage: burst <topic> <count> [--keys k1,k2,...]')
    const count = Number(args.shift() ?? '10')
    const keysRaw = readFlagString(args, '--keys')
    const keys = keysRaw ? keysRaw.split(',') : ['k1', 'k2', 'k3']
    let ok = 0
    let failed = 0
    for (let i = 0; i < count; i++) {
      const key = keys[i % keys.length]
      try {
        await producer.send({ topic, key, value: `${key}-msg-${i}` })
        ok++
      } catch {
        failed++
      }
    }
    console.log(
      c.dim(`  produced ${ok}/${count} to ${topic}` + (failed > 0 ? ` (${failed} failed under chaos)` : '')),
    )
    return false
  }

  function handleConsumer(args: string[]): boolean {
    const sub = args.shift()
    if (sub === 'add') {
      const id = args.shift()
      if (!id) throw new Error('usage: consumer add <id> --group <g> --topic <t> [--from earliest|latest] [--interval ms] [--auto-commit]')
      if (consumers.has(id)) throw new Error(`consumer ${id} already exists`)
      const groupId = readFlagString(args, '--group')
      if (!groupId) throw new Error('--group required')
      const topic = readFlagString(args, '--topic')
      if (!topic) throw new Error('--topic required')
      const from = (readFlagString(args, '--from') as 'earliest' | 'latest' | undefined) ?? 'latest'
      const interval = readFlagNumber(args, '--interval') ?? 500
      const autoCommit = args.includes('--auto-commit')
      const consumer = new Consumer(broker, { groupId, memberId: id, autoOffsetReset: from })
      consumer.subscribe([topic])
      consumer.join()
      const timer = setInterval(async () => {
        const m = consumers.get(id)
        if (!m) return
        if (m.consumer.isCrashed()) {
          clearInterval(m.timer!)
          consumers.delete(id)
          return
        }
        try {
          const msgs = await m.consumer.poll()
          if (msgs.length > 0 && showEvents) {
            for (const msg of msgs.slice(0, 3)) {
              const v = msg.value === null ? '<tombstone>' : msg.value
              console.log(
                c.gray(
                  `  ${id} <- ${msg.topic}/${msg.partition}@${msg.offset} key=${msg.key ?? '∅'} value=${v}`,
                ),
              )
            }
            if (msgs.length > 3) console.log(c.gray(`  ${id} <- (+${msgs.length - 3} more)`))
          }
          if (m.autoCommit) m.consumer.commit()
        } catch (err) {
          console.error(c.red(`consumer ${id} error: ${(err as Error).message}`))
        }
      }, interval)
      consumers.set(id, { consumer, topics: [topic], timer, autoCommit })
      console.log(c.dim(`  added consumer ${id} in group ${groupId} on ${topic} (poll ${interval}ms${autoCommit ? ', auto-commit' : ''})`))
      return false
    }
    if (sub === 'list') {
      for (const [id, m] of consumers) {
        const assign = m.consumer.assignment().map((tp) => `${tp.topic}/${tp.partition}`).join(',') || '∅'
        const lag = m.consumer.lag().reduce((s, l) => s + l.lag, 0)
        console.log(c.cyan(`  ${id}  group=${m.consumer.groupId}  assigned=[${assign}]  lag=${lag}`))
      }
      return false
    }
    if (sub === 'remove') {
      const id = args.shift()
      if (!id) throw new Error('usage: consumer remove <id>')
      const m = consumers.get(id)
      if (!m) throw new Error(`no such consumer: ${id}`)
      if (m.timer) clearInterval(m.timer)
      m.consumer.leave('removed')
      consumers.delete(id)
      console.log(c.dim(`  removed consumer ${id}`))
      return false
    }
    if (sub === 'commit') {
      const id = args.shift()
      if (!id) throw new Error('usage: consumer commit <id>')
      const m = consumers.get(id)
      if (!m) throw new Error(`no such consumer: ${id}`)
      m.consumer.commit()
      return false
    }
    if (sub === 'seek') {
      const id = args.shift()
      const topic = args.shift()
      const partitionRaw = args.shift()
      const offsetRaw = args.shift()
      if (!id || !topic || partitionRaw === undefined || offsetRaw === undefined) {
        throw new Error('usage: consumer seek <id> <topic> <partition> <offset|earliest|latest>')
      }
      const m = consumers.get(id)
      if (!m) throw new Error(`no such consumer: ${id}`)
      const offset =
        offsetRaw === 'earliest' || offsetRaw === 'latest' ? offsetRaw : Number(offsetRaw)
      m.consumer.seek({ topic, partition: Number(partitionRaw) }, offset)
      return false
    }
    throw new Error('usage: consumer add|list|remove|commit|seek')
  }

  function handleChaos(args: string[]): boolean {
    const sub = args.shift()
    if (sub === 'producer-latency') {
      const lo = Number(args.shift() ?? '0')
      const hi = Number(args.shift() ?? String(lo))
      broker.setChaos({ producerLatencyMs: [lo, hi] })
      console.log(c.dim(`  producer latency: ${lo}-${hi}ms`))
      return false
    }
    if (sub === 'consumer-latency') {
      const lo = Number(args.shift() ?? '0')
      const hi = Number(args.shift() ?? String(lo))
      broker.setChaos({ consumerLatencyMs: [lo, hi] })
      console.log(c.dim(`  consumer latency: ${lo}-${hi}ms`))
      return false
    }
    if (sub === 'produce-failure') {
      const rate = Number(args.shift() ?? '0')
      broker.setChaos({ produceFailureRate: rate })
      console.log(c.dim(`  produce failure rate: ${rate}`))
      return false
    }
    if (sub === 'consumer-crash') {
      const rate = Number(args.shift() ?? '0')
      broker.setChaos({ consumerCrashRate: rate })
      console.log(c.dim(`  consumer crash rate: ${rate}`))
      return false
    }
    if (sub === 'reset') {
      broker.setChaos({
        producerLatencyMs: [0, 0],
        consumerLatencyMs: [0, 0],
        produceFailureRate: 0,
        consumerCrashRate: 0,
      })
      console.log(c.dim('  chaos reset'))
      return false
    }
    throw new Error('usage: chaos producer-latency|consumer-latency|produce-failure|consumer-crash|reset ...')
  }

  function handleStatus(): boolean {
    console.log(c.bold('topics:'))
    for (const t of broker.listTopics()) {
      console.log(c.cyan(`  ${t.name}`))
      for (let p = 0; p < t.partitionCount; p++) {
        const hw = broker.highWatermark({ topic: t.name, partition: p })
        console.log(c.dim(`    P${p}  highWatermark=${hw}`))
      }
    }
    console.log(c.bold('groups:'))
    for (const g of broker.listGroups()) {
      console.log(c.cyan(`  ${g.groupId}  generation=${g.generation}  members=${g.members}`))
      const group = broker.group(g.groupId)
      for (const m of group.listMembers()) {
        console.log(
          c.dim(
            `    ${m.id}  assigned=[${m.assignment.map((tp) => `${tp.topic}/${tp.partition}`).join(',') || '∅'}]`,
          ),
        )
      }
    }
    console.log(c.bold('consumers (poller-driven):'))
    for (const [id, m] of consumers) {
      const lag = m.consumer.lag().reduce((s, l) => s + l.lag, 0)
      console.log(c.dim(`  ${id}  group=${m.consumer.groupId}  lag=${lag}`))
    }
    return false
  }
}

function printBanner(): void {
  console.log(c.bold('kafka-sim REPL') + c.dim('  type "help" for commands, "exit" to quit'))
}

function printHelp(): void {
  console.log(`
${c.bold('Commands:')}
  ${c.cyan('topic create')} <name> [-p N] [--compact] [--min-head N] [--delete-retention-ms N]
                                            Create topic; --compact enables log compaction
  ${c.cyan('topic list')}                              List topics
  ${c.cyan('topic compact')} <name>                    Run log compaction now (compacted topics only)
  ${c.cyan('produce')} <topic> [-k key] -v <value>     Send one record
  ${c.cyan('produce')} <topic> -k <key> --tombstone    Send a tombstone (null value) for a key
  ${c.cyan('burst')} <topic> <count> [--keys a,b,c]    Send N records cycling through keys
  ${c.cyan('consumer add')} <id> --group <g> --topic <t> [--from earliest|latest] [--interval ms] [--auto-commit]
  ${c.cyan('consumer list')}                           Show running consumers and their lag
  ${c.cyan('consumer remove')} <id>                    Stop and leave group
  ${c.cyan('consumer commit')} <id>                    Commit current positions
  ${c.cyan('consumer seek')} <id> <topic> <p> <off|earliest|latest>
  ${c.cyan('chaos producer-latency')} <lo> <hi>        Inject produce latency (ms)
  ${c.cyan('chaos consumer-latency')} <lo> <hi>        Inject consume latency (ms)
  ${c.cyan('chaos produce-failure')} <rate 0..1>       Random produce failures
  ${c.cyan('chaos consumer-crash')} <rate 0..1>        Random consumer crashes on poll
  ${c.cyan('chaos reset')}                             Clear all chaos
  ${c.cyan('status')}                                  Snapshot of topics, groups, lag
  ${c.cyan('events on|off')}                           Toggle live event stream
  ${c.cyan('help')}, ${c.cyan('exit')}
`)
}

function tokenize(line: string): string[] {
  const out: string[] = []
  let cur = ''
  let quote: '"' | "'" | null = null
  for (let i = 0; i < line.length; i++) {
    const ch = line[i]
    if (quote) {
      if (ch === quote) {
        quote = null
        continue
      }
      cur += ch
      continue
    }
    if (ch === '"' || ch === "'") {
      quote = ch
      continue
    }
    if (ch === ' ' || ch === '\t') {
      if (cur) {
        out.push(cur)
        cur = ''
      }
      continue
    }
    cur += ch
  }
  if (cur) out.push(cur)
  return out
}

function readFlagString(args: string[], flag: string): string | undefined {
  const idx = args.indexOf(flag)
  if (idx < 0) return undefined
  const val = args[idx + 1]
  args.splice(idx, 2)
  return val
}

function readFlagNumber(args: string[], flag: string): number | undefined {
  const v = readFlagString(args, flag)
  return v === undefined ? undefined : Number(v)
}

function consumeFlag(args: string[], flag: string): boolean {
  const idx = args.indexOf(flag)
  if (idx < 0) return false
  args.splice(idx, 1)
  return true
}
