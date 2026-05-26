#!/usr/bin/env node
import { runDemo } from './demo'
import { runRepl } from './repl'
import { c } from './format'

async function main(): Promise<void> {
  const cmd = process.argv[2] ?? 'help'
  switch (cmd) {
    case 'demo':
      await runDemo()
      return
    case 'repl':
      await runRepl()
      return
    case 'help':
    case '-h':
    case '--help':
      printUsage()
      return
    default:
      console.error(c.red(`unknown command: ${cmd}`))
      printUsage()
      process.exit(1)
  }
}

function printUsage(): void {
  console.log(`
${c.bold('kafka-sim')}  in-process Kafka simulator

Usage:
  kafka-sim demo     Run a scripted scenario showing all features
  kafka-sim repl     Interactive REPL: create topics, produce, run consumers, inject chaos
  kafka-sim help     This message
`)
}

main().catch((err) => {
  console.error(c.red(`fatal: ${(err as Error).stack ?? err}`))
  process.exit(1)
})
