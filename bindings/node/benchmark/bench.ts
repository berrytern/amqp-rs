import crypto from 'node:crypto'

import { AsyncEventbus, Config, ContentEncoding, DeliveryMode } from '../index.js'

const N_PUBSUB = 5_000
const N_RPC = 3_000
const PAYLOAD = Buffer.from('{"id": 12345, "event": "order.created", "amount": 99.90, "currency": "BRL"}')

async function runBenchmark(useBatch: boolean) {
  const uid = crypto.randomBytes(4).toString('hex')
  const config = new Config('localhost', 5672, 'guest', 'guest', '/', {
    queueName: `q_bench_${uid}`,
    rpcExchangeName: `re_bench_${uid}`,
    rpcQueueName: `rq_bench_${uid}`,
  })

  const bus = await AsyncEventbus.connect(config, {
    pubConfirm: true,
    rpcClientConfirm: true,
    rpcServerConfirm: false,
    subAutoAck: true,
    rpcServerAutoAck: false,
    rpcClientAutoAck: true,
  })

  // 1. Pub/Sub
  const ex = `ex_bench_${uid}`
  const rk = `rk_bench_${uid}`
  let received = 0
  let resolveDone!: () => void
  const done = new Promise<void>((r) => {
    resolveDone = r
  })

  if (useBatch) {
    await bus.subscribeBatch(
      ex,
      rk,
      (msgs) => {
        for (const m of msgs) void m.body
        received += msgs.length
        if (received >= N_PUBSUB) resolveDone()
      },
      100,
      0,
    )
  } else {
    await bus.subscribe(ex, rk, (msg) => {
      void msg.body
      if (++received >= N_PUBSUB) resolveDone()
    })
  }

  await new Promise((r) => setTimeout(r, 150))

  const t0 = performance.now()
  const cpu0 = process.cpuUsage()
  if (useBatch) {
    const batch = Array.from({ length: N_PUBSUB }, () => PAYLOAD)
    await bus.publishBatch(ex, rk, batch, 'application/json', ContentEncoding.Null, 16, DeliveryMode.Transient)
  } else {
    const pubs: Promise<void>[] = []
    for (let i = 0; i < N_PUBSUB; i++) {
      pubs.push(bus.publish(ex, rk, PAYLOAD, 'application/json', ContentEncoding.Null, 16, DeliveryMode.Transient))
    }
    await Promise.all(pubs)
  }
  await done
  const psWallMs = performance.now() - t0
  const psCpu = process.cpuUsage(cpu0)
  const psCpuMs = (psCpu.user + psCpu.system) / 1000

  // 2. Concurrent RPC
  const rpcRk = `rpc_bench_${uid}`
  await bus.provideResource(rpcRk, (msg) => msg.body)
  await new Promise((r) => setTimeout(r, 150))

  const t1 = performance.now()
  const cpu1 = process.cpuUsage()
  const reqs: Promise<Buffer>[] = []
  for (let i = 0; i < N_RPC; i++) {
    reqs.push(
      bus.rpcClient(`re_bench_${uid}`, rpcRk, PAYLOAD, 'application/json', ContentEncoding.Null, 20_000, 32, DeliveryMode.Transient),
    )
  }
  await Promise.all(reqs)
  const rpcWallMs = performance.now() - t1
  const rpcCpu = process.cpuUsage(cpu1)
  const rpcCpuMs = (rpcCpu.user + rpcCpu.system) / 1000

  await bus.dispose()

  return {
    mode: useBatch ? 'batch' : 'single',
    pubsubRate: `${(N_PUBSUB / (psWallMs / 1000)).toFixed(1)} msg/s`,
    pubsubCpuMs: `${psCpuMs.toFixed(1)} ms`,
    rpcRate: `${(N_RPC / (rpcWallMs / 1000)).toFixed(1)} req/s`,
    rpcCpuMs: `${rpcCpuMs.toFixed(1)} ms`,
    rssMb: `${(process.memoryUsage().rss / (1024 * 1024)).toFixed(1)} MB`,
  }
}

async function main() {
  const rows = [await runBenchmark(false), await runBenchmark(true)]
  console.table(rows)
}

await main()
