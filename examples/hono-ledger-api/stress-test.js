import fs from 'node:fs'

const APP_BASE = process.env.APP_BASE || 'http://127.0.0.1:8080'
const DB_BASE = process.env.DB_BASE || 'http://127.0.0.1:3200'
const WORKERS = Number(process.env.WORKERS || 8)
const TX_PER_WORKER = Number(process.env.TX_PER_WORKER || 200)
const AMOUNT = Number(process.env.AMOUNT || 5)
const SAMPLE_INTERVAL_MS = Number(process.env.SAMPLE_INTERVAL_MS || 500)

function nowMs() {
  return Date.now()
}

function percentile(sorted, p) {
  if (sorted.length === 0) return 0
  const idx = Math.floor((sorted.length - 1) * p)
  return sorted[idx]
}

async function postJson(url, body) {
  const started = nowMs()
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(body)
  })
  const json = await res.json()
  const elapsedMs = nowMs() - started
  return { json, elapsedMs, status: res.status }
}

async function getJson(url) {
  const started = nowMs()
  const res = await fetch(url)
  const json = await res.json()
  const elapsedMs = nowMs() - started
  return { json, elapsedMs, status: res.status }
}

async function createAccount(accountId) {
  const payload = { account_id: accountId, ledger_id: 1, currency: 840 }
  const r = await postJson(`${APP_BASE}/accounts`, payload)
  if (!r.json.Commit && !(r.json.ok === false && r.json.error)) {
    throw new Error(`unexpected account response: ${JSON.stringify(r.json)}`)
  }
}

async function createTransfer(transferId, debit, credit, amount) {
  const payload = {
    transfer_id: transferId,
    debit_account_id: debit,
    credit_account_id: credit,
    amount
  }
  return postJson(`${APP_BASE}/transfers`, payload)
}

async function main() {
  const startedAt = nowMs()
  const base = startedAt % 1_000_000
  const accountPairs = []
  for (let w = 0; w < WORKERS; w++) {
    accountPairs.push({
      debit: 100_000_000 + base + w * 2,
      credit: 100_000_000 + base + w * 2 + 1
    })
  }

  // Setup accounts
  for (const p of accountPairs) {
    await createAccount(p.debit)
    await createAccount(p.credit)
  }

  let stopSampling = false
  const samples = []
  const sampler = (async () => {
    while (!stopSampling) {
      try {
        const [stats, metrics] = await Promise.all([
          getJson(`${APP_BASE}/stats`),
          postJson(`${DB_BASE}/v1/request`, { Metrics: null })
        ])
        samples.push({
          ts_ms: nowMs(),
          app_stats: stats.json,
          db_metrics: metrics.json,
          app_stats_ms: stats.elapsedMs,
          db_metrics_ms: metrics.elapsedMs
        })
      } catch (e) {
        samples.push({ ts_ms: nowMs(), sample_error: String(e) })
      }
      await new Promise((r) => setTimeout(r, SAMPLE_INTERVAL_MS))
    }
  })()

  const latenciesMs = []
  let failures = 0
  let success = 0

  const workers = accountPairs.map((pair, w) => (async () => {
    for (let i = 0; i < TX_PER_WORKER; i++) {
      const transferId = 900_000_000 + base + w * 1_000_000 + i
      try {
        const r = await createTransfer(transferId, pair.debit, pair.credit, AMOUNT)
        latenciesMs.push(r.elapsedMs)
        if (r.json.Commit) {
          success += 1
        } else {
          failures += 1
        }
      } catch {
        failures += 1
      }
    }
  })())

  await Promise.all(workers)
  stopSampling = true
  await sampler

  const endedAt = nowMs()
  const elapsedSec = Math.max((endedAt - startedAt) / 1000, 0.001)
  const sorted = [...latenciesMs].sort((a, b) => a - b)
  const total = WORKERS * TX_PER_WORKER

  const finalSnapshot = await postJson(`${DB_BASE}/v1/request`, { SnapshotInfo: null })
  const finalMetrics = await postJson(`${DB_BASE}/v1/request`, { Metrics: null })

  const report = {
    started_at_ms: startedAt,
    ended_at_ms: endedAt,
    duration_ms: endedAt - startedAt,
    config: {
      app_base: APP_BASE,
      db_base: DB_BASE,
      workers: WORKERS,
      tx_per_worker: TX_PER_WORKER,
      amount: AMOUNT,
      sample_interval_ms: SAMPLE_INTERVAL_MS
    },
    tx: {
      target: total,
      success,
      failures,
      throughput_tps: Number((success / elapsedSec).toFixed(2))
    },
    client_latency_ms: {
      p50: percentile(sorted, 0.50),
      p95: percentile(sorted, 0.95),
      p99: percentile(sorted, 0.99),
      max: sorted.length ? sorted[sorted.length - 1] : 0
    },
    final_snapshot: finalSnapshot.json,
    final_metrics: finalMetrics.json,
    samples_collected: samples.length
  }

  const outPath = `/tmp/hono-stress-report-${startedAt}.json`
  fs.writeFileSync(outPath, JSON.stringify({ report, samples }, null, 2))

  console.log(JSON.stringify({ out_path: outPath, report }, null, 2))
}

main().catch((err) => {
  console.error(err)
  process.exit(1)
})
