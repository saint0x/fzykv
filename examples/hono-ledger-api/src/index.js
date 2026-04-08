import { Hono } from 'hono'
import { serve } from '@hono/node-server'

const app = new Hono()

const DB_BASE = process.env.FOZZY_DB_BASE_URL || 'http://127.0.0.1:3200'
const PORT = Number(process.env.PORT || 8080)

async function dbRequest(requestShape) {
  const res = await fetch(`${DB_BASE}/v1/request`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify(requestShape)
  })
  const body = await res.json()
  if (body.ApiError) {
    const err = body.ApiError
    throw new Error(`${err.code}: ${err.message}`)
  }
  if (body.Error) {
    throw new Error(body.Error)
  }
  return body
}

function u128Id(value) {
  const n = Number(value)
  if (!Number.isFinite(n) || n <= 0) {
    throw new Error('id must be positive integer')
  }
  return n
}

app.get('/health', async (c) => {
  const dbHealth = await fetch(`${DB_BASE}/health`).then((r) => r.json())
  return c.json({ ok: true, app: 'hono-ledger-api', db: dbHealth })
})

app.get('/stats', async (c) => {
  const [health, metrics, snapshot, slo] = await Promise.all([
    fetch(`${DB_BASE}/health`).then((r) => r.json()),
    dbRequest({ Metrics: null }),
    dbRequest({ SnapshotInfo: null }),
    dbRequest({ ReplicationSlo: null })
  ])
  return c.json({
    ok: true,
    app: 'hono-ledger-api',
    db_base: DB_BASE,
    health,
    metrics,
    snapshot,
    replication_slo: slo
  })
})

app.post('/accounts', async (c) => {
  const payload = await c.req.json()
  const rows = Array.isArray(payload) ? payload : [payload]
  const batch = rows.map((row) => ({
    account_id: u128Id(row.account_id),
    ledger_id: Number(row.ledger_id ?? 1),
    currency: Number(row.currency ?? 840),
    flags: Number(row.flags ?? 0),
    created_at: Number(row.created_at ?? Date.now()),
    user_data: Array(32).fill(0)
  }))
  const response = await dbRequest({ CreateAccounts: batch })
  return c.json(response, 201)
})

app.post('/transfers', async (c) => {
  const payload = await c.req.json()
  const rows = Array.isArray(payload) ? payload : [payload]
  const batch = rows.map((row) => ({
    transfer_id: u128Id(row.transfer_id),
    ledger_id: Number(row.ledger_id ?? 1),
    currency: Number(row.currency ?? 840),
    debit_account_id: u128Id(row.debit_account_id),
    credit_account_id: u128Id(row.credit_account_id),
    amount: Number(row.amount),
    flags: Number(row.flags ?? 0),
    client_ts: Number(row.client_ts ?? Date.now()),
    reservation_ttl_seq: Number(row.reservation_ttl_seq ?? 0),
    user_data: Array(32).fill(0)
  }))
  const response = await dbRequest({ CreateTransfers: batch })
  return c.json(response, 201)
})

app.get('/accounts/:id', async (c) => {
  const accountId = u128Id(c.req.param('id'))
  const response = await dbRequest({ GetAccount: accountId })
  return c.json(response)
})

app.get('/transfers/:id', async (c) => {
  const transferId = u128Id(c.req.param('id'))
  const response = await dbRequest({ GetTransfer: transferId })
  return c.json(response)
})

app.get('/accounts/:id/transfers', async (c) => {
  const accountId = u128Id(c.req.param('id'))
  const fromSeq = Number(c.req.query('from_seq') ?? 0)
  const limit = Number(c.req.query('limit') ?? 50)
  const response = await dbRequest({
    ListTransfersByAccount: {
      account_id: accountId,
      from_seq: fromSeq,
      limit
    }
  })
  return c.json(response)
})

app.onError((err, c) => c.json({ ok: false, error: err.message }, 500))

serve({
  fetch: app.fetch,
  port: PORT
}, (info) => {
  console.log(`hono-ledger-api listening on :${info.port}`)
  console.log(`proxying fozzy db at ${DB_BASE}`)
})
