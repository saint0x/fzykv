# Hono Ledger API Example

This example runs a small Hono HTTP server that calls FozzyLedgerDB over its HTTP API (`/v1/request`).

## Start DB

```bash
cargo run -p cli -- --dir /tmp/fozzy-live serve-api --tcp-addr 127.0.0.1:3100 --http-addr 127.0.0.1:3200
```

## Start Hono API

```bash
cd examples/hono-ledger-api
npm install
FOZZY_DB_BASE_URL=http://127.0.0.1:3200 PORT=8080 npm start
```

## Test via curl

```bash
curl -s http://127.0.0.1:8080/health | jq

curl -s -X POST http://127.0.0.1:8080/accounts \
  -H 'content-type: application/json' \
  -d '{"account_id":1001,"ledger_id":1,"currency":840}' | jq

curl -s -X POST http://127.0.0.1:8080/accounts \
  -H 'content-type: application/json' \
  -d '{"account_id":2001,"ledger_id":1,"currency":840}' | jq

curl -s -X POST http://127.0.0.1:8080/transfers \
  -H 'content-type: application/json' \
  -d '{"transfer_id":9001,"debit_account_id":1001,"credit_account_id":2001,"amount":50}' | jq

curl -s http://127.0.0.1:8080/accounts/1001 | jq
curl -s http://127.0.0.1:8080/accounts/2001 | jq
curl -s http://127.0.0.1:8080/transfers/9001 | jq
```

Stats view:

```bash
curl -s http://127.0.0.1:8080/stats | jq
curl -s -X POST http://127.0.0.1:3200/v1/request -H 'content-type: application/json' -d '{"Metrics":null}' | jq
```

Run live traffic + metrics sampler:

```bash
cd examples/hono-ledger-api
APP_BASE=http://127.0.0.1:8080 DB_BASE=http://127.0.0.1:3200 TX_COUNT=50 ./live-transactions.sh
```

Run concurrent stress:

```bash
cd examples/hono-ledger-api
WORKERS=16 TX_PER_WORKER=500 AMOUNT=4 SAMPLE_INTERVAL_MS=250 node stress-test.js > /tmp/stress-p1.json
WORKERS=24 TX_PER_WORKER=800 AMOUNT=4 SAMPLE_INTERVAL_MS=300 node stress-test.js > /tmp/stress-p2.json
WORKERS=32 TX_PER_WORKER=1000 AMOUNT=5 SAMPLE_INTERVAL_MS=350 node stress-test.js > /tmp/stress-p3.json
```

Summarize stress outputs:

```bash
node -e "const fs=require('fs');const files=['/tmp/stress-p1.json','/tmp/stress-p2.json','/tmp/stress-p3.json'];const out=files.map(f=>{const j=JSON.parse(fs.readFileSync(f,'utf8'));const r=j.report,m=r.final_metrics.Metrics;return {profile:f.split('/').pop().replace('.json',''),target_tx:r.tx.target,success:r.tx.success,failures:r.tx.failures,duration_ms:r.duration_ms,throughput_tps:r.tx.throughput_tps,client_p50_ms:r.client_latency_ms.p50,client_p95_ms:r.client_latency_ms.p95,client_p99_ms:r.client_latency_ms.p99,db_p99_us:m.p99_commit_us,db_p999_us:m.p999_commit_us,queue_full:m.queue_full}});console.log(JSON.stringify(out,null,2));"
```

## Optional Internet Exposure

If `cloudflared` is installed:

```bash
cloudflared tunnel --url http://127.0.0.1:8080
```

It prints a public `https://*.trycloudflare.com` URL.
