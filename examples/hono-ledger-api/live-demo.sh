#!/usr/bin/env bash
set -euo pipefail

DB_DIR=${DB_DIR:-/tmp/fozzy-live}
DB_TCP=${DB_TCP:-127.0.0.1:3100}
DB_HTTP=${DB_HTTP:-127.0.0.1:3200}
APP_PORT=${APP_PORT:-8080}

mkdir -p "$DB_DIR"

echo "[1/4] Starting Fozzy DB API on $DB_HTTP"
nohup cargo run -p cli -- --dir "$DB_DIR" serve-api --tcp-addr "$DB_TCP" --http-addr "$DB_HTTP" > /tmp/fozzy-db.log 2>&1 &
echo $! > /tmp/fozzy-db.pid
sleep 2

echo "[2/4] Starting Hono API on :$APP_PORT"
nohup env FOZZY_DB_BASE_URL="http://$DB_HTTP" PORT="$APP_PORT" node src/index.js > /tmp/hono-ledger.log 2>&1 &
echo $! > /tmp/hono-ledger.pid
sleep 2

echo "[3/5] Running sample writes/reads"
curl -s http://127.0.0.1:$APP_PORT/health
curl -s -X POST http://127.0.0.1:$APP_PORT/accounts -H 'content-type: application/json' -d '{"account_id":1001,"ledger_id":1,"currency":840}'
curl -s -X POST http://127.0.0.1:$APP_PORT/accounts -H 'content-type: application/json' -d '{"account_id":2001,"ledger_id":1,"currency":840}'
curl -s -X POST http://127.0.0.1:$APP_PORT/transfers -H 'content-type: application/json' -d '{"transfer_id":9001,"debit_account_id":1001,"credit_account_id":2001,"amount":50}'
curl -s http://127.0.0.1:$APP_PORT/accounts/1001
curl -s http://127.0.0.1:$APP_PORT/accounts/2001
curl -s http://127.0.0.1:$APP_PORT/transfers/9001

echo "[4/5] Running live transaction script with metrics sampling"
./live-transactions.sh || true

echo "[5/5] Optional public tunnel"
if command -v cloudflared >/dev/null 2>&1; then
  nohup cloudflared tunnel --url "http://127.0.0.1:$APP_PORT" --no-autoupdate > /tmp/cloudflared-hono.log 2>&1 &
  echo $! > /tmp/cloudflared-hono.pid
  sleep 4
  URL=$(rg -o "https://[-a-zA-Z0-9]+\\.trycloudflare\\.com" /tmp/cloudflared-hono.log | head -n 1 || true)
  echo "Public URL: ${URL:-unavailable-yet}"
fi

echo "Done. Logs: /tmp/fozzy-db.log /tmp/hono-ledger.log"
