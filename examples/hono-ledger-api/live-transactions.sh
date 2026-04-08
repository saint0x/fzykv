#!/usr/bin/env bash
set -euo pipefail

APP_BASE=${APP_BASE:-http://127.0.0.1:8080}
DB_BASE=${DB_BASE:-http://127.0.0.1:3200}
TX_COUNT=${TX_COUNT:-40}
AMOUNT=${AMOUNT:-7}
SLEEP_MS=${SLEEP_MS:-80}

stamp=$(date +%s)
A1=$((100000 + stamp % 100000))
A2=$((200000 + stamp % 100000))
T0=$((900000 + stamp % 100000))

echo "[live] app=$APP_BASE db=$DB_BASE tx_count=$TX_COUNT amount=$AMOUNT"

echo "[live] creating accounts: $A1 -> $A2"
curl -sS -X POST "$APP_BASE/accounts" \
  -H 'content-type: application/json' \
  -d "{\"account_id\":$A1,\"ledger_id\":1,\"currency\":840}" > /tmp/hono-live-a1.json
curl -sS -X POST "$APP_BASE/accounts" \
  -H 'content-type: application/json' \
  -d "{\"account_id\":$A2,\"ledger_id\":1,\"currency\":840}" > /tmp/hono-live-a2.json

echo "[live] streaming transfers..."
: > /tmp/hono-live-stats.jsonl
for ((i=0; i<TX_COUNT; i++)); do
  tid=$((T0 + i))
  curl -sS -X POST "$APP_BASE/transfers" \
    -H 'content-type: application/json' \
    -d "{\"transfer_id\":$tid,\"debit_account_id\":$A1,\"credit_account_id\":$A2,\"amount\":$AMOUNT}" > /tmp/hono-live-last-transfer.json

  # sample both app-level and db-level metrics
  app_stats=$(curl -sS "$APP_BASE/stats")
  db_metrics=$(curl -sS -X POST "$DB_BASE/v1/request" -H 'content-type: application/json' -d '{"Metrics":null}')
  printf '{"i":%d,"app_stats":%s,"db_metrics":%s}\n' "$i" "$app_stats" "$db_metrics" >> /tmp/hono-live-stats.jsonl

  sleep_secs=$(awk "BEGIN { printf \"%.3f\", ${SLEEP_MS}/1000 }")
  sleep "$sleep_secs"
done

echo "[live] fetching final state"
curl -sS "$APP_BASE/accounts/$A1" > /tmp/hono-live-final-a1.json
curl -sS "$APP_BASE/accounts/$A2" > /tmp/hono-live-final-a2.json
curl -sS "$APP_BASE/accounts/$A1/transfers?from_seq=0&limit=$TX_COUNT" > /tmp/hono-live-final-list.json
curl -sS -X POST "$DB_BASE/v1/request" -H 'content-type: application/json' -d '{"SnapshotInfo":null}' > /tmp/hono-live-final-snapshot.json

echo "--- /tmp/hono-live-final-a1.json"; cat /tmp/hono-live-final-a1.json; echo
echo "--- /tmp/hono-live-final-a2.json"; cat /tmp/hono-live-final-a2.json; echo
echo "--- /tmp/hono-live-final-snapshot.json"; cat /tmp/hono-live-final-snapshot.json; echo
echo "--- last stats sample"; tail -n 1 /tmp/hono-live-stats.jsonl; echo

echo "[live] outputs:"
echo "  /tmp/hono-live-stats.jsonl"
echo "  /tmp/hono-live-final-a1.json"
echo "  /tmp/hono-live-final-a2.json"
echo "  /tmp/hono-live-final-list.json"
echo "  /tmp/hono-live-final-snapshot.json"
