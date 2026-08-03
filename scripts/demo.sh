#!/usr/bin/env bash
set -euo pipefail
SERVER="${1:-./build/RedWas}"
PASSWORD="${2:-secret123}"
PORT="${3:-6380}"
"$SERVER" --port "$PORT" --requirepass "$PASSWORD" --rdb-interval 0 > /tmp/redwas.log 2>&1 &
PID=$!
trap 'kill "$PID" 2>/dev/null || true' EXIT
sleep 1
redis-cli -p "$PORT" PING
redis-cli -p "$PORT" AUTH "$PASSWORD"
redis-cli -p "$PORT" SET demo value
redis-cli -p "$PORT" GET demo
redis-cli -p "$PORT" LPUSH demo-list one two
redis-cli -p "$PORT" LRANGE demo-list 0 -1
redis-cli -p "$PORT" ZADD demo-zset 1 alice 2 bob
redis-cli -p "$PORT" ZRANGE demo-zset 0 -1
printf 'MULTI\nINCR demo-counter\nEXEC\nQUIT\n' | redis-cli -p "$PORT" --raw
printf 'MULTI\nSET tx2 2\nDISCARD\nQUIT\n' | redis-cli -p "$PORT" --raw
