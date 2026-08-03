#!/usr/bin/env bash
set -euo pipefail
HOST="${1:-127.0.0.1}"
PORT="${2:-6379}"
redis-benchmark -h "$HOST" -p "$PORT" -n 10000 -t ping,set,get,lpush -P 16
redis-benchmark -h "$HOST" -p "$PORT" -n 10000 -r 1000 --csv > benchmark.csv
