#!/usr/bin/env bash
# 不開瀏覽器也能切換情境並看 client 端統計：scripts/scenario.sh <baseline|taichung-burst|quota|budget|alias|stop> [秒數]
set -euo pipefail
name="${1:-baseline}"; secs="${2:-30}"
LOADGEN="${LOADGEN:-http://localhost:9000}"
curl -fsS -X POST "$LOADGEN/scenario/$name" >/dev/null
echo "scenario: $name"
[ "$name" = stop ] && exit 0
for ((i=5; i<=secs; i+=5)); do
  sleep 5
  curl -fsS "$LOADGEN/stats" | python3 -c '
import json,sys
d=json.load(sys.stdin)
print(f"--- {d[\"elapsed_s\"]}s")
for w in d["workloads"]:
    print(f"  {w[\"label\"]:<28} sent={w[\"sent\"]:<5} ok={w[\"ok\"]:<5} 429={w[\"http_429\"]:<5} 5xx={w[\"http_5xx\"]+w[\"net_err\"]:<3} mid={w[\"mid_stream_err\"]:<3} ttft={w[\"ttft_avg_ms\"]:.0f}ms")'
done
