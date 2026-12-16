#!/usr/bin/env bash
# Sequential small requests against one VM: ./scripts/latency.sh <url> <vm-id> [count]
set -euo pipefail
U=${1:-https://agentos-vercel.vercel.app}; VM=${2:-lat-$(date +%s)}; N=${3:-8}
A="authorization: Bearer $AGENTOS_API_TOKEN"; J='content-type: application/json'
for i in $(seq 1 "$N"); do
	curl -sS -m 120 -o /tmp/latency.json -w "%{time_total}" -X POST "$U/vms/$VM/exec" -H "$A" -H "$J" -d "{\"command\":\"echo $i >> /home/agentos/n.txt; tail -c 20 /home/agentos/n.txt | tr '\\\\n' ' '\"}"
	echo " $(jq -c '{stdout, timings}' /tmp/latency.json)"
done
