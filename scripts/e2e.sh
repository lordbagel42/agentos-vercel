#!/usr/bin/env bash
# End-to-end checks against a deployment: ./scripts/e2e.sh https://agentos-vercel.vercel.app <vm-id>
set -euo pipefail
U=${1:-https://agentos-vercel.vercel.app}; VM=${2:-e2e-$(date +%s)}
A="authorization: Bearer $AGENTOS_API_TOKEN"; J='content-type: application/json'
ex() { curl -sS -m 800 -X POST "$U/vms/$VM/exec" -H "$A" -H "$J" -d "$1" | jq -c '{exitCode, stdout, stderr: (.stderr // "" | .[0:200]), gen, timings, error}'; }
echo "VM $VM"
echo "## software"; curl -sS -X PUT "$U/vms/$VM/software" -H "$A" -H "$J" -d '{"packages":["curl","git"]}' | jq -c .
echo "## network + git"; ex '{"command":"curl -sS -o /dev/null -w \"%{http_code}\\n\" https://example.com && cd /home/agentos && git clone -q --depth 1 https://github.com/lordbagel42/agent-tools && ls agent-tools | head -3"}'
echo "## 20 MB streamed write"; ex '{"command":"head -c 20000000 /dev/urandom > /home/agentos/rand.bin && sha256sum /home/agentos/rand.bin | tee /home/agentos/rand.sha"}'
echo "## read back (likely another instance)"; ex '{"command":"sha256sum -c /home/agentos/rand.sha && git -C /home/agentos/agent-tools log --oneline -1"}'
echo "## 4 concurrent writers (serialized by the lease)"
for i in 1 2 3 4; do ex "{\"command\":\"echo w$i >> /home/agentos/concurrent.txt\"}" & done; wait
ex '{"command":"sort /home/agentos/concurrent.txt | tr \"\\n\" \" \""}'
echo "## status"; curl -sS "$U/vms/$VM" -H "$A" | jq -c .
