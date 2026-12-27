#!/usr/bin/env bash
# telemetry/log-alerts.yml against a local Loki (Docker): the ruler must load the file, and each
# alert's expression must fire on the crash lines and stay quiet on the others. Each case has its
# own unit label, and the expressions sum by unit.
#   bash telemetry/log-alerts.test.sh
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
tmp=$(mktemp -d)
name=zb-loki-test-$$
port=$((20000 + RANDOM % 20000))
cleanup() { docker rm -f "$name" >/dev/null 2>&1 || true; rm -rf "$tmp"; }
trap cleanup EXIT

mkdir -p "$tmp/rules/fake"
cp "$here/log-alerts.yml" "$tmp/rules/fake/"
cat > "$tmp/loki.yml" <<'EOF'
auth_enabled: false
server: { http_listen_port: 3100 }
common:
  path_prefix: /tmp/loki
  storage: { filesystem: { chunks_directory: /tmp/loki/chunks, rules_directory: /tmp/loki/rules } }
  replication_factor: 1
  ring: { kvstore: { store: inmemory } }
schema_config:
  configs: [{ from: 2024-01-01, store: tsdb, object_store: filesystem, schema: v13, index: { prefix: index_, period: 24h } }]
ruler:
  storage: { type: local, local: { directory: /rules } }
  rule_path: /tmp/loki/rules-temp
  enable_api: true
EOF
docker run -d --name "$name" -p "127.0.0.1:$port:3100" -v "$tmp/loki.yml:/etc/loki.yml:ro" -v "$tmp/rules:/rules:ro" \
  grafana/loki:3.5.0 -config.file=/etc/loki.yml >/dev/null
for _ in $(seq 1 60); do curl -sf "http://127.0.0.1:$port/ready" >/dev/null 2>&1 && break; sleep 1; done

python3 - "$port" "$here/log-alerts.yml" <<'EOF'
import json, re, sys, time, urllib.parse, urllib.request
port, rules = sys.argv[1], open(sys.argv[2]).read()
base = f"http://127.0.0.1:{port}"
# (service, unit, line, alerts?)
cases = [
    ("cdc-bridge", "panic.service", "thread 4021 panic: index out of bounds: index 5, len 3", True),
    ("cdc-bridge", "segv.service", "Segmentation fault at address 0x0", True),
    ("cdc-bridge", "mainerr.service", "error: ConnectionRefused", True),
    ("cdc-bridge", "timeout.service", "zebridge.service: Failed with result 'timeout'.", True),
    ("cdc-bridge", "oom.service", "zebridge.service: A process of this unit has been killed by the OOM killer.", True),
    ("cdc-bridge", "signal.service", "zebridge.service: Failed with result 'signal'.", True),
    ("cdc-bridge", "standby.service", "error: SlotHeldByAnother", False),
    ("cdc-bridge", "standbyexit.service", "zebridge.service: Failed with result 'exit-code'.", False),
    ("cdc-bridge", "scoped.service", "error(replication): 🔴 Failed to restart streaming: error.ConnectionResetByPeer", False),
    ("cdc-bridge", "info.service", "info(fleet): 12 devices online", False),
    ("nats-server", "natsfail.service", "nats.service: Failed with result 'exit-code'.", True),
    ("nats-server", "natspanic.service", "panic: runtime error: invalid memory address or nil pointer dereference", True),
    ("nats-server", "natserr.service", "[1234] 2026/12/27 10:00:00.000000 [ERR] 10.0.0.1:5000 - cid:7 - authentication error", False),
]
now = time.time_ns()
streams = [{"stream": {"service": s, "unit": u}, "values": [[str(now - 1_000_000_000), line]]} for s, u, line, _ in cases]
req = urllib.request.Request(f"{base}/loki/api/v1/push", json.dumps({"streams": streams}).encode(), {"Content-Type": "application/json"})
urllib.request.urlopen(req).read()
time.sleep(2)

exprs = dict(re.findall(r"- alert: (\w+)\n\s+expr: \|\n\s+(.+)\n", rules))
assert set(exprs) == {"ZeBridgeCrashed", "NatsServerCrashed"}, exprs.keys()
fired = {}
for name, expr in exprs.items():
    q = urllib.parse.urlencode({"query": expr, "time": str(now)})
    res = json.loads(urllib.request.urlopen(f"{base}/loki/api/v1/query?{q}").read())
    assert res["status"] == "success", res
    for r in res["data"]["result"]:
        fired[r["metric"]["unit"]] = name

failures = 0
for s, u, line, want in cases:
    got = u in fired
    ok = got == want
    failures += not ok
    print(f"{'ok ' if ok else 'BAD'} {'fires' if got else 'quiet'}  {s:11} {line[:70]}")

# the ruler loaded both rules from the file
groups = urllib.request.urlopen(f"{base}/loki/api/v1/rules").read().decode()
for name in exprs:
    loaded = f"alert: {name}" in groups
    failures += not loaded
    print(f"{'ok ' if loaded else 'BAD'} the ruler loaded {name}")
print("PASS" if failures == 0 else f"FAIL: {failures}")
sys.exit(1 if failures else 0)
EOF
