#!/bin/sh
# From the Mac: the whole hub on three machines, to lose any one of them under load. On each: one NATS member, etcd and
# PostgreSQL under Patroni (ha.sh). n1 and n3 also run a bridge (one works, one waits), admission and a sweeper; n2 runs
# the clients, and its PostgreSQL never becomes the primary. Never a hub in use.
#
#   export HUB=debian@... GEN=debian@... STANDBY=debian@...    # n1, n2, n3
#   storm/three.sh setup                 # ⚠️ everything on the three starts again EMPTY
#   storm/three.sh tenants 50 4          # that many tenants, devices in each, enrolled on n2
#   storm/three.sh status
#   storm/three.sh try 2000 60 kill nats n2     # writes at that rate for 60 s, the command after 20 s, then the checks
#   storm/three.sh try 2000 60 crash            # the machine with the working bridge (or: crash n2), back after 40 s
#   storm/three.sh try 2000 60 stop nats n2     # a clean stop, as for maintenance
#   storm/three.sh leads                        # the NATS member that leads the clients' writes
#   storm/three.sh start n1                     # a machine left down
#   storm/three.sh try 2000 60 switch           # a planned change of primary, as for maintenance
#   storm/three.sh cut n3 n1                    # n3 stops hearing the NATS of n1 for 60 s, and nothing else
#   storm/three.sh build ../checkout try1       # that checkout's bridge and sweeper, built on n2, run by n1 and n3
#   storm/three.sh use 0.3.16                   # back to a release, or to an earlier trial
#   echo 'SELECT ...' | storm/three.sh sql
#
# `crash`: a rented machine loses its power (sysrq); an OrbStack one loses its network, then is stopped: it shares its
# kernel with the others, so it says nothing about what a real crash leaves on a disk.
# LATE=3    with try: each parent leaves 3 s after its child, so thousands of writes wait on the hub when the command comes
# VERSION   the release (default: this checkout's)
set -eu
H=$(cd "$(dirname "$0")" && pwd)
: "${HUB:?n1, user@address}" "${GEN:?n2, user@address}" "${STANDBY:?n3, user@address}"
for m in "$HUB" "$GEN" "$STANDBY"; do case ${m#*@} in 141.95.95.12) echo "that is the hub in use" >&2; exit 1 ;; esac; done
VERSION=${VERSION:-$(python3 "$H/../scripts/version.py" show | grep -oE '[0-9]+\.[0-9]+\.[0-9]+' | head -1)}
at() { m=$1; shift; ssh -o BatchMode=yes -o ConnectTimeout=5 -o ServerAliveInterval=5 -o ServerAliveCountMax=3 "$m" "$@"; }
machine() { case $1 in n1) echo "$HUB" ;; n2) echo "$GEN" ;; n3) echo "$STANDBY" ;; *) echo "n1, n2 or n3, not $1" >&2; exit 1 ;; esac; }
dc='cd ~/three && sudo docker compose --profile bridge'
# inside the primary's own container, whichever machine has it
sql() {
  for m in "$HUB" "$STANDBY"; do
    [ "$(at "$m" 'curl -s -m 2 -o /dev/null -w "%{http_code}" "http://$(grep ^ME= ~/ha/.env | cut -d= -f2):8008/primary"' </dev/null || true)" = 200 ] || continue
    at "$m" "sudo docker exec -i -e PGOPTIONS='-c client_min_messages=warning' ha-patroni-1 psql -U postgres -d ${DB:-zebridge} -X -q -At -v ON_ERROR_STOP=1 $*"; return
  done
  echo "no primary" >&2; return 1
}
metrics() { at "$(machine "$1")" "curl -s -m 2 http://$(ip "$1"):27434/metrics" </dev/null 2>/dev/null || true; }
ip() { echo "10.77.0.${1#n}"; }
working() { for n in n1 n3; do if metrics $n | grep -q '^bridge_slot_active 1'; then echo $n; return; fi; done; echo none; }
# after a start it says so only at its next measure, up to 15 s later
settled() { i=0; until w=$(working); [ "$w" != none ] || [ $i -ge 30 ]; do i=$((i + 1)); sleep 2; done; [ "$w" != none ] && echo "$w" || { echo "no bridge works" >&2; return 1; }; }
ready() { # MACHINE PATTERN SECONDS
  i=0; until metrics "$1" | grep -q "$2"; do i=$((i + 1)); [ $i -lt "$3" ] || { echo "$1: no '$2' after $3 s" >&2; return 1; }; sleep 1; done
}

case ${1:?setup, tenants, status, try, kill, stop, leads, crash, start, switch, cut, build, use or sql} in
setup)
  for n in n1 n2 n3; do at "$(machine $n)" 'test -d ~/three && cd ~/three && sudo docker compose --profile bridge down -v 2>&1 | tail -1; sudo rm -rf ~/three; mkdir -m 700 ~/three'; done
  "$H/ha.sh" machines
  # One operator for the three: made on n1, copied through this pipe. operator.store stays on n1.
  at "$HUB" "cd ~/three && umask 077 && mkdir etc && sudo docker run --rm --user root --entrypoint bridge -v ~/three/etc:/etc/zebridge ghcr.io/ndrean/zebridge:$VERSION --init-nats operator --dir /etc/zebridge >/dev/null 2>&1
    openssl rand -hex 24 > route
    grep -q ^ZB_READER_PASSWORD= ~/zebridge/.env || for v in READER WRITER; do echo \"ZB_\${v}_PASSWORD=\$(openssl rand -hex 24)\" >> ~/zebridge/.env; done; grep ^ZB_ ~/zebridge/.env > pw"
  for m in "$GEN" "$STANDBY"; do at "$HUB" 'cd ~/three && sudo tar c --exclude=operator.store etc route pw' | at "$m" 'cd ~/three && sudo tar xp'; done
  for n in n1 n2 n3; do
    m=$(machine $n); scp -q "$H/three/compose.yml" "$H/three/bridge.sh" "$H/ha/haproxy.cfg" "$m:three/"
    at "$m" "sudo sh -s $n $VERSION" <<'EOF'
set -eu; umask 077; cd "$(eval echo ~$SUDO_USER)/three"; ME=10.77.0.${1#n}; . ./pw; R=$(cat route)
sed -i 's/bind :5432/bind 127.0.0.1:6432/' haproxy.cfg
all=""; first="nats://$ME:4222"; routes=""
for i in 1 2 3; do a=10.77.0.$i; all="$all,nats://$a:4222"; [ $a = $ME ] || first="$first,nats://$a:4222"; routes="$routes \"nats-route://route:$R@$a:6222\","; done
# ping_interval: a machine that vanishes closes no connection, and by default (2 min, twice) the others go on sending it a
# share of the requests: the bridge that took over lost 25 s to them.
{ sed -e "s/^port: 4222/listen: \"$ME:4222\"/" -e 's/^http_port: .*/http: "127.0.0.1:8222"/' -e "s/^  port: 8080/  listen: \"$ME:8080\"/" etc/nats-server.conf
  printf 'server_name: %s\nmax_connections: 100000\ncluster {\n  name: zbc\n  listen: "%s:6222"\n  no_advertise: true\n  ping_interval: "2s"\n  ping_max: 2\n  authorization { user: route, password: "%s" }\n  routes: [%s ]\n}\n' "$1" "$ME" "$R" "$routes"
} > etc/run.conf
sed -i "s|^NATS_URL=.*|NATS_URL=$first|" etc/.env.nats
cat > .env <<ENV
ZB_VERSION=$2
DATABASE_READER_URL=postgres://zb_reader:$ZB_READER_PASSWORD@127.0.0.1:6432/zebridge
DATABASE_WRITER_URL=postgres://zb_writer:$ZB_WRITER_PASSWORD@127.0.0.1:6432/zebridge
BRIDGE_CDC_PUBLICATION=zb_pub
BRIDGE_CDC_SLOT=zb_slot
GENERATIONS_ENABLED=1
NATS_REPLICAS=3
NATS_ACCOUNT_CONF=/etc/zebridge/nats-server.conf
MUTATION_ADMISSION=1
BRIDGE_BIND=$ME
BASE_BUF=12
ENROLL_NATS_URL=${all#,}
CDC_MAX_BYTES=16777216
READINGS_MAX_BYTES=8388608
MUTATION_RATE_PER_PRINCIPAL=1000
MUTATION_RATE_BURST=2000
ENV
rm pw route; mkdir -p etc/nats-data; chown -R 999:999 etc; chown "$SUDO_USER" .env compose.yml haproxy.cfg
EOF
    at "$m" 'cd ~/three && sudo docker compose up -d --quiet-pull nats 2>&1 | tail -1'
  done
  for n in n1 n2 n3; do at "$(machine $n)" 'n=0; until curl -s -m 2 http://127.0.0.1:8222/healthz | grep -q "\"ok\""; do n=$((n + 1)); [ $n -lt 60 ] || { echo "NATS is not healthy" >&2; exit 1; }; sleep 1; done'; done
  echo "CREATE DATABASE zebridge" | DB=postgres sql
  # the SQL holds the two passwords: a pipe, no file
  at "$HUB" "$dc run --rm --no-deps -T --entrypoint bridge bridge --init-sql 2>/dev/null" | sql >/dev/null
  echo "SELECT pg_create_logical_replication_slot('zb_slot', 'pgoutput', false, false, true)" | sql >/dev/null   # failover => true: ha.sh says why
  for m in "$HUB" "$STANDBY"; do at "$m" "$dc up -d --quiet-pull 2>&1 | tail -1"; [ "$m" = "$STANDBY" ] || ready n1 '^bridge_slot_active 1' 90; done
  sql -v pub=zb_pub -v tenant=ramp -v rows=1000 < "$H/setup.sql" >/dev/null
  echo "ALTER TABLE storm_items ADD COLUMN IF NOT EXISTS parent text REFERENCES storm_items" | sql   # send.py --ordered
  "$0" status
  ;;
tenants)
  T=${2:?how many} D=${3:-2}
  b=$(settled)
  echo "INSERT INTO storm_items (id, tenant_id, note) SELECT format('ramp-%s-%s', lpad(t::text, 4, '0'), i), 'ramp-' || lpad(t::text, 4, '0'), 'n' || i
    FROM generate_series(0, $T - 1) AS t, generate_series(1, 10) AS i ON CONFLICT (id) DO NOTHING" | sql
  at "$GEN" 'mkdir -p ramp && chmod 700 ramp'
  scp -q "$H/storm.py" "$H/soak.py" "$H/follow.py" "$H/send.py" "$H/../scripts/bench/ingress_load.py" "$GEN:ramp/"
  at "$GEN" "cd ramp && rm -rf ids && { [ -x venv/bin/python ] || python3 -m venv venv; } && venv/bin/pip install -q zebridge==$VERSION nats-py nkeys msgpack"
  echo "SELECT zebridge_invite('t$T-$(date +%s)-' || lpad(i::text, 5, '0'), 'ramp-' || lpad((i % $T)::text, 4, '0'), interval '1 day') FROM generate_series(0, $D * $T - 1) AS i" | sql |
    at "$GEN" "cd ramp && umask 077 && venv/bin/python storm.py enroll /dev/stdin ids --bridge http://$(ip "$b"):27434 --parallel 8" | tail -2
  ;;
status)
  "$H/ha.sh" status
  for n in n1 n2 n3; do
    at "$(machine $n)" "echo \"$n nats: \$(curl -s -m 2 http://127.0.0.1:8222/healthz) \$(curl -s -m 2 http://127.0.0.1:8222/varz | python3 -I -c 'import json,sys; d=json.load(sys.stdin); print(d[\"routes\"], \"routes,\", d[\"connections\"], \"clients,\", d[\"mem\"] >> 20, \"MB, leader\", d[\"jetstream\"].get(\"meta\", {}).get(\"leader\"))')\"; $dc ps -a --format '{{.Service}} {{.Status}}' | paste -sd, -" || echo "$n does not answer"
  done
  echo "the working bridge: $(working)"
  ;;
kill) # SERVICE MACHINE: SIGKILL, Docker starts it again
  m=$(machine "${3:?n1, n2 or n3}")
  case ${2:?nats or bridge} in nats) x=nats-server ;; bridge) x=bridge ;; *) echo "nats or bridge" >&2; exit 1 ;; esac
  # the admission service is the same program: only the one without --mutation-ingress
  at "$m" "date -u +%T; for p in \$(pgrep -x $x); do tr '\\0' ' ' < /proc/\$p/cmdline | grep -q -- --mutation-ingress || sudo kill -9 \$p; done"
  ;;
stop) # SERVICE MACHINE: a clean stop, as for maintenance, and back after 20 s
  at "$(machine "${3:?n1, n2 or n3}")" "date -u +%T; $dc stop -t 60 ${2:?nats or bridge} >/dev/null 2>&1; date -u +%T; sleep 20; $dc start $2 >/dev/null 2>&1" ;;
leads) # the member that leads the clients' writes: its loss stops them until NATS has chosen another
  at "$HUB" 'curl -s "http://127.0.0.1:8222/jsz?streams=1&accounts=1"' | python3 -I -c 'import json,sys; print(next(s["cluster"].get("leader") for a in json.load(sys.stdin)["account_details"] for s in a["stream_detail"] if s["name"] == "MUTATIONS"))' ;;
crash) # [MACHINE]
  n=${2:-$(working)}; m=$(machine "$n"); echo "$(date -u +%T) $n goes down"
  if at "$m" 'systemd-detect-virt -cq'; then
    o=$(at "$m" hostname)
    at "$m" "sudo systemd-run -q --collect sh -c 'sleep 1; ip link set eth0 down'"; sleep 2; orb stop -f "$o"
    [ -n "${STAY_DOWN:-}" ] || { sleep "${DOWN:-40}"; "$0" start "$n"; }
  else
    at "$m" 'sudo sh -c "echo 1 > /proc/sys/kernel/sysrq; echo b > /proc/sysrq-trigger"' || true   # it starts again by itself
  fi
  ;;
start)
  n=${2:?n1, n2 or n3}; i=${n#n}; orb start "zbha$i"; echo "$(date -u +%T) $n starts again" ;;
switch) # the primary to the other machine that runs a bridge. The bridges stop first, the spare before the other: PostgreSQL
  # does not stop before its readers have confirmed everything, and a bridge confirms 15 s late (CONFIRM_HOLD_MS)
  for n in n1 n3; do [ "$(at "$(machine $n)" "curl -s -m 2 -o /dev/null -w '%{http_code}' http://$(ip $n):8008/primary" </dev/null || true)" != 200 ] || was=$n; done
  to=n1; [ "${was:?no primary}" != n1 ] || to=n3; echo "$(date -u +%T) primary: from $was to $to"
  b=$(working); for n in n1 n3; do [ $n = "$b" ] || at "$(machine $n)" "$dc stop -t 60 bridge >/dev/null 2>&1"; done
  [ "$b" = none ] || at "$(machine "$b")" "$dc stop -t 60 bridge >/dev/null 2>&1"; echo "$(date -u +%T) the bridges are stopped"
  at "$(machine $was)" "sudo docker exec ha-patroni-1 patronictl switchover zb --primary $was --candidate $to --force 2>&1 | grep -iE 'success|failed|error'" || true
  for n in $to $was; do at "$(machine $n)" "$dc start bridge >/dev/null 2>&1"; done; echo "$(date -u +%T) the bridges start" ;;
cut) # MACHINE, the one it no longer hears: its bridge's connection stays open and says nothing, as with a machine that vanished
  a="-j DROP"; t=$(ip "${3:?n1, n2 or n3}"); echo "$(date -u +%T) $2 no longer hears the NATS of $3"
  at "$(machine "${2:?n1, n2 or n3}")" "sudo iptables -I OUTPUT -d $t -p tcp --dport 4222 $a; sudo iptables -I INPUT -s $t -p tcp --sport 4222 $a; sleep ${DOWN:-60}
    sudo iptables -D OUTPUT -d $t -p tcp --dport 4222 $a; sudo iptables -D INPUT -s $t -p tcp --sport 4222 $a"
  echo "$(date -u +%T) it hears it again" ;;
build) # CHECKOUT TAG
  d=${2:?a checkout} t=${3:?a tag, such as try1}
  at "$GEN" 'rm -rf trial && mkdir trial'
  scp -q "$H/three/trial.Dockerfile" "$GEN:trial.Dockerfile"
  (cd "$d" && git ls-files --recurse-submodules build.zig build.zig.zon src nats.zig '*.sql' grammar.json | COPYFILE_DISABLE=1 tar cz --no-xattrs -T -) | at "$GEN" 'tar xz -C trial'
  at "$GEN" 'sudo docker build -q --target binaries -o type=local,dest=trial-out -f trial.Dockerfile trial'
  for m in "$HUB" "$STANDBY"; do
    at "$GEN" 'sudo tar cz -C trial-out bridge bridge_sweeper' | at "$m" "rm -rf trial && mkdir trial && cd trial && tar xz && printf 'FROM ghcr.io/ndrean/zebridge:$VERSION\nCOPY bridge bridge_sweeper /usr/bin/\n' > Dockerfile && sudo docker build -q -t ghcr.io/ndrean/zebridge:$t ."
  done
  "$0" use "$t"
  ;;
use) # VERSION or TAG
  for m in "$HUB" "$STANDBY"; do at "$m" "sed -i 's/^ZB_VERSION=.*/ZB_VERSION=${2:?a version or a tag}/' ~/three/.env"; done
  at "$HUB" "$dc run --rm --no-deps -T --entrypoint bridge bridge --init-sql 2>/dev/null" | sql >/dev/null   # its own, before it starts
  for m in "$HUB" "$STANDBY"; do at "$m" "$dc up -d 2>&1 | tail -1"; done ;;
try)
  R=${2:?writes a second} S=${3:?seconds}; shift 3
  c=$(echo "SELECT count(DISTINCT tenant_id) - 1 FROM storm_items" | sql); before=$(settled)
  since=$(echo "SELECT now()" | sql); old=$(echo "SELECT count(*) FROM zebridge_private.mutation_parked" | sql)   # left by an earlier run
  echo "$c tenants, $R writes/s for $S s, the working bridge: $before"
  out=$(mktemp); watch=$(mktemp); trap 'rm -f "$out" "$watch"; kill $w 2>/dev/null || true' EXIT
  at "$GEN" "cd ramp && ulimit -n 65536 && exec venv/bin/python send.py ids --rate $R --seconds $S --tenants $c --processes ${P:-4} --resend 5 --ordered --late-parent ${LATE:-0} --keep-on" > "$out" 2>&1 & p=$!
  # a line each time another machine's bridge works, or none does
  (was=$before; while :; do n=$(working); [ "$n" = "$was" ] || echo "$(date -u +%T) the working bridge: $was, then $n"; was=$n; sleep 1; done) & w=$!
  sleep 20; [ "${LATE:-0}" = 0 ] || echo "SELECT count(*) - $old || ' writes wait for their parent now' FROM zebridge_private.mutation_parked" | sql
  [ $# = 0 ] || "$0" "$@"
  wait $p || true; cat "$out"
  n=0; while [ "$(echo "SELECT count(*) FROM zebridge_private.mutation_parked" | sql)" -gt "$old" ] && [ $n -lt 60 ]; do n=$((n + 1)); sleep 2; done
  echo "SELECT format('in PostgreSQL: %s rows, %s still waiting, %s children without their parent', count(*) FILTER (WHERE id LIKE 's-%'),
      (SELECT count(*) - $old FROM zebridge_private.mutation_parked), count(*) FILTER (WHERE id LIKE 's-%-c' AND NOT EXISTS (SELECT 1 FROM storm_items p WHERE p.id = left(i.id, -2))))
    FROM storm_items i WHERE updated_at > '$since'" | sql
  # when writes really went in: the senders' own delays before sending again hide it
  echo "SELECT format('no write went in from %s, for %s s', to_char(was, 'HH24:MI:SS'), round(extract(epoch FROM at - was), 1))
    FROM (SELECT claimed_at AS at, lag(claimed_at) OVER (ORDER BY claimed_at) AS was FROM zebridge_private.receipts WHERE claimed_at > '$since') x WHERE at - was > interval '1 s' ORDER BY was" | sql
  ;;
sql) sql ;;
*) echo "setup, tenants, status, try, kill, stop, leads, crash, start, switch, cut, build, use or sql" >&2; exit 1 ;;
esac
