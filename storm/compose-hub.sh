#!/bin/sh
# From the Mac: a throwaway hub on a rented machine (HUB), PostgreSQL included, installed as deploy/compose/README.md
# says, for ramp.sh to load. Debian or Ubuntu, sudo without a password. Never a hub in use.
#
#   export HUB=debian@1.2.3.4
#   ACME_EMAIL=you@example.com storm/compose-hub.sh setup   # Docker, the release's files, the stack, the ramp's table
#   storm/compose-hub.sh invites 4000                       # into storm/ramp-codes.txt
#   storm/compose-hub.sh tenants 2000                       # instead of invites: that many tenants, a writer and a reader in each
#   storm/compose-hub.sh sync 10 30                         # nats-server flushes every 10 s, the bridge confirms after 30
#   storm/compose-hub.sh flush 120                          # how long the disk flushes take, for 120 s
#   storm/compose-hub.sh restart nats|bridge                # a clean restart, timed
#   storm/compose-hub.sh distance 30                        # PostgreSQL 30 ms away (0: near again)
#   storm/compose-hub.sh kill nats|postgres|bridge          # SIGKILL, as a crash: Docker starts it again
#   storm/compose-hub.sh crash                              # the machine, at once: nothing is flushed to disk
#   echo 'SELECT ...' | storm/compose-hub.sh sql              # as its administrator
#   storm/compose-hub.sh status
#
# SUFFIX   the names are bridge$SUFFIX, ws$SUFFIX and nats$SUFFIX (default -test.zebridge.eu), pointing at HUB
# VERSION  the release (default: this checkout's)
set -eu
H=$(cd "$(dirname "$0")" && pwd)
: "${HUB:?the test hub, user@address}"
case ${HUB#*@} in 141.95.95.12) echo "that is the hub in use" >&2; exit 1 ;; esac
SUFFIX=${SUFFIX:--test.zebridge.eu}
VERSION=${VERSION:-$(python3 "$H/../scripts/version.py" show | grep -oE '[0-9]+\.[0-9]+\.[0-9]+' | head -1)}
on() { ssh -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=10 "$HUB" "$@"; }
dc='cd ~/zebridge && sudo docker compose'
sql() { on "$dc exec -T postgres psql -U postgres -d zebridge -X -q -v ON_ERROR_STOP=1 $*"; }
# the first process of a service's container is Docker's small init; the service is its child
pid="sudo docker inspect -f {{.State.Pid}} \$(sudo docker ps -q -f label=com.docker.compose.service"

setting() { on "cd ~/zebridge && sed -i '/^$1=/d' .env && echo '$1=$2' >> .env"; }

case ${1:?setup, invites, tenants, sync, flush, restart, distance, kill, crash, sql or status} in
setup)
  : "${ACME_EMAIL:?for Let\'s Encrypt}"
  on "sh -s '$VERSION' '$SUFFIX' '$ACME_EMAIL'" <<'EOF'
set -eu
V=$1 SUFFIX=$2 EMAIL=$3
if ! command -v docker >/dev/null; then
  curl -fsSL https://get.docker.com -o /tmp/get-docker.sh && sudo sh /tmp/get-docker.sh >/dev/null 2>&1
fi
sudo docker compose version
command -v python3 >/dev/null || sudo apt-get install -y -q python3 >/dev/null   # ramp.py's watch
mkdir -p ~/zebridge && cd ~/zebridge
U=https://raw.githubusercontent.com/ndrean/ZeBridge/v$V/deploy/compose
curl -fsSLO "$U/compose.yml"
if [ ! -f .env ]; then   # a second setup keeps the passwords the database was made with
  umask 077
  curl -fsSL -o .env "$U/.env.example"
  sed -i "s|^BRIDGE_HOST=.*|BRIDGE_HOST=bridge$SUFFIX|; s|^WS_HOST=.*|WS_HOST=ws$SUFFIX|; s|^NATS_HOST=.*|NATS_HOST=nats$SUFFIX|; s|^ACME_EMAIL=.*|ACME_EMAIL=$EMAIL|" .env
  for v in PG_ADMIN_PASSWORD ZB_READER_PASSWORD ZB_WRITER_PASSWORD ZB_INVITER_PASSWORD; do
    sed -i "s|^$v=.*|$v=$(openssl rand -hex 24)|" .env
  done
fi
sed -i "s|^ZB_VERSION=.*|ZB_VERSION=$V|" .env
# What a release's compose.yml does not pass to the bridge; `tenants` and `sync` set them in .env.
cat > compose.override.yml <<'YML'
services:
  bridge:
    environment:
      CONFIRM_HOLD_MS: ${CONFIRM_HOLD_MS:-15000}
      CDC_MAX_BYTES: ${CDC_MAX_BYTES:-134217728}
      READINGS_MAX_BYTES: ${READINGS_MAX_BYTES:-67108864}
YML
sudo docker compose up -d --quiet-pull 2>&1 | tail -5
EOF
  sql -v pub=zb_pub -v tenant=ramp -v rows=1000 < "$H/setup.sql"
  "$0" status
  ;;
invites)
  (umask 077; echo "SELECT zebridge_invite('ramp-' || lpad(i::text, 4, '0'), 'ramp', interval '1 day') FROM generate_series(1, ${2:?how many}) AS i" | sql -At > "$H/ramp-codes.txt")
  echo "$(grep -c . "$H/ramp-codes.txt") invites in storm/ramp-codes.txt"
  ;;
tenants)
  T=${2:?how many} D=${3:-2}   # devices in each
  # NATS sets aside each tenant's caps in advance, 256 MiB by default: 500 GiB for 2,000. These two and the leaves'
  # copy of its manifests (64, fixed) make 88 MiB: 172 GiB. BASE_BUF: up to 0.3.13, the bridge
  # writes the sweeper's list of tenants, every one, in one event, and stops when it does not fit
  # (about 680 names of 9 letters in 8 KB, 2,700 in 32 KB).
  setting CDC_MAX_BYTES 16777216; setting READINGS_MAX_BYTES 8388608; setting BASE_BUF 15
  on "$dc up -d bridge 2>&1 | tail -1"
  echo "INSERT INTO storm_items (id, tenant_id, note) SELECT format('ramp-%s-%s', lpad(t::text, 4, '0'), i), 'ramp-' || lpad(t::text, 4, '0'), 'n' || i
    FROM generate_series(0, $T - 1) AS t, generate_series(1, 10) AS i ON CONFLICT (id) DO NOTHING" | sql
  (umask 077; echo "SELECT zebridge_invite('many$T-' || lpad(i::text, 5, '0'), 'ramp-' || lpad((i % $T)::text, 4, '0'), interval '1 day') FROM generate_series(0, $D * $T - 1) AS i" | sql -At > "$H/ramp-codes.txt")
  echo "$(grep -c . "$H/ramp-codes.txt") invites in storm/ramp-codes.txt, $D in each of $T tenants"
  ;;
sync)
  S=${2:?seconds between flushes} HOLD=${3:?seconds before the bridge confirms}
  [ "$HOLD" -gt "$S" ] || { echo "the hold must be longer than the sync, or a crash loses changes" >&2; exit 1; }
  setting CONFIRM_HOLD_MS "${HOLD}000"   # the hold first: it must never be the shorter of the two
  on "$dc up -d bridge 2>&1 | tail -1
    sudo docker compose exec -T nats sed -i 's/^\( *sync_interval:\).*/\1 \"${S}s\"/' /etc/zebridge/nats-server.conf"
  "$0" restart nats
  on "$dc exec -T nats wget -qO- http://127.0.0.1:8222/varz | grep sync_interval; sudo docker compose exec -T bridge printenv CONFIRM_HOLD_MS"   # nanoseconds, then ms
  ;;
flush)
  on 'command -v bpftrace >/dev/null || sudo apt-get install -y -q bpftrace >/dev/null 2>&1'
  on "sudo python3 -I -u - ${2:?seconds}" < "$H/flush.py"
  ;;
restart)
  case ${2:?nats or bridge} in
  nats) url=8222/healthz ready='"ok"' ;;
  bridge) url=27434/metrics ready='^bridge_connected 1' ;;
  *) echo "nats or bridge" >&2; exit 1 ;;
  esac
  on "sh -s $2 $url '$ready'" <<'EOF'
cd ~/zebridge
ms() { echo $(($(date +%s%N) / 1000000)); }
a=$(ms); sudo docker compose stop -t 120 "$1" >/dev/null 2>&1; b=$(ms); sudo docker compose start "$1" >/dev/null 2>&1
until ip=$(sudo docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' $(sudo docker compose ps -q "$1")) && curl -s -m 2 "http://$ip:$2" | grep -q "$3"; do
  [ $(($(ms) - b)) -lt 600000 ] || { echo "$1 is not ready after 10 minutes" >&2; exit 1; }
  sleep .1
done
echo "$1: stopped in $((b - a)) ms, ready $(($(ms) - b)) ms after"
EOF
  ;;
distance)
  # On what PostgreSQL sends, so every round trip to it is longer by that much. Gone when its container restarts.
  on "P=\$($pid=postgres)) && N=\"sudo nsenter -t \$P -n\" && sudo modprobe sch_netem 2>/dev/null; \$N tc qdisc del dev eth0 root 2>/dev/null
    [ '${2:?milliseconds}' = 0 ] || \$N tc qdisc add dev eth0 root netem delay ${2}ms limit 100000 || exit 1
    ping -q -c 5 -i 0.2 \$(sudo docker inspect -f '{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}' \$(sudo docker ps -q -f label=com.docker.compose.service=postgres)) | tail -1"
  ;;
kill)
  case ${2:?nats, postgres or bridge} in
  nats) on 'date -u +%T; sudo pkill -9 -x nats-server' ;;   # its start script stays between it and the init
  postgres | bridge) on "date -u +%T; sudo pkill -9 -P \$($pid=$2))" ;;
  *) echo "nats, postgres or bridge" >&2; exit 1 ;;
  esac
  ;;
crash) on 'date -u +%T; sudo sh -c "echo 1 > /proc/sys/kernel/sysrq; echo b > /proc/sysrq-trigger"' || true ;;
sql) sql -At ;;
status)
  on "$dc ps -a --format 'table {{.Service}}\t{{.Image}}\t{{.Status}}'; free -m | sed -n 1,2p; df -h / | tail -1
    sudo docker compose exec -T bridge sh -c 'set -a; . /etc/zebridge/.env.nats; set +a; bridge --diagnose' 2>&1 | tail -3"
  curl -sS -m 10 -o /dev/null -w "https://bridge$SUFFIX/status: %{http_code}\n" "https://bridge$SUFFIX/status"
  ;;
*) echo "setup, invites, tenants, sync, flush, restart, distance, kill, crash, sql or status" >&2; exit 1 ;;
esac
