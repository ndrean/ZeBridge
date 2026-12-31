#!/bin/sh
# From the Mac: a throwaway hub on a rented machine (HUB), PostgreSQL included, installed as deploy/compose/README.md
# says, for ramp.sh to load. Debian or Ubuntu, sudo without a password. Never a hub in use.
#
#   export HUB=debian@1.2.3.4
#   ACME_EMAIL=you@example.com storm/compose-hub.sh setup   # Docker, the release's files, the stack, the ramp's table
#   storm/compose-hub.sh invites 4000                       # into storm/ramp-codes.txt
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

case ${1:?setup, invites, distance, kill, crash, sql or status} in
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
sudo docker compose up -d --quiet-pull 2>&1 | tail -5
EOF
  sql -v pub=zb_pub -v tenant=ramp -v rows=1000 < "$H/setup.sql"
  "$0" status
  ;;
invites)
  (umask 077; echo "SELECT zebridge_invite('ramp-' || lpad(i::text, 4, '0'), 'ramp', interval '1 day') FROM generate_series(1, ${2:?how many}) AS i" | sql -At > "$H/ramp-codes.txt")
  echo "$(grep -c . "$H/ramp-codes.txt") invites in storm/ramp-codes.txt"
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
*) echo "setup, invites, distance, kill, crash, sql or status" >&2; exit 1 ;;
esac
