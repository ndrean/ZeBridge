#!/bin/sh
# From the Mac: PostgreSQL on three machines under Patroni, for the test hub of compose-hub.sh, to lose one under load.
#
#   HUB      the test hub: NATS, the bridge, etcd, and PostgreSQL n1
#   GEN      the load machine: etcd, and PostgreSQL n2, a copy that never becomes the primary
#   STANDBY  the third machine, as strong as HUB (it becomes the primary): etcd, and PostgreSQL n3
#
# Three copies, not two: a write is accepted once a second machine has it on disk, so with two, losing one stops
# every write until it is back (63 s when tried, as long as the machine was away).
#
#   export HUB=debian@... GEN=debian@... STANDBY=debian@...
#   storm/ha.sh setup            # after compose-hub.sh setup. ⚠️ the test hub starts again EMPTY, NATS and PostgreSQL
#   storm/ha.sh machines         # only Docker, the private network and an EMPTY PostgreSQL on the three: three.sh's first step
#   storm/ha.sh status           # the three PostgreSQL, the bridge's slot on each
#   storm/ha.sh switch           # a planned takeover, timed
#   storm/ha.sh kill             # SIGKILL PostgreSQL and Patroni on the primary, timed
#   storm/ha.sh crash            # the primary's machine, at once (it must be STANDBY: `switch` first), timed
#   storm/ha.sh cut 60           # the primary's machine cut from the two others for 60 s (STANDBY too), timed
#   storm/ha.sh alone 60         # both standbys stopped for 60 s: writes must wait, and none be lost
#
# "timed": a row a second is written through the bridge's own way to PostgreSQL, and the waits over 1.5 s are printed.
set -eu
H=$(cd "$(dirname "$0")" && pwd)
: "${HUB:?the test hub, user@address}" "${GEN:?the load machine, user@address}" "${STANDBY:?the third machine, user@address}"
for m in "$HUB" "$GEN" "$STANDBY"; do
  case ${m#*@} in 141.95.95.12) echo "that is the hub in use" >&2; exit 1 ;; esac
done
[ "$HUB" != "$GEN" ] && [ "$HUB" != "$STANDBY" ] && [ "$GEN" != "$STANDBY" ] || { echo "three different machines" >&2; exit 1; }
at() { m=$1; shift; ssh -o BatchMode=yes -o ConnectTimeout=10 -o ServerAliveInterval=10 "$m" "$@"; }
sql() { at "$HUB" "cd ~/zebridge && sudo docker compose exec -T postgres psql -U postgres -d ${DB:-zebridge} -X -q -At -v ON_ERROR_STOP=1"; }
ctl='cd ~/ha && sudo docker compose exec -T patroni patronictl'
# asked on n1, or on n3 when n1 is the one that is down
member() { at "$HUB" "$ctl $*" 2>/dev/null || at "$STANDBY" "$ctl $*"; }
leader() { member list -f json | python3 -I -c 'import json,sys; print(next((m["Member"] for m in json.load(sys.stdin) if m["Role"]=="Leader"), "none"))'; }
machine() { case $1 in n1) echo "$HUB" ;; n3) echo "$STANDBY" ;; *) echo "no primary" >&2; exit 1 ;; esac; }
on_standby() { [ "$(leader)" = n3 ] || { echo "the primary is on the hub, with NATS and the bridge: storm/ha.sh switch first" >&2; exit 1; }; }

# The slot's copy is usable only once the bridge has confirmed changes made after the standby joined: until then, a
# takeover loses the slot, and with it the changes the bridge had not read.
slot_ready() {
  l=$(leader); [ "$l" = n1 ] && m=$STANDBY || m=$HUB
  n=0
  until [ "$(echo "SELECT synced AND NOT temporary FROM pg_replication_slots WHERE slot_name = 'zb_slot'" | at "$m" 'cd ~/ha && sudo docker compose exec -T patroni psql -U postgres -XqAt')" = t ]; do
    n=$((n + 1)); [ $n -lt 40 ] || { echo "the bridge's slot is not ready on the standby: write some rows, wait, try again" >&2; exit 1; }
    sleep 3
  done
}

# timed SECONDS COMMAND...: the command 5 s after the writes began
timed() {
  secs=$1; shift
  slot_ready
  before=$(leader)
  echo "CREATE TABLE IF NOT EXISTS ha_probe (at timestamptz PRIMARY KEY DEFAULT clock_timestamp())" | sql
  at "$HUB" "cd ~/zebridge && sudo docker compose exec -T postgres bash -s $secs" <<'EOF' &
end=$((SECONDS + $1)); ok=0; last=$(date +%s%N); export PGCONNECT_TIMEOUT=3
while [ $SECONDS -lt $end ]; do
  if timeout 5 psql -U postgres -d zebridge -Xqc 'INSERT INTO ha_probe DEFAULT VALUES' 2>/dev/null; then
    now=$(date +%s%N); gap=$(((now - last) / 1000000)); last=$now; ok=$((ok + 1))
    [ $gap -lt 1500 ] || echo "$(date -u +%T) no write accepted for $gap ms"
  fi
  sleep 0.5
done
now=$(date +%s%N); gap=$(((now - last) / 1000000))
[ $gap -lt 1500 ] || echo "$(date -u +%T) ⚠️ still no write accepted, for $gap ms"
echo "$ok writes accepted"
EOF
  p=$!
  sleep 5; date -u +%T; "$@"; wait $p
  echo "primary: $before, then $(leader)"
  "$0" status
}

case ${1:?setup, machines, status, switch, kill, crash, cut or alone} in
machines)
  for m in "$HUB" "$GEN" "$STANDBY"; do
    at "$m" 'command -v docker >/dev/null || { curl -fsSL https://get.docker.com -o /tmp/get-docker.sh && sudo sh /tmp/get-docker.sh >/dev/null 2>&1; }
      command -v wg >/dev/null || { sudo apt-get update -q >/dev/null; sudo apt-get install -y -q wireguard-tools >/dev/null; }
      sudo sh -c "umask 077; [ -f /etc/wireguard/key ] || wg genkey > /etc/wireguard/key"; sudo docker compose version --short' &
  done
  wait
  # A private network between the three: etcd and PostgreSQL listen nowhere else.
  pub() { at "$1" 'sudo cat /etc/wireguard/key | wg pubkey'; }
  K1=$(pub "$HUB") K2=$(pub "$GEN") K3=$(pub "$STANDBY")
  [ -n "$K1" ] && [ -n "$K2" ] && [ -n "$K3" ] || { echo "a machine has no key: its installation failed" >&2; exit 1; }
  i=0
  for m in "$HUB" "$GEN" "$STANDBY"; do
    i=$((i + 1))
    at "$m" "sudo sh -c 'umask 077; { cat; printf \"[Interface]\nAddress = 10.77.0.$i/24\nListenPort = 51820\nPrivateKey = %s\n\" \"\$(cat /etc/wireguard/key)\"; } > /etc/wireguard/wg0.conf; systemctl enable -q wg-quick@wg0; systemctl restart wg-quick@wg0'" <<EOF
$([ $i = 1 ] || printf '[Peer]\nPublicKey = %s\nEndpoint = %s:51820\nAllowedIPs = 10.77.0.1/32\n' "$K1" "${HUB#*@}")
$([ $i = 2 ] || printf '[Peer]\nPublicKey = %s\nEndpoint = %s:51820\nAllowedIPs = 10.77.0.2/32\n' "$K2" "${GEN#*@}")
$([ $i = 3 ] || printf '[Peer]\nPublicKey = %s\nEndpoint = %s:51820\nAllowedIPs = 10.77.0.3/32\n' "$K3" "${STANDBY#*@}")
EOF
  done
  for a in 2 3; do at "$HUB" "ping -q -c 3 -i 0.3 -W 2 10.77.0.$a | tail -1"; done
  # The passwords go from the hub to the third machine through this pipe, never in an argument.
  secrets() { at "$HUB" 'umask 077; mkdir -p ~/zebridge; touch ~/zebridge/.env; for v in PG_ADMIN_PASSWORD PG_REPL_PASSWORD; do grep -q "^$v=" ~/zebridge/.env || echo "$v=$(openssl rand -hex 24)" >> ~/zebridge/.env; done; grep -E "^PG_(ADMIN|REPL)_PASSWORD=" ~/zebridge/.env'; }
  i=0
  for m in "$HUB" "$GEN" "$STANDBY"; do
    i=$((i + 1))
    at "$m" 'mkdir -p ~/ha'
    scp -q "$H/ha/compose.yml" "$H/ha/compose.hub.yml" "$H/ha/haproxy.cfg" "$H/ha/patroni.sh" "$H/ha/Dockerfile" "$m:ha/"
    { secrets; [ $i != 2 ] || echo NOFAILOVER=true; printf 'NAME=n%s\nME=10.77.0.%s\n' $i $i; } | at "$m" 'umask 077; cat > ~/ha/.env'
  done
  for m in "$HUB" "$GEN" "$STANDBY"; do at "$m" 'cd ~/ha && sudo docker compose down -v 2>&1 | tail -1'; done
  for m in "$HUB" "$GEN" "$STANDBY"; do at "$m" 'cd ~/ha && sudo docker compose up -d --quiet-pull etcd 2>&1 | tail -1' & done; wait
  for m in "$HUB" "$GEN" "$STANDBY"; do at "$m" 'cd ~/ha && sudo docker compose up -d --build patroni 2>&1 | tail -1' & done; wait
  n=0
  until member list -f json | python3 -I -c 'import json,sys; m=json.load(sys.stdin); sys.exit(0 if any(x["Role"]=="Sync Standby" and x["State"]=="streaming" for x in m) else 1)' 2>/dev/null; do
    n=$((n + 1)); [ $n -lt 60 ] || { echo "no synchronous standby after 3 minutes" >&2; member list; exit 1; }
    sleep 3
  done
  ;;
setup)
  at "$HUB" 'test -f ~/zebridge/compose.override.yml' || { echo "storm/compose-hub.sh setup first" >&2; exit 1; }
  # A new database: what NATS holds describes the old one, and its enrolled devices are the old one's.
  at "$HUB" 'cd ~/zebridge && sudo docker compose down 2>&1 | tail -1; for v in pg-data zb-etc; do sudo docker volume rm -f zebridge_$v >/dev/null; done
    sed -i "/^COMPOSE_FILE=/d" .env; echo "COMPOSE_FILE=compose.yml:compose.override.yml:../ha/compose.hub.yml" >> .env'
  "$0" machines
  at "$HUB" 'cd ~/zebridge && sudo docker compose up -d --quiet-pull pg postgres 2>&1 | tail -1'
  echo "CREATE DATABASE zebridge" | DB=postgres sql
  at "$HUB" 'cd ~/zebridge && sudo docker compose run --rm pg-init 2>&1 | tail -2'
  # failover => true: PostgreSQL copies the slot to the standby, and sends the bridge nothing the standby lacks.
  # Before the bridge's first start, which would make one without it.
  echo "SELECT pg_create_logical_replication_slot('zb_slot', 'pgoutput', false, false, true)" | sql
  at "$HUB" 'cd ~/zebridge && sudo docker compose up -d --quiet-pull 2>&1 | tail -3'
  at "$HUB" 'cd ~/zebridge && sudo docker compose exec -T postgres psql -U postgres -d zebridge -X -q -v ON_ERROR_STOP=1 -v pub=zb_pub -v tenant=ramp -v rows=1000' < "$H/setup.sql"
  "$0" status
  "$H/compose-hub.sh" status
  ;;
status)
  member list
  for m in "$HUB" "$GEN" "$STANDBY"; do
    # On the standby, `synced` and not temporary: the slot is ready to take over.
    echo "SELECT CASE WHEN pg_is_in_recovery() THEN 'standby' ELSE 'primary' END || ': ' || coalesce((SELECT format('slot failover=%s synced=%s temporary=%s confirmed=%s %s', failover, synced, temporary, confirmed_flush_lsn, coalesce(invalidation_reason, '')) FROM pg_replication_slots WHERE slot_name = 'zb_slot'), '⚠️ no slot')" |
      at "$m" 'cd ~/ha && sudo docker compose exec -T patroni psql -U postgres -XqAt' || echo "$m does not answer"
  done
  ;;
switch)
  l=$(leader); [ "$l" = n1 ] && to=n3 || to=n1
  timed "${2:-40}" at "$HUB" "$ctl switchover zb --primary $l --candidate $to --force"
  ;;
kill) m=$(machine "$(leader)"); timed "${2:-90}" at "$m" 'sudo pkill -9 -f "[/]tmp/patroni.yml"; sudo pkill -9 -x postgres; true' ;;
crash)
  on_standby
  crash() { at "$STANDBY" 'sudo sh -c "echo 1 > /proc/sys/kernel/sysrq; echo b > /proc/sysrq-trigger"' || true; }
  timed "${2:-120}" crash
  ;;
cut)
  on_standby
  timed $((${2:?seconds} + 60)) at "$STANDBY" "sudo systemd-run -q --collect sh -c 'ip link set wg0 down; sleep $2; ip link set wg0 up'"
  ;;
alone)
  : "${2:?seconds}"
  l=$(leader); [ "$l" = n1 ] && m=$STANDBY || m=$HUB
  alone() { for x in "$m" "$GEN"; do at "$x" "sudo systemd-run -q --collect sh -c 'docker stop -t 60 ha-patroni-1; sleep $1; docker start ha-patroni-1'"; done; }
  timed $(($2 + 60)) alone "$2"
  ;;
*) echo "setup, machines, status, switch, kill, crash, cut or alone" >&2; exit 1 ;;
esac
