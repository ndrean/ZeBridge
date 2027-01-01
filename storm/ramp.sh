#!/bin/sh
# From the Mac: a ramp of clients on a rented machine (GEN) against the hub in use (HUB), watched all along (ramp.py).
#
#   GEN=debian@1.2.3.4 storm/ramp.sh setup              # Python, the package at the hub's version, the scripts
#   GEN=debian@1.2.3.4 storm/ramp.sh enroll storm/ramp-codes.txt   # one identity per invite; the codes stay in no file on GEN
#   GEN=debian@1.2.3.4 storm/ramp.sh run [ramp.py run's options]
#   GEN=debian@1.2.3.4 storm/ramp.sh send [send.py's options]   # writes without replicas, to find the hub's own limit
#   GEN=debian@1.2.3.4 storm/ramp.sh stop               # at any moment
#
# HUB (with BRIDGE, its URL) is the hub in use unless given: compose-hub.sh makes one to break. It only answers questions
# (its /varz, /jsz, memory); nothing is changed on it. TRUTH: the psql command whose rows the replicas must hold; on a hub of
# compose-hub.sh it is found, for another: export SB_ADMIN_URL TRUTH='psql "$SB_ADMIN_URL" -XAt'. GUARD: ramp.py guard's options, "--allow-restart" to kill services. Results: storm/results/ramp-<date>/
set -eu
H=$(cd "$(dirname "$0")" && pwd)
: "${GEN:?the load machine, user@address}"
HUB=${HUB:-debian@141.95.95.12} BRIDGE=${BRIDGE:-https://bridge.zebridge.eu}
[ "${HUB#*@}" = 141.95.95.12 ] || TRUTH=${TRUTH:-"'$H/compose-hub.sh' sql"}
[ "${GEN#*@}" != "${HUB#*@}" ] || { echo "GEN is the hub: the clients would share its memory" >&2; exit 1; }
on() { ssh -o BatchMode=yes -o ServerAliveInterval=10 -o ServerAliveCountMax=6 "$GEN" "$@"; }
cmd=${1:?setup, enroll, run, send or stop}; shift
case $cmd in
setup)
  V=${VERSION:-$(ssh -o BatchMode=yes "$HUB" '[ ! -x /usr/bin/bridge ] || exec /usr/bin/bridge --version
    sudo docker exec $(sudo docker ps -q -f label=com.docker.compose.service=bridge) bridge --version' | awk '{print $2}')}
  on 'mkdir -p ramp && chmod 700 ramp'
  scp -q "$H/storm.py" "$H/soak.py" "$H/ramp.py" "$GEN:ramp/"
  on "sudo DEBIAN_FRONTEND=noninteractive sh -c 'apt-get update -q && apt-get install -y -q python3-venv iproute2' >/dev/null &&
    cd ramp && { [ -x venv/bin/python ] || python3 -m venv venv; } && venv/bin/pip install -q zebridge==$V && venv/bin/pip list 2>/dev/null | grep zebridge && free -m | sed -n 2p"
  ;;
enroll)
  # 8 at once is far under the hub's 300 requests per 10 s and address
  on "cd ramp && umask 077 && exec venv/bin/python storm.py enroll /dev/stdin ids --bridge $BRIDGE --parallel 8" < "${1:?the file of invite codes}"
  ;;
run)
  R=$H/results/ramp-$(date +%Y%m%d-%H%M)
  mkdir -p "$R"
  on 'systemctl is-active -q ramp' && { echo "already running on $GEN" >&2; exit 1; }
  on 'cd ramp && sudo rm -rf ramp-run ramp-logs ramp.jsonl machine.csv guard.* && touch guard'
  S=$(on 'date +%s')   # the journal keeps the runs before this one
  # as root for the cut (ss -K); 4 h is the last resort, over the guard's 90 s of silence
  on "cd ramp && sudo systemd-run -q --unit ramp --collect -p LimitNOFILE=1048576 -p TasksMax=infinity -p RuntimeMaxSec=4h \
    -p WorkingDirectory=\$PWD \$PWD/venv/bin/python ramp.py run ids --bridge $BRIDGE --guard \$PWD/guard ${TRUTH:+--truth} $*"
  caffeinate -i python3 -I "$H/ramp.py" guard --hub "$HUB" --gen "$GEN" --out "$R/hub.csv" ${TRUTH:+--truth "$TRUTH"} ${GUARD:-} & G=$!
  touch "$R/ramp.log"; tail -F "$R/ramp.log" 2>/dev/null & T=$!
  trap 'kill $G $T 2>/dev/null; echo "the watch ends: the clients stop within 90 s"' EXIT INT TERM
  # 255 is ssh's own: the connection dropped, the run did not end. Follow it again (its log from the start).
  while :; do
    r=0
    on 'sudo journalctl -u ramp -o cat -f --no-tail --since @'"$S"' & J=$!; while systemctl is-active -q ramp; do sleep 3; done; sleep 2; sudo kill $J; exit 0' > "$R/ramp.log" || r=$?
    [ $r -eq 255 ] || break
    echo "the connection to $GEN dropped: following again" >&2; sleep 5
  done
  for f in ramp.jsonl machine.csv; do on "cat ramp/$f" > "$R/$f" || true; done
  echo "results: $R"
  ;;
send)
  # no replicas: the hub's write path alone. Python packages setup does not bring
  scp -q "$H/send.py" "$H/../scripts/bench/ingress_load.py" "$GEN:ramp/"
  on "cd ramp && venv/bin/pip install -q nats-py nkeys msgpack && ulimit -n 65536 && exec venv/bin/python send.py ids $*"
  ;;
stop) on 'sudo systemctl stop ramp' ;;
*) echo "setup, enroll, run, send or stop" >&2; exit 1 ;;
esac
