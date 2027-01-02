#!/bin/sh
# The bridge, started again 2 s after it ends: the one that waits exits every 10 s or so while the other holds the slot,
# and at once while PostgreSQL has no primary, when Docker's own pause would double up to a minute.
set -a; . /etc/zebridge/.env.nats; set +a
end=
trap 'end=1; kill "$p" 2>/dev/null' TERM INT
while [ -z "$end" ]; do
  bridge & p=$!
  wait "$p"
  [ -n "$end" ] || sleep 2
done
wait "$p"   # a clean stop: the bridge drains first
