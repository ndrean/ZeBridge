#!/usr/bin/env python3
"""Two real clients of one tenant, the first connected to the NATS member whose machine is about to vanish: how long it stays on it.

    dead_link.py ids --bridge URL --dead 10.77.0.1 --alive 10.77.0.2,10.77.0.3 --tenants 50 --dbs DIR --seconds 480

Each writes a row every second. The `dead` one prefers the member that goes down, the `alive` one another. Printed when it
happens: a pause of more than 5 s in the verdicts of a client's own writes, or in the other's rows reaching it. A machine
that vanishes closes no connection, so only the client's own checks can tell it.
"""
import argparse, json, pathlib, threading, time
from datetime import datetime, timezone

from soak import TABLE, now
from zebridge import ZeBridge

ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
ap.add_argument("ids", type=pathlib.Path); ap.add_argument("--bridge", required=True)
ap.add_argument("--dead", required=True); ap.add_argument("--alive", required=True)
ap.add_argument("--tenants", type=int, required=True); ap.add_argument("--dbs", type=pathlib.Path, required=True)
ap.add_argument("--seconds", type=float, default=480)
a = ap.parse_args()
a.dbs.mkdir(parents=True, exist_ok=True)
idents, alive = sorted(a.ids.glob("*.identity")), a.alive.split(",")
run, lock = datetime.now(timezone.utc).strftime("%m%d%H%M%S"), threading.Lock()
last, worst, clients, settled = {}, {}, {}, {"dead": 0, "alive": 0}
say = lambda **k: print(json.dumps({"at": f"{datetime.now(timezone.utc):%H:%M:%S}", **k}), flush=True)


def seen(what):
    with lock:
        t, was = time.monotonic(), last.get(what)
        last[what] = t
        if was and t - was > 5:
            worst[what] = max(worst.get(what, 0), round(t - was, 1))
            say(paused=what, seconds=round(t - was, 1))


def open_(name, i, order):
    def on_change(r):
        n = len(r.get("outcomes") or [])
        if n:
            settled[name] += n
            seen(f"{name}: verdicts")
    clients[name] = ZeBridge(bridge_url=a.bridge, tables=[TABLE], identity_path=str(idents[i]), db_path=str(a.dbs / f"{name}.db"),
                             nats_url=",".join(f"nats://{h}:4222" for h in order), on_change=on_change,
                             on_error=lambda e: say(client=name, error=str(e)[:150]))
    say(opened=name)


open_("dead", 0, [a.dead, *alive])
open_("alive", a.tenants, [*alive, a.dead])
tenant, end, k, held = "ramp-0000", time.monotonic() + a.seconds, 0, {"dead": 0, "alive": 0}
while time.monotonic() < end:
    k += 1
    for name, other in (("dead", "alive"), ("alive", "dead")):
        key = f"dl-{name}-{run}-{k:05d}"
        clients[name].mutate(TABLE, "INSERT", {"id": key}, {"id": key, "tenant_id": tenant, "note": f"d{k}", "updated_at": now()})
        n = clients[name].query(f"SELECT count(*) AS n FROM {TABLE} WHERE id LIKE ?", f"dl-{other}-{run}-%")[0]["n"]
        if n > held[name]:
            held[name] = n
            seen(f"{name}: the other's rows")
    time.sleep(1)
for name in clients:
    clients[name].flush(20000)
time.sleep(3)
say(written_each=k, settled=settled, worst=worst,
    held={n: clients[n].query(f"SELECT count(*) AS n FROM {TABLE} WHERE id LIKE ?", f"dl-%-{run}-%")[0]["n"] for n in clients})
for c in clients.values():
    c.close()
