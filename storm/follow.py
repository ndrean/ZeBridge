#!/usr/bin/env python3
"""Three full clients beside send.py, in three tenants: what a device sees while the hub is loaded and its services are killed.

    follow.py ids --bridge URL --first 384 --tenants 50 --dbs DIR --done FILE [--leave 600 --back 870 --join 1200]

  stays    connected all along (the library reconnects by itself)
  leaves   stopped at --leave seconds, started again at --back with the replica it had
  joins    started at --join with an empty database

Every 10 s, one JSON line each: rows held, and the age of the newest one. When FILE exists, the writes have ended: each
client's count and digest once a second until three are the same, for the caller to compare with PostgreSQL.
"""
import argparse, json, pathlib, time
from datetime import datetime, timezone

from soak import TABLE, digest
from zebridge import ZeBridge


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("ids", type=pathlib.Path); ap.add_argument("--bridge", required=True)
    ap.add_argument("--first", type=int, required=True); ap.add_argument("--tenants", type=int, required=True)
    ap.add_argument("--dbs", type=pathlib.Path, required=True); ap.add_argument("--done", type=pathlib.Path, required=True)
    ap.add_argument("--leave", type=float, default=600); ap.add_argument("--back", type=float, default=870)
    ap.add_argument("--join", type=float, default=1200)
    a = ap.parse_args()
    a.dbs.mkdir(parents=True, exist_ok=True)
    idents, start = sorted(a.ids.glob("*.identity")), time.monotonic()
    names, clients, errors, worst = ("stays", "leaves", "joins"), {}, dict.fromkeys(("stays", "leaves", "joins"), 0), {}
    say = lambda **k: print(json.dumps({"at": f"{datetime.now(timezone.utc):%H:%M:%S}", **k}), flush=True)

    def on_error(name):
        def count(_e): errors[name] += 1
        return count

    def open_(name):
        i, t = a.first + names.index(name), time.monotonic()
        clients[name] = ZeBridge(bridge_url=a.bridge, tables=[TABLE], identity_path=str(idents[i]), db_path=str(a.dbs / f"{name}.db"), on_error=on_error(name))
        say(client=name, opened_s=round(time.monotonic() - t, 1), tenant=i % a.tenants)

    def look(name):
        n, newest = clients[name].query(f"SELECT count(*) AS n, max(updated_at) AS t FROM {TABLE}")[0].values()
        return n, round(time.time() - datetime.fromisoformat(newest.replace("Z", "+00:00")).timestamp(), 2) if newest else None

    for name in ("stays", "leaves"): open_(name)
    steps, shown = [(a.leave, "leave"), (a.back, "back"), (a.join, "join")], 0
    while not a.done.exists():
        now = time.monotonic() - start
        while steps and now >= steps[0][0]:
            what = steps.pop(0)[1]
            if what == "leave":
                clients.pop("leaves").close(); say(client="leaves", closed=True)
            else: open_("leaves" if what == "back" else "joins")
        for name in clients:
            n, age = look(name)
            worst[name] = max(worst.get(name, 0), age or 0)
            if now - shown >= 10: say(client=name, rows=n, newest_s=age, worst_s=worst.pop(name), errors=errors[name])
        if now - shown >= 10: shown = now
        time.sleep(1)
    for name in clients:
        was, same, t = None, 0, time.monotonic()
        while same < 3 and time.monotonic() - t < 600:
            d = digest(clients[name].query(f"SELECT id, note FROM {TABLE} WHERE deleted_at IS NULL"))
            same, was = same + 1 if d == was else 1, d
            time.sleep(1)
        say(client=name, final=len(was[1]), md5=was[0], tenant=(a.first + names.index(name)) % a.tenants)
    for c in clients.values(): c.close()


if __name__ == "__main__":
    main()
