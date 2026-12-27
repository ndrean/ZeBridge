#!/usr/bin/env python3
"""A week-long soak against a hub: N real libzb clients (the published `zebridge` package) in
one tenant, a slow steady stream of writes, and every hour a check that every replica holds
exactly the same rows. A load for a hub in use, so it is small on purpose, and it runs on
ANOTHER machine, never on the hub's (README "Soak").

  soak.py run IDS --bridge URL [--clients 50] [--rate 1] [--check-every 3600] [--out soak.jsonl]

Client 0 writes in tenant `--tenant` of storm_items, one write per 1/rate seconds: 60 %
updates, 20 % inserts, 20 % deletes (soft: the table's tombstone), so the row count stays
level. Its verdicts are counted; anything but `applied` is printed.

Every --check-every seconds: the writes pause, --reopen readers are closed and opened again
(warm: replica kept; the first of them cold: replica deleted, it seeds again), then every
replica must reach the writer's rows within --settle seconds (read again each round: a write
still in flight may yet be rebased or refused).
The rows are compared as an md5 over `id:note` of the live rows in byte order, the same as
on PostgreSQL:
  SELECT md5(string_agg(id || ':' || note, ',' ORDER BY id COLLATE "C")) FROM storm_items
  WHERE tenant_id = 'soak' AND deleted_at IS NULL;
One JSON line per check goes to --out (and a summary line to stdout); a check where a
replica disagrees prints ✗ and the ids that differ. SIGTERM ends it, closing the clients.
"""
import argparse, hashlib, json, pathlib, random, resource, signal, sys, threading, time
from collections import Counter
from datetime import datetime, timezone

from zebridge import ZeBridge

TABLE = "storm_items"
MAX_CLIENTS = 60   # libzb holds at most 64 clients per process (storm.py PER_PROCESS)
LIVE = f"SELECT id, note FROM {TABLE} WHERE tenant_id = ? AND deleted_at IS NULL"


def now():
    return datetime.now(timezone.utc).isoformat()


def digest(rows):
    pairs = sorted((r["id"], r["note"] or "") for r in rows)
    return hashlib.md5(",".join(f"{i}:{n}" for i, n in pairs).encode()).hexdigest(), dict(pairs)


class Soak:
    def __init__(self, args):
        self.args = args
        self.idents = sorted(pathlib.Path(args.ids).glob("*.identity"))[: args.clients]
        if len(self.idents) < args.clients:
            sys.exit(f"only {len(self.idents)} identities in {args.ids}, {args.clients} needed")
        self.dbs = pathlib.Path(args.dbs)
        self.dbs.mkdir(parents=True, exist_ok=True)
        self.clients = [None] * args.clients
        self.outcomes, self.errors = Counter(), Counter()
        self.writes = 0
        self.stop, self.paused = threading.Event(), threading.Event()
        self.run_id = datetime.now(timezone.utc).strftime("%m%d%H%M%S")

    def open(self, i):
        def on_change(r):
            for o in r.get("outcomes") or []:
                self.outcomes[o.get("outcome")] += 1
                if o.get("outcome") != "applied":
                    print(f"✗ {now()} verdict {o}", flush=True)

        def on_error(e, i=i):
            self.errors[i] += 1
            print(f"  {now()} client {i}: {e}", flush=True)

        t = time.monotonic()
        self.clients[i] = ZeBridge(bridge_url=self.args.bridge, tables=[TABLE], identity_path=str(self.idents[i]),
                                   db_path=str(self.dbs / f"{i:04d}.db"), on_change=on_change if i == 0 else None,
                                   on_error=on_error)
        return time.monotonic() - t

    def close(self, i, cold=False):
        c, self.clients[i] = self.clients[i], None
        if c:
            c.close()
        if cold:
            for f in self.dbs.glob(f"{i:04d}.db*"):
                f.unlink()

    def live(self, i):
        return digest(self.clients[i].query(LIVE, self.args.tenant))

    def writer(self):
        w = self.clients[0]
        ids = list(self.live(0)[1])
        k = 0
        while not self.stop.is_set():
            if self.paused.is_set():
                time.sleep(0.2)
                continue
            k += 1
            roll, stamp = random.random(), now()
            try:
                if roll < 0.2 or len(ids) < 100:
                    key = f"s-{self.run_id}-{k:07d}"
                    w.mutate(TABLE, "INSERT", {"id": key}, {"id": key, "tenant_id": self.args.tenant, "note": f"i{k}", "updated_at": stamp})
                    ids.append(key)
                elif roll < 0.4:
                    key = ids.pop(random.randrange(len(ids)))
                    w.mutate(TABLE, "UPDATE", {"id": key}, {"deleted_at": stamp, "updated_at": stamp})
                else:
                    w.mutate(TABLE, "UPDATE", {"id": random.choice(ids)}, {"note": f"u{k}", "updated_at": stamp})
                self.writes += 1
            except Exception as e:
                self.errors["write"] += 1
                print(f"✗ {now()} write {k}: {e}", flush=True)
            self.stop.wait(1 / self.args.rate)

    def check(self, n):
        self.paused.set()
        time.sleep(1)   # the write in hand is queued
        line = {"check": n, "at": now(), "writes": self.writes, "outcomes": dict(self.outcomes), "errors": dict(self.errors)}
        try:
            readers = random.sample(range(1, len(self.clients)), min(self.args.reopen, len(self.clients) - 1))
            line["reopened"] = {}
            for j, i in enumerate(readers):
                self.close(i, cold=(j == 0))
                line["reopened"][f"{i}{' cold' if j == 0 else ''}"] = round(self.open(i), 2)
            behind, end = set(range(1, len(self.clients))), time.monotonic() + self.args.settle
            while behind and time.monotonic() < end:
                want, rows = self.live(0)
                behind = {i for i in range(1, len(self.clients)) if self.live(i)[0] != want}
                if behind:
                    time.sleep(2)
            line.update(rows=len(rows), md5=want)
            line["settle_s"] = round(self.args.settle - max(0, end - time.monotonic()), 1)
            line["disagree"] = sorted(behind)
            if behind:
                i = min(behind)
                _, got = self.live(i)
                line["sample"] = {"client": i, "missing": sorted(set(rows) - set(got))[:10], "extra": sorted(set(got) - set(rows))[:10],
                                  "differ": sorted(k for k in set(rows) & set(got) if rows[k] != got[k])[:10]}
        except Exception as e:
            line["failed"] = str(e)
        rss = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
        line["peak_rss_mb"] = round(rss / (1 << 20) if sys.platform == "darwin" else rss / 1024)
        self.paused.clear()
        with open(self.args.out, "a") as f:
            f.write(json.dumps(line) + "\n")
        ok = not line.get("disagree") and "failed" not in line
        print(f"{'✓' if ok else '✗'} check {n} {line['at']}: {line.get('rows')} rows, {len(self.clients) - 1 - len(line.get('disagree', []))}/"
              f"{len(self.clients) - 1} replicas equal in {line.get('settle_s')} s, {self.writes} writes, verdicts {dict(self.outcomes)}"
              + (f" — {line.get('failed') or line.get('sample')}" if not ok else ""), flush=True)
        return ok

    def run(self):
        for sig in (signal.SIGINT, signal.SIGTERM):
            signal.signal(sig, lambda *_: self.stop.set())
        t = [round(self.open(i), 2) for i in range(len(self.clients))]
        print(f"▶ {now()} {len(t)} clients open (slowest {max(t)} s), {self.args.rate} write/s in tenant "
              f"{self.args.tenant}, a check every {self.args.check_every} s → {self.args.out}", flush=True)
        writer = threading.Thread(target=self.writer, daemon=True)
        writer.start()
        n, failed, start = 0, 0, time.monotonic()
        while not self.stop.wait(self.args.check_every):
            n += 1
            failed += not self.check(n)
            if self.args.duration and time.monotonic() - start >= self.args.duration:
                break
        self.stop.set()
        writer.join(timeout=10)
        for i in range(len(self.clients)):
            self.close(i)
        print(f"■ {now()} {n} checks, {failed} failed", flush=True)
        return 1 if failed else 0


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("ids")
    r.add_argument("--bridge", required=True)
    r.add_argument("--tenant", default="soak")
    r.add_argument("--clients", type=int, default=50)
    r.add_argument("--rate", type=float, default=1.0, help="writes a second (client 0)")
    r.add_argument("--check-every", type=float, default=3600)
    r.add_argument("--reopen", type=int, default=3, help="readers closed and opened again before each check, the first cold")
    r.add_argument("--settle", type=float, default=120, help="seconds every replica has to reach the writer's rows")
    r.add_argument("--duration", type=float, default=0, help="stop after this many seconds (0: until SIGTERM)")
    r.add_argument("--dbs", default=str(pathlib.Path(__file__).parent / "soak-run"))
    r.add_argument("--out", default="soak.jsonl")
    args = ap.parse_args()
    if not 2 <= args.clients <= MAX_CLIENTS:
        sys.exit(f"--clients: 2 to {MAX_CLIENTS} (one process)")
    sys.exit(Soak(args).run())


if __name__ == "__main__":
    main()
