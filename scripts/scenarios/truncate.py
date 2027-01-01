#!/usr/bin/env python3
"""A TRUNCATE in PostgreSQL empties the replicas.

No row event says the rows went, and the bridge used to drop the message without a word: the producer saw it at its
next round, so a new client was given the old snapshot until then, and a client already seeded kept the rows for good.
The bridge now asks for the table's re-seed itself, at the transaction's commit.

  A  two connected clients (libzb, zb-client-ts) lose the truncated rows and get the ones written after, and so does a
     client that starts right after the TRUNCATE; the cadence is ten minutes, so no round of the producer helps
  B  TRUNCATE … CASCADE: parent and child are re-seeded, each once, though the child is reached twice
  C  TRUNCATE and INSERT in one transaction, with the bridge down: it does the same when it starts
  D  PostgreSQL refuses the re-seed: the bridge says so, goes on, and asks again at the next commit

A private stack; needs a PostgreSQL superuser at 127.0.0.1, nats-server, a built bridge, libzb and zb-client-ts.
ZB_BRIDGE_BIN runs another bridge: one from before the change fails A.
"""
import asyncio, os, pathlib, sys, tempfile, time

import recreate_recovery as rr
from recreate_recovery import Client, Js, Stack, T, TsClient, check, wait_manifests


async def run(s):
    s.start({"alice": "acme", "bob": "acme", "carol": "acme"})
    s.create_table({"acme": 500}, "old-")
    s.sql(f"CREATE TABLE kid (id text PRIMARY KEY, tenant_id text NOT NULL, parent text REFERENCES {T}(id), updated_at timestamptz NOT NULL DEFAULT now(), deleted_at timestamptz);"
          "SELECT count(*) FROM zebridge_enable('public.kid', writable => true, tenant_col => 'tenant_id', version_col => 'updated_at', tombstone_col => 'deleted_at', publication => 'rr_pub', dry_run => false);"
          f"INSERT INTO kid SELECT 'kid-' || i, 'acme', 'old-acme-' || lpad(i::text, 6, '0') FROM generate_series(1, 50) i;")
    if b := os.environ.get("ZB_BRIDGE_BIN"): s.bridge_bin = b
    label = s.bridge_up()
    js = await Js().open(s)
    epochs = lambda: {k: int(v) for k, v in (x.split("|") for x in s.sql(f"SELECT tbl, seed_epoch FROM zebridge_catalogue WHERE tbl IN ('{T}', 'kid')").splitlines())}
    text = lambda: open(s.log(label), errors="replace").read()
    add = lambda i, n=3: s.sql(f"INSERT INTO {T} (id, tenant_id, note) SELECT '{i}-' || g, 'acme', '{i}' FROM generate_series(1, {n}) g")

    async def exact(clients, budget=60):
        end = time.monotonic() + budget
        while time.monotonic() < end:
            want, kids = s.truth("acme"), int(s.sql("SELECT count(*) FROM kid"))
            if all(c.rows() == want and c._q("SELECT count(*) FROM kid") == [(kids,)] for c in clients): return True
            await asyncio.sleep(.3)
        return False
    held = lambda c: f"{c.name} {len(c.rows() or {})}"

    lib, ts = Client(s, "lib", "alice", "acme"), TsClient(s, "ts", "bob", "acme")
    check("the tenants are published, and a snapshot", await js.tenants_ready(s.creds) and await wait_manifests(js, ["acme"], 60) is not None)
    for c in (lib, ts):
        c.tables = [T, "kid"]; c.start()
    check("two clients hold the 500 rows", await exact([lib, ts], 120))

    before = epochs()
    s.sql(f"TRUNCATE {T} CASCADE"); add("a")
    new = Client(s, "new", "carol", "acme"); new.tables = [T, "kid"]; new.start()
    ok = await exact([lib, ts, new])
    check(f"A: after the TRUNCATE, connected and new clients hold PostgreSQL's 3 rows ({', '.join(map(held, (lib, ts, new)))})", ok)
    now = epochs()
    check(f"B: parent and child are re-seeded once each ({before} -> {now})", all(now[k] == before[k] + 1 for k in before))

    s.bridge_down(label)
    s.sql(f"BEGIN; TRUNCATE {T} CASCADE; INSERT INTO {T} (id, tenant_id, note) VALUES ('c-1', 'acme', 'c'); COMMIT")
    label = s.bridge_up()
    check("C: truncated with the bridge down: the same once it is back", await exact([lib, ts, new]))

    sig = "FUNCTION public.zebridge_reseed(regclass)"
    s.sql(f"REVOKE ALL ON {sig} FROM PUBLIC, {s.name}_r; TRUNCATE {T} CASCADE"); add("d")
    for _ in range(100):
        if "the re-seed was refused" in text(): break
        await asyncio.sleep(.1)
    check("D: a refused re-seed is said, with what to run", "TRUNCATE, and the re-seed was refused" in text())
    s.sql(f"GRANT EXECUTE ON {sig} TO {s.name}_r"); add("e")
    check("D: and is asked again at the next commit", await exact([lib, ts, new]))
    await js.close()


def main():
    with tempfile.TemporaryDirectory(prefix="zb-truncate-") as d:
        s = Stack(pathlib.Path(d), f"tr{os.getpid()}", 600, {}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
        try: asyncio.run(run(s))
        except Exception as e: check(f"raised: {type(e).__name__}: {str(e)[:600]}", False)
        finally: s.stop()
    print("PASS" if not rr.failed else f"FAIL ({rr.failed})")
    return 1 if rr.failed else 0


if __name__ == "__main__":
    sys.exit(main())
