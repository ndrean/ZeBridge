#!/usr/bin/env python3
"""A migration adds a table and a foreign key to it, under way.

`item` (one tenant's rows) is in use. One transaction creates `category` (shared, so its rows travel on another
stream), enables it, adds `item.category_id REFERENCES category(id)` and fills it on every row. Rows are written
before, during and after, each new item with a new category in the same transaction.

Twelve clients, libzb and zb-client-ts: online during the migration, offline during it, or new after it; following
every table, or only `item` as an app installed before the migration does. And a device (libzb) that was offline with
an UPDATE and an INSERT of the old shape in its outbox.

What must hold: every replica equals PostgreSQL, `category_id` included, with a clean foreign-key check where both
tables are followed; the queued writes are applied; a write with the new column lands; nothing is left in an outbox.

Usage:  python scripts/scenarios/migrate_new_parent.py        (about a minute)
Needs PostgreSQL (ZB_TEST_PG_PORT, 5432), nats-server, zig-out/bin/bridge, libzb, node. Private stack.
"""
import asyncio, os, pathlib, sqlite3, sys, tempfile, threading, time, uuid

import zb
import recreate_recovery as rr
from clients import Lib
from recreate_recovery import Js, Stack, check, port

ROWS = int(os.environ.get("ROWS", "2000"))
HOST = '''
import os, sys, time
from zebridge import ZeBridge
url, creds, db, who, table = sys.argv[1:]
with ZeBridge(nats_url=url, creds_path=creds, db_path=db, principal=who, js_domain="hub", tables="*" if table == "*" else [table]):
    while not os.path.exists(db + ".stop"): time.sleep(.2)
'''
OPTS = "writable => true, version_col => 'updated_at', tombstone_col => 'deleted_at', tiebreak_col => 'last_writer', generations => true, publication => 'rr_pub', dry_run => false"
COLS = "last_writer varchar(255), updated_at timestamptz NOT NULL DEFAULT now(), deleted_at timestamptz"
LIBS, FOLLOW = ("libzb", "ts"), {"all": "*", "item": "item"}


async def run(tmp):
    s = Stack(tmp, f"mnp{os.getpid()}", 3600, {}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
    names = [f"{when}-{lib}-{f}" for when in ("on", "off", "new") for lib in LIBS for f in FOLLOW]
    device, writing, writer = None, threading.Event(), None
    try:
        s.start({n: "acme" for n in names + ["device"]})
        s.sql(f"CREATE TABLE item (id uuid PRIMARY KEY, tenant_id varchar(255) NOT NULL, name text, {COLS});"
              f"SELECT * FROM zebridge_enable('public.item', tenant_col => 'tenant_id', {OPTS});"
              f"INSERT INTO item (id, tenant_id, name) SELECT gen_random_uuid(), 'acme', 'i' || g FROM generate_series(1, {ROWS}) g")
        s.wait_log(s.bridge_up(), "Ready! Pulling mutations")
        js = await Js().open(s)
        check("the tenant mapping is published", await js.tenants_ready(s.creds)); await js.close()

        def start(n):
            _, lib, f = n.split("-")
            (tmp / f"{n}.db.stop").unlink(missing_ok=True)
            args = [sys.executable, "-c", HOST] if lib == "libzb" else ["node", "--experimental-strip-types", str(zb.ROOT / "scripts/scenarios/fence_client.mts")]
            s.spawn(n, [*args, s.url, s.creds[n], str(tmp / f"{n}.db"), n, FOLLOW[f]],
                    dict(os.environ, PYTHONPATH=str(zb.ROOT / "zb-python/src"), ZB_LIB=str(next((zb.ROOT / "libzb/zig-out/lib").glob("libzbcore.*")))))

        def q(n, sql):
            try:
                with sqlite3.connect(f"file:{tmp / n}.db?mode=ro", uri=True, timeout=2) as db: return sorted(tuple(r) for r in db.execute(sql).fetchall())
            except sqlite3.Error as e: return f"{e}"

        def pg(sql): return sorted(tuple(c or None for c in l.split("|")) for l in s.sql(sql).splitlines())

        def wait(seconds, done):
            t = time.monotonic()
            while time.monotonic() - t < seconds:
                if done(): return time.monotonic() - t
                time.sleep(.3)
            return None

        early = [n for n in names if not n.startswith("new")]
        for n in early: start(n)
        relay = port()
        s.spawn("relay", [sys.executable, str(zb.ROOT / "scripts/scenarios/netem.py"), "--listen", str(relay), "--to", s.url.removeprefix("nats://")], dict(os.environ))
        s.wait_log("relay", "listening", 10)
        dev = lambda url: Lib(str(tmp / "device.db"), ["item"], client_id="device", principal="device", creds=s.creds["device"], nats_url=url)
        device = dev(f"nats://127.0.0.1:{relay}")
        base = "SELECT id, name FROM item WHERE deleted_at IS NULL"
        check("before: every client has PostgreSQL's rows", wait(60, lambda: all(q(n, base) == pg(base) for n in early)) is not None)
        for n in early:
            if n.startswith("off"): (tmp / f"{n}.db.stop").touch()
        for n in early:
            if n.startswith("off"): s.procs.pop(n).wait(timeout=30)
        s.procs["relay"].kill()
        old, added = s.sql("SELECT id FROM item ORDER BY name LIMIT 1"), str(uuid.uuid4())
        device.mutate("item", "UPDATE", {"id": old}, {"name": "renamed offline"})
        device.mutate("item", "INSERT", {"id": added}, {"tenant_id": "acme", "name": "made offline"})
        device.close(); device = None

        migrated = threading.Event()

        def rows():
            k = 0
            while not writing.is_set():
                k += 1
                s.sql("INSERT INTO item (id, tenant_id, name) VALUES (gen_random_uuid(), 'acme', 'plain')" if not migrated.is_set() else
                      f"WITH c AS (INSERT INTO category (id, label) VALUES (gen_random_uuid(), 'live {k}') RETURNING id) INSERT INTO item (id, tenant_id, name, category_id) SELECT gen_random_uuid(), 'acme', 'live {k}', id FROM c")
                time.sleep(.05)
        writer = threading.Thread(target=rows); writer.start()
        time.sleep(1)
        s.sql(f"BEGIN; CREATE TABLE category (id uuid PRIMARY KEY, label text, {COLS});"
              f"SELECT * FROM zebridge_enable('public.category', public_reason => 'shared labels', {OPTS});"
              "INSERT INTO category (id, label) SELECT gen_random_uuid(), 'c' || g FROM generate_series(1, 5) g;"
              "ALTER TABLE item ADD COLUMN category_id uuid REFERENCES category(id);"
              "UPDATE item SET category_id = (SELECT id FROM category ORDER BY md5(item.id::text || category.id::text) LIMIT 1), updated_at = clock_timestamp(); COMMIT")
        migrated.set()
        time.sleep(4)
        for n in names:
            if not n.startswith("on"): start(n)
        device = dev(s.url)
        for _ in range(40): device.poll(100)
        cat = s.sql("SELECT id FROM category ORDER BY label LIMIT 1")
        fresh = str(uuid.uuid4())
        device.mutate("item", "INSERT", {"id": fresh}, {"tenant_id": "acme", "name": "made after", "category_id": cat})
        for _ in range(40): device.poll(100)
        writing.set(); writer.join()

        check("the two writes queued before the migration are applied", s.sql(f"SELECT string_agg(name, ',' ORDER BY name) FROM item WHERE id IN ('{old}', '{added}')") == "made offline,renamed offline")
        check("a write with the new column lands", s.sql(f"SELECT category_id FROM item WHERE id = '{fresh}'") == cat)
        check("the device's outbox is empty", q("device", "SELECT count(*) FROM _zebridge_outbox") == [(0,)])
        items, cats = "SELECT id, name, category_id FROM item WHERE deleted_at IS NULL", "SELECT id, label FROM category WHERE deleted_at IS NULL"
        want_i, want_c = pg(items), pg(cats)
        print(f"  PostgreSQL: {len(want_i)} items, {len(want_c)} categories", flush=True)

        def state(n):
            i, out = q(n, items), []
            if i != want_i: out.append(i if isinstance(i, str) else f"items {len(i)}, {len(set(i) ^ set(want_i))} differences, {sum(r[2] is None for r in i)} without category")
            if n.endswith("-all"):
                c = q(n, cats)
                if c != want_c: out.append(c if isinstance(c, str) else f"categories {len(c)}")
                elif (bad := q(n, "PRAGMA foreign_key_check")): out.append(f"foreign keys {str(bad)[:80]}")
            return "; ".join(out)
        t, left = time.monotonic(), dict.fromkeys(names + ["device"], "")
        while left and time.monotonic() - t < 40:
            left = {n: w for n in left if (w := state(n))}
            time.sleep(.5)
        for n in names + ["device"]: check(f"{n}: {left.get(n) or 'equals PostgreSQL'}", n not in left)

        # A table that joins a quiet client: its consumer was opened without it, and nothing else makes it open another.
        every = [n for n in names if n.endswith("-all")]
        s.sql(f"CREATE TABLE extra (id int PRIMARY KEY, {COLS}); SELECT * FROM zebridge_enable('public.extra', public_reason => 'a late table', {OPTS}); INSERT INTO extra (id) VALUES (1)")
        has = lambda want: [n for n in every if q(n, "SELECT id FROM extra") != want]
        wait(60, lambda: not has([(1,)]))
        check(f"a table added while live is seeded {has([(1,)]) or ''}", not has([(1,)]))
        s.sql("INSERT INTO extra (id) VALUES (2)")
        wait(20, lambda: not has([(1,), (2,)]))
        check(f"and its next row arrives {has([(1,), (2,)]) or ''}", not has([(1,), (2,)]))
        if keep := os.environ.get("ZB_KEEP_LOGS"):
            for n in [*names, "bridge1"]: pathlib.Path(keep, f"{n}.log").write_text(open(s.log(n), errors="replace").read())
    finally:
        writing.set()
        if writer: writer.join()
        if device: device.close()
        s.stop()


def main():
    with tempfile.TemporaryDirectory(prefix="zb-migrate-parent-") as d:
        try: asyncio.run(run(pathlib.Path(d)))
        except Exception as e: check(f"raised: {type(e).__name__}: {str(e)[:600]}", False)
    if rr.failed: zb.bad(f"{rr.failed} check(s) failed"); return 1
    zb.ok("a new parent table reaches every replica"); return 0


if __name__ == "__main__":
    sys.exit(main())
