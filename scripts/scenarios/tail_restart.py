#!/usr/bin/env python3
"""A client's tail consumers live in NATS's memory, and a NATS restart costs no row.

libzb, then zb-client-ts: the server reports every CDC consumer as `mem_storage`; NATS is
restarted, which forgets them; rows written afterwards reach the same client process. The
position is the client's, so the new consumers start where the replica is, after a random
hold so that a fleet does not ask NATS at once. The bridge's side of a NATS restart: bridge_nats.py.

Needs psql and nats-server, a ReleaseSafe bridge, a ReleaseFast libzb, and a PostgreSQL superuser at
127.0.0.1:${ZB_TEST_PG_PORT:-5432}. Private stack.
"""
import asyncio, os, pathlib, sys, tempfile, time

import nats
import zb
import recreate_recovery as rr
from recreate_recovery import T, Client, Js, Stack, TsClient, check


async def until(pred, budget):
    t0 = time.monotonic()
    while time.monotonic() - t0 < budget:
        if pred(): return round(time.monotonic() - t0, 1)
        await asyncio.sleep(0.25)


async def consumers(stack):
    nc = await nats.connect(stack.url, user_credentials=stack.bridge_creds)
    try:
        jsm = nc.jetstream(domain="hub")
        return [c for s in ("CDC_t_a", "CDC_PUBLIC") for c in await jsm.consumers_info(s)]
    finally:
        await nc.close()


async def run(tmp, kind, name):
    s = Stack(tmp, "tr" + name, 20, {}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
    c = None
    try:
        s.start({"dev-a": "t_a"})
        s.create_table({"t_a": 500}, "a")
        s.bridge_up()
        js = await Js().open(s)
        check(f"{name}: the tenant mapping is published", await js.tenants_ready(s.creds))
        await js.close()
        c = kind(s, name, "dev-a", "t_a")
        c.start()
        want = lambda: dict(l.split("|", 1) for l in s.sql(f"SELECT id, note FROM {T} WHERE tenant_id = 't_a'").splitlines())  # noqa: E731
        first = want()
        check(f"{name}: seeded ({await until(lambda: c.rows() == first, 150)} s)", c.rows() == first)
        s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('live-1', 't_a', 'before')")
        check(f"{name}: a live row arrives", await until(lambda: "live-1" in (c.rows() or {}), 30) is not None)
        got = await consumers(s)
        check(f"{name}: {len(got)} CDC consumer(s), every one in memory", bool(got) and all(x.config.mem_storage for x in got))

        pid, p = c.p.pid, s.procs.pop("nats")
        p.terminate(); p.wait()
        s.spawn("nats", ["nats-server", "-c", str(tmp / f"{s.name}.conf")], dict(os.environ))
        s.wait_log("nats", "Server is ready")
        s.sql(f"INSERT INTO {T} (id, tenant_id, note) SELECT 'after-' || i, 't_a', 'after' FROM generate_series(1, 50) i")
        final = want()
        secs = await until(lambda: c.rows() == final, 90)
        check(f"{name}: the rows written after the restart arrive, the replica exact ({secs} s)", secs is not None)
        check(f"{name}: the same process, still following", c.exited() is None and c.p.pid == pid)
        # A fleet re-creates its consumers over a spread, not all at once (fleet bench, 12,000 devices).
        check(f"{name}: consumers re-opened after a random hold", "consumers re-open in" in open(c.log).read())
    finally:
        if c: c.stop()
        s.stop()


if __name__ == "__main__":
    with tempfile.TemporaryDirectory(prefix="zb-tail-") as d:
        for kind, name in ((Client, "libzb"), (TsClient, "ts")):
            try: asyncio.run(run(pathlib.Path(d), kind, name))
            except Exception as e: check(f"{name} raised: {type(e).__name__}: {str(e)[:400]}", False)
    sys.exit(1 if rr.failed else 0)
