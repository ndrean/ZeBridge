#!/usr/bin/env python3
"""NATS is killed while devices write chains: the chains arrive in order, few writes wait in PostgreSQL.

Twelve libzb devices, each writing one chain (every write names the one before) at 20 writes/s. NATS is killed (SIGKILL)
and comes back after 3 s. An ordered write that arrives before its predecessor is parked in PostgreSQL and released one
at a time: exact, but slow. Checks: every write lands once, every outbox empties, and how many were parked.

Usage:  python scripts/scenarios/nats_kill_order.py        (about 40 s)
Needs PostgreSQL (ZB_TEST_PG_PORT, 5432), nats-server, zig-out/bin/bridge, libzb. Private stack.
"""
import asyncio, os, pathlib, sys, tempfile, threading, time, uuid

import zb
import recreate_recovery as rr
from clients import Lib
from recreate_recovery import Js, Stack, check

DEVICES, RATE, BEFORE, AFTER, AWAY = 12, 20, 6, 10, 3


def device(name, s, tmp, ids, left, start, stop, give_up, errors):
    c = None
    try:
        c = Lib(str(tmp / f"{name}.db"), ["chain_row"], client_id=name, principal=name, creds=s.creds[name], nats_url=s.url)
        start.wait()
        last, due = None, time.monotonic()
        while time.monotonic() < give_up[0]:
            now = time.monotonic()
            while due <= now and not stop.is_set():
                i = str(uuid.uuid4())
                r = c.mutate("chain_row", "INSERT", {"id": i}, {"note": name}, after=last)
                last = r["msgId"]; ids.append(i); due += 1 / RATE
            c.poll(20)
            left[name] = c.q("SELECT count(*) FROM _zebridge_outbox")[0][0]
            if stop.is_set() and left[name] == 0: break
    except BaseException as e:  # noqa: BLE001  a thread's failure must reach the checks
        errors.append(f"{name}: {type(e).__name__}: {e}")
    finally:
        if c: c.close()


async def run(tmp):
    s = Stack(tmp, f"nk{os.getpid()}", 3600, {}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
    names = [f"dev{i:02d}" for i in range(DEVICES)]
    start, stop, give_up, errors, left, ids, threads = threading.Event(), threading.Event(), [time.monotonic() + 600], [], {}, [], []

    def nats_up():
        s.spawn("nats", ["nats-server", "-c", str(tmp / f"{s.name}.conf")], dict(os.environ))
        s.wait_log("nats", "Server is ready")

    parked = lambda: int(s.sql("SELECT count(*) FROM parks"))  # noqa: E731
    try:
        s.start(dict.fromkeys(names, "_default"))
        s.sql("CREATE TABLE chain_row (id uuid PRIMARY KEY, note text, updated_at timestamptz NOT NULL DEFAULT now());"
              "CREATE TABLE parks (at timestamptz DEFAULT clock_timestamp()); CREATE FUNCTION parked() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = public AS "
              "$$ BEGIN INSERT INTO parks DEFAULT VALUES; RETURN NEW; END $$;"
              "CREATE TRIGGER parked AFTER INSERT ON zebridge_private.mutation_parked FOR EACH ROW EXECUTE FUNCTION parked();"
              "SELECT * FROM zebridge_enable('public.chain_row', public_reason => 'chain fixture', writable => true, version_col => 'updated_at', "
              "allow_physical_deletes => true, generations => true, publication => 'rr_pub', dry_run => false);"
              "INSERT INTO chain_row (id, note) VALUES (gen_random_uuid(), 'seed')")
        label = s.bridge_up(); s.wait_log(label, "Ready! Pulling mutations")
        js = await Js().open(s)
        check("the tenant mapping is published", await js.tenants_ready(s.creds)); await js.close()
        threads = [threading.Thread(target=device, args=(n, s, tmp, ids, left, start, stop, give_up, errors)) for n in names]
        for t in threads: t.start()
        await asyncio.sleep(6); start.set()
        await asyncio.sleep(BEFORE)
        steady = parked()
        p = s.procs.pop("nats"); p.kill(); p.wait(); killed = time.monotonic()
        await asyncio.sleep(AWAY); nats_up()
        await asyncio.sleep(AFTER); stop.set(); stopped = time.monotonic(); give_up[0] = stopped + 120
        for t in threads: await asyncio.to_thread(t.join)
        took = time.monotonic() - stopped
        check(f"no device failed {errors[:3]}", not errors)
        check(f"every outbox is empty {took:.1f} s after the last write ({sum(left.values())} left)", len(left) == DEVICES and not any(left.values()))
        rows = int(s.sql("SELECT count(*) FROM chain_row WHERE note LIKE 'dev%'"))
        check(f"{len(ids)} writes, {rows} rows", rows == len(ids) > 0)
        waiting = s.sql("SELECT count(*) FROM zebridge_private.mutation_parked")
        n = parked() - steady
        print(f"  parked: {steady} before the kill, {n} after it, of {len(ids)} writes; {waiting} still waiting")
        # 91 when a reconnection sent the writes tried least first, 0 in the order they were made (2027-01-01)
        check(f"at most one write for each device waited for another ({n})", n <= DEVICES and waiting == "0")
    finally:
        start.set(); stop.set(); give_up[0] = 0
        for t in threads: t.join()
        s.stop()


def main():
    with tempfile.TemporaryDirectory(prefix="zb-nkill-") as d:
        try: asyncio.run(run(pathlib.Path(d)))
        except Exception as e: check(f"raised: {type(e).__name__}: {str(e)[:600]}", False)
    if rr.failed: zb.bad(f"{rr.failed} check(s) failed"); return 1
    zb.ok("after a NATS kill, chains arrive in order"); return 0


if __name__ == "__main__":
    sys.exit(main())
