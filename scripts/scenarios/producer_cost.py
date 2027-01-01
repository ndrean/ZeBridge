#!/usr/bin/env python3
"""What the snapshot producer spends on tenants where nothing changed (a measurement, not a pass/fail scenario).

  producer_cost.py round TENANTS ROWS     one quiet round: seconds, NATS requests, PostgreSQL time by the clock.
                                          ZB_TEST_PG_DELAY_MS=29 puts PostgreSQL 29 ms away: the difference between
                                          the two durations, over 29 ms, is the number of round trips
  producer_cost.py born TENANTS ROWS      a new tenant's first row: seconds until its chain is published
  producer_cost.py tombstones LIVE DEAD   the same full without, then with DEAD deleted rows in PostgreSQL

Runs a bridge: never beside another test that does. Needs what many_tenants.py needs.
"""
import asyncio, collections, os, pathlib, sys, tempfile, time

import nats

import zb
from soak_smoke import BRIDGE, Fixture, port

MODE, A, B = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
CADENCE = 5     # under the edge watch's shortest interval: a round is measured without it


async def main():
    os.environ.update(CDC_MAX_BYTES="4194304", READINGS_MAX_BYTES="4194304")
    with tempfile.TemporaryDirectory(prefix="zb-cost-") as d:
        tmp = pathlib.Path(d)
        s = Fixture(tmp)

        def log():
            return (tmp / f"{s.name}-bridge.log").read_text(errors="replace")

        async def wait(what, seconds):
            end = time.monotonic() + seconds
            while time.monotonic() < end:
                if r := what():
                    return r
                if s.procs["bridge"].poll() is not None:
                    raise SystemExit("the bridge stopped:\n" + log()[-1500:])
                await asyncio.sleep(.01)
            raise SystemExit(f"nothing after {seconds} s:\n" + log()[-1500:])

        def rounds():
            return log().count("🧬 tick: ")

        async def next_round(seconds=400):
            seen = rounds()
            await wait(lambda: rounds() > seen, seconds)
            return time.monotonic()

        def fill(first, last, rows):
            s.sql(f"INSERT INTO storm_items (id, tenant_id, note, updated_at) SELECT 't' || t || '-' || r, 't-' || lpad(t::text, 4, '0'), repeat('x', 100), now() - interval '1 hour' "
                  f"FROM generate_series({first}, {last}) t, generate_series(1, {rows}) r; ANALYZE storm_items")

        try:
            await s.start()
            s.procs["bridge"].terminate()
            s.procs["bridge"].wait(timeout=30)
            s.env.update(LOG_LEVEL="debug", GENERATION_CADENCE_SECONDS=str(CADENCE))
            if rtt := float(os.environ.get("ZB_TEST_PG_DELAY_MS") or 0):
                far = port()
                s.spawn("pglink", [sys.executable, str(zb.ROOT / "scripts/scenarios/netem.py"), "--listen", str(far), "--to", "127.0.0.1:5432", "--delay-ms", str(rtt / 2)], dict(os.environ))
                await s.wait_log("pglink", "listening", 10)
                for k in ("DATABASE_READER_URL", "DATABASE_WRITER_URL"):
                    s.env[k] = s.env[k].replace(":5432/", f":{far}/")
            s.spawn("bridge", [str(BRIDGE), "--pub", "hf2_pub", "--slot", s.name + "_slot", "--port", str(s.http)], s.env)
            await s.wait_log("bridge", "Ready! Pulling mutations")
            nc = await nats.connect(s.url, user_credentials=s.bridge_creds)
            js = nc.jetstream(domain="hub", timeout=10)
            if MODE in ("round", "born"):
                s.sql(f"INSERT INTO zebridge_user_tenants (principal, tenant_id) SELECT 'p-' || i, 't-' || lpad(i::text, 4, '0') FROM generate_series(1, {A}) AS i")
                fill(1, A, B)
                chains = lambda: int(s.sql("SELECT count(DISTINCT tenant) FROM zebridge_generations WHERE tenant LIKE 't-%'"))
                end = time.monotonic() + 600
                while chains() < A and time.monotonic() < end:
                    await asyncio.sleep(1)
                print(f"{A} tenants, {B} rows each: {chains()} chains")
            if MODE == "round":
                # Quiet once a round leaves no new generation behind
                gens, same = -1, 0
                while same < 2:
                    n = int(s.sql("SELECT count(*) FROM zebridge_generations"))
                    gens, same = n, same + 1 if n == gens else 0
                    await next_round()
                asked = collections.Counter()

                async def count(m):
                    p = m.subject.split(".")
                    asked[" ".join(p[3:5]) if p[1] != "API" else " ".join(p[2:4])] += 1
                subs = [await nc.subscribe(x, cb=count) for x in ("$JS.API.>", "$JS.hub.API.>")]
                t0 = await next_round()
                asked.clear()
                t1 = await next_round()
                took = t1 - t0 - CADENCE
                pairs = log().rsplit("🧬 tick: ", 1)[1].split("\n")[0]
                new = int(s.sql("SELECT count(*) FROM zebridge_generations")) - gens
                print(f"  a quiet round: {took:.2f} s, {took / A * 1000:.1f} ms a tenant, {new} new generations | {pairs}")
                print(f"  NATS requests: {sum(asked.values())} {dict(asked)}")
                for x in subs:
                    await x.unsubscribe()
            elif MODE == "born":
                await next_round()
                t = time.monotonic()
                s.sql("INSERT INTO zebridge_user_tenants (principal, tenant_id) VALUES ('new', 'newborn'); INSERT INTO storm_items (id, tenant_id, note) VALUES ('nb', 'newborn', 'x')")
                kv = await js.key_value("generations")
                while time.monotonic() < t + 400:
                    try:
                        await kv.get("newborn.storm_items")
                        break
                    except nats.js.errors.KeyNotFoundError:
                        await asyncio.sleep(.05)
                print(f"  its chain after {time.monotonic() - t:.2f} s")
            else:
                # a tenant nobody belongs to has no stream, and no chain
                s.sql("INSERT INTO zebridge_user_tenants (principal, tenant_id) VALUES ('soak-1', 'soak')")
                await next_round()
                s.sql(f"INSERT INTO storm_items (id, tenant_id, note, updated_at) SELECT 'live-' || r, 'soak', md5(r::text), now() - interval '3 days' FROM generate_series(1, {A}) r; ANALYZE storm_items")
                for dead in (0, B):
                    if dead:
                        s.sql(f"INSERT INTO storm_items (id, tenant_id, note, updated_at, deleted_at) SELECT 'dead-' || r, 'soak', md5(r::text), now() - interval '3 days', now() - interval '3 days' FROM generate_series(1, {dead}) r; ANALYZE storm_items")
                    await next_round(), await next_round()
                    mark = len(log())
                    s.sql("SELECT zebridge_reseed('storm_items')")
                    await next_round(), await next_round(), await next_round()
                    print(f"{A} live rows, {dead} deleted:")
                    for line in log()[mark:].splitlines():
                        if "storm_items" in line and "bytes" in line:
                            print("  ", line[:400])
            await nc.close()
        finally:
            if os.environ.get("ZB_KEEP_LOGS"):
                pathlib.Path(os.environ["ZB_KEEP_LOGS"], "producer_cost.log").write_text(log())
            s.stop()


asyncio.run(main())
