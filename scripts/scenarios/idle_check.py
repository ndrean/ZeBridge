#!/usr/bin/env python3
"""A message stored while an idle client asks the server whether it is caught up is applied, not skipped.

An idle tail asks two questions: what waits for my consumer, and where does the stream end. nats-server stores a
message first and tells the stream's consumers after, so with thousands of them "nothing waits" can be older than
the end. The client moved its position to that end; the message, delivered a moment later, stood at the position
and was dropped as a redelivery (2026-12-29: 3,000 clients, one replica missed one update for good).

Here the fault hook holds each client between the two questions while a row is written, so libzb meets the race every time.
zb-client-ts goes on receiving while it is held: it has the same rule, but passes with the old one too.

  A  (twice: at a tail's first idle check, then with a remembered end) both clients hold PostgreSQL's rows
  B  the position still follows a stream that carries only other tables' messages (CDC_PUBLIC)

Needs a built bridge, libzb's fault build (cd libzb && zig build -Doptimize=ReleaseFast -Dtest-faults=true
-p zig-out-faults), node with zb-client-ts's packages, PostgreSQL at 127.0.0.1:5432, nats-server.
"""
import asyncio, os, pathlib, sqlite3, sys, tempfile, time

import nats
import nkeys

import zb
from consumer_limit import LIBZB, mapped, replica_md5
from hub_fallback_stage2 import mint_client
from recreate_recovery import FAULT_LIBRARY
from soak_smoke import PG_MD5, Fixture

NAMES = ("libzb", "ts")


def position(db, stream):
    for table in ("_zbz_stream_seq", "_zebridge_stream_seq"):
        try:
            with sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=5) as c:
                return (c.execute(f"SELECT last_seq FROM {table} WHERE stream = ?", (stream,)).fetchone() or (0,))[0]
        except sqlite3.OperationalError:
            pass
    return 0


async def main():
    fails = []

    def check(ok, label):
        (zb.ok if ok else zb.bad)(label)
        if not ok:
            fails.append(label)

    async def until(seconds, done):
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            if done():
                return True
            await asyncio.sleep(.2)
        return done()

    with tempfile.TemporaryDirectory(prefix="zb-idle-") as d:
        tmp = pathlib.Path(d)
        s = Fixture(tmp)
        try:
            await s.start()
            keys = dict(l.split("=", 1) for l in (tmp / f"{s.name}-id" / "operator.store").read_text().splitlines() if "=" in l and not l.startswith("#"))
            account = nkeys.from_seed(keys["ACCOUNT_SEED"].encode()).public_key.decode()
            pause = {w: tmp / f"{w}.pause" for w in NAMES}
            for w in NAMES:
                pause[w].touch()
                (tmp / f"{w}.creds").write_text(mint_client(keys["SK_CLIENT_SEED"], account, w, "soak"))
                s.sql(f"INSERT INTO zebridge_user_tenants VALUES ('{w}', 'soak')")
            await mapped(s, NAMES)
            # The rows written before the mapping are in the chain alone, and a client held at its first idle check
            # does not look for one again: it must find it when it opens.
            await s.wait_log("bridge", "for 'soak'/'storm_items'")
            for w, args in (("libzb", [sys.executable, "-c", LIBZB]),
                            ("ts", ["node", "--experimental-strip-types", str(zb.ROOT / "scripts/scenarios/fence_client.mts")])):
                s.spawn(w, [*args, s.url, str(tmp / f"{w}.creds"), str(tmp / f"{w}.db"), w, "storm_items"],
                        dict(os.environ, ZB_LIB=str(FAULT_LIBRARY), ZB_TEST_IDLE_PAUSE_FILE=str(pause[w])))

            def write(name):
                s.sql(f"INSERT INTO storm_items (id, tenant_id, note, updated_at) VALUES ('{name}', 'soak', 'x', clock_timestamp())")

            def equal():
                want = s.sql(PG_MD5)
                return all(replica_md5(tmp / f"{w}.db") == want for w in NAMES)
            write("first")
            if not await until(40, equal):
                raise SystemExit("a client never got PostgreSQL's rows:\n" + "\n".join(s.log(w)[-600:] for w in NAMES))

            nc = await nats.connect(s.url, user_credentials=s.bridge_creds)
            js = nc.jetstream(domain="hub")

            for stream in ("CDC_soak", "CDC_PUBLIC"):   # the fixture keeps messages for seconds: gone before the next idle check
                config = (await js.stream_info(stream)).config
                config.max_age = 600
                await js.update_stream(config)

            async def end(stream):
                return (await js.stream_info(stream)).state.last_seq

            for n in (1, 2):
                seen = {w: s.log(w).count("test: idle check") if n > 1 else 0 for w in NAMES}  # the first may have begun
                for w in NAMES:
                    pause[w].touch()
                held = await until(70, lambda: all(s.log(w).count("test: idle check") > seen[w] for w in NAMES))
                before = await end("CDC_soak")
                write(f"idle-{n}")
                while await end("CDC_soak") == before:
                    await asyncio.sleep(.05)
                for w in NAMES:
                    pause[w].unlink()
                await until(10, equal)
                for w in NAMES:
                    check(held and replica_md5(tmp / f"{w}.db") == s.sql(PG_MD5), f"A{n} {w}: the row stored during its idle check is in the replica")

            s.sql("INSERT INTO s2_row (id, v) VALUES (gen_random_uuid(), 1)")
            await asyncio.sleep(2)
            to = await end("CDC_PUBLIC")
            await until(75, lambda: all(position(tmp / f"{w}.db", "CDC_PUBLIC") >= to for w in NAMES))
            for w in NAMES:
                check((at := position(tmp / f"{w}.db", "CDC_PUBLIC")) >= to, f"B  {w}: position {at} on CDC_PUBLIC, whose messages are other tables' (end {to})")
            if keep := os.environ.get("ZB_KEEP_LOGS"):
                for w in NAMES:
                    pathlib.Path(keep, f"{w}.log").write_text(s.log(w))
            await nc.close()
        finally:
            s.stop()
    print("PASS" if not fails else f"FAIL: {fails}")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
