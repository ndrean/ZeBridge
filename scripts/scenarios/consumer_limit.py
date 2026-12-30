#!/usr/bin/env python3
"""A stream at its consumer limit: a client NATS refuses waits, longer each time, and heals once there is room.

On a private stack, one libzb and one zb-client-ts client hold tenant `soak`'s rows. The snapshot stream
(OBJ_gen-soak) is then filled with idle consumers to nats-server's limit (1,000) and the table is re-seeded
(zebridge_reseed) while rows keep coming: the new full is cut behind what the clients applied, so taking it is a
fence, and NATS refuses the reader of its object.

  A  refused for 40 s, each client asks a handful of times, not at every poll
  B  and leaves a handful of consumers on its CDC streams: a fence drops the tail, a client cannot delete a
     consumer, so a retry at every poll fills those streams too (2026-12-29: 110 clients were enough, and new
     ones stayed without their rows)
  C  there is room again: each seeds by itself and holds PostgreSQL's rows

Needs a built bridge and libzb (ZB_LIBZB), node with zb-client-ts's packages, PostgreSQL at 127.0.0.1:5432, nats-server.
"""
import asyncio, hashlib, os, pathlib, re, sqlite3, subprocess, sys, tempfile, time

import nats
import nkeys
from nats.js.api import ConsumerConfig
from nats.js.errors import APIError

import zb
from hub_fallback_stage2 import LIBRARY, mint_client
from soak_smoke import PG_MD5, Fixture

REFUSED_S, HANDFUL = 40, 12
REFUSED = r"MaximumConsumersLimit|maximum consumers limit reached"
SEEDED = r"storm_items: seeded \d+ row|Seeded storm_items from generation chain"
LIBZB = """
import sys, time
from zebridge import ZeBridge
url, creds, db, who, table = sys.argv[1:]
ZeBridge(nats_url=url, creds_path=creds, db_path=db, principal=who, js_domain="hub", tables=[table])
time.sleep(3600)
"""


def replica_md5(db):
    try:
        with sqlite3.connect(f"file:{db}?mode=ro", uri=True, timeout=5) as c:
            rows = c.execute("SELECT id, note FROM storm_items WHERE tenant_id = 'soak' AND deleted_at IS NULL").fetchall()
    except sqlite3.OperationalError:  # no table yet
        return None
    return hashlib.md5(",".join(f"{i}:{n}" for i, n in sorted(rows)).encode()).hexdigest()


async def mapped(s, names):
    """Until NATS holds each principal's tenants. The bridge's "published to KV" line comes earlier, when the change
    is queued: a client opened on it can find no tenant yet, and one with fixed credentials then never gets one."""
    nc = await nats.connect(s.url, user_credentials=s.bridge_creds)
    js = nc.jetstream(domain="hub")
    for w in names:
        for left in range(100, -1, -1):
            try:
                await js.get_last_msg("KV_tenants", f"$KV.tenants.{w}")
                break
            except nats.js.errors.NotFoundError:
                if not left:
                    raise
                await asyncio.sleep(.2)
    await nc.close()


async def main():
    fails = []

    def check(ok, label):
        (zb.ok if ok else zb.bad)(label)
        if not ok:
            fails.append(label)

    with tempfile.TemporaryDirectory(prefix="zb-climit-") as d:
        tmp = pathlib.Path(d)
        s = Fixture(tmp)
        try:
            await s.start()
            keys = dict(l.split("=", 1) for l in (tmp / f"{s.name}-id" / "operator.store").read_text().splitlines() if "=" in l and not l.startswith("#"))
            account = nkeys.from_seed(keys["ACCOUNT_SEED"].encode()).public_key.decode()
            names = ("libzb", "ts")
            for w in names:
                (tmp / f"{w}.creds").write_text(mint_client(keys["SK_CLIENT_SEED"], account, w, "soak"))
                s.sql(f"INSERT INTO zebridge_user_tenants VALUES ('{w}', 'soak')")
            await mapped(s, names)

            def write():
                s.sql("INSERT INTO storm_items (id, tenant_id, note, updated_at) VALUES ('w-' || gen_random_uuid(), 'soak', 'x', clock_timestamp()); "
                      "INSERT INTO s2_row (id, v) VALUES (gen_random_uuid(), 1)")

            async def equal(seconds, seeded_after=dict.fromkeys(names, 0)):
                """Seconds until each client has seeded (its log, from there on) and holds PostgreSQL's rows (nothing is being written)."""
                t, want, took = time.monotonic(), s.sql(PG_MD5), {}
                while len(took) < len(names) and time.monotonic() - t < seconds:
                    for w in names:
                        if w not in took and re.search(SEEDED, s.log(w)[seeded_after[w]:]) and replica_md5(tmp / f"{w}.db") == want:
                            took[w] = round(time.monotonic() - t)
                    await asyncio.sleep(.3)
                return took

            env = dict(os.environ, ZB_LIB=str(LIBRARY))
            for w, args in (("libzb", [sys.executable, "-c", LIBZB]),
                            ("ts", ["node", "--experimental-strip-types", str(zb.ROOT / "scripts/scenarios/fence_client.mts")])):
                s.spawn(w, [*args, s.url, str(tmp / f"{w}.creds"), str(tmp / f"{w}.db"), w, "storm_items"], env)
            write()
            check(len(took := await equal(40)) == 2, f"both clients hold PostgreSQL's rows ({took})")

            nc = await nats.connect(s.url, user_credentials=s.bridge_creds)
            js = nc.jetstream(domain="hub")
            idle = []
            try:
                while True:
                    idle.append((await js.add_consumer("OBJ_gen-soak", ConsumerConfig(inactive_threshold=600))).name)
            except APIError as e:
                check(e.err_code == 10026, f"OBJ_gen-soak is full: {len(idle)} consumers of ours, then '{e.description}'")

            async def tails():
                """Consumers per client on its two CDC streams: libzb names its own `zbz…`."""
                n = dict.fromkeys(names, 0)
                for stream in ("CDC_soak", "CDC_PUBLIC"):
                    offset = 0
                    while page := await js.consumers_info(stream, offset=offset):
                        offset += len(page)
                        for c in page:
                            n["libzb" if c.name.startswith("zbz") else "ts"] += 1
                return n

            before, seen = await tails(), {w: len(s.log(w)) for w in names}
            s.sql("SELECT zebridge_reseed('storm_items')")
            end = time.monotonic() + REFUSED_S
            while time.monotonic() < end:
                write()
                await asyncio.sleep(.2)
            after = await tails()
            for w in names:
                log = s.log(w)[seen[w]:]
                fences, refused = log.count("fence prepared"), len(re.findall(REFUSED, log))
                check(s.procs[w].poll() is None and 1 <= refused <= HANDFUL, f"A  {w}: refused {refused} time(s) in {REFUSED_S} s ({fences} fence(s) prepared)")
                check(after[w] - before[w] <= HANDFUL, f"B  {w}: it left {after[w] - before[w]} consumers on its CDC streams")

            for name in idle[:200]:
                await js.delete_consumer("OBJ_gen-soak", name)
            # The rows alone prove nothing here: the live tail kept them right. The new full must land too.
            took = await equal(100, {w: len(s.log(w)) for w in names})
            check(len(took) == 2, f"C  both took the new full and hold PostgreSQL's rows, seconds after there was room: {took}")
            if keep := os.environ.get("ZB_KEEP_LOGS"):
                for w in names:
                    pathlib.Path(keep, f"{w}.log").write_text(s.log(w))
            await nc.close()
        finally:
            s.stop()
    print("PASS" if not fails else f"FAIL: {fails}")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
