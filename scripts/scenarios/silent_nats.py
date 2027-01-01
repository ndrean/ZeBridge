#!/usr/bin/env python3
"""An idle client whose check NATS does not answer keeps its consumer; one that NATS says is gone is replaced.

An idle tail asks NATS about its consumer every 25 s. Both clients took any failure for "gone" and created another
consumer: during a leader election nobody answers, so a quiet fleet asked for new consumers while the leader was
missing. nats-server is stopped (SIGSTOP) here, not killed: it says nothing, and forgets nothing.

  A  NATS silent across the checks: each client says so, and none takes its consumer for gone
  B  NATS back: a new row arrives, for libzb on the same consumer
  C  the consumers deleted on the server: each client creates another, and gets the next row
  D  what one quiet client costs: STREAM.INFO, CONSUMER.INFO and account requests, counted on NATS

Needs a built bridge, libzb, node with zb-client-ts's packages, PostgreSQL at 127.0.0.1:5432, nats-server.
"""
import re, asyncio, collections, os, pathlib, signal, sys, tempfile, time

import nats
import nkeys

import zb
from consumer_limit import LIBZB, mapped, replica_md5
from hub_fallback_stage2 import mint_client
from soak_smoke import PG_MD5, Fixture

NAMES = ("libzb", "ts")
STREAM = "CDC_soak"


GONE = re.compile("tail consumer gone|no consumer on the server")

async def main():
    fails = []

    def check(ok, label):
        (zb.ok if ok else zb.bad)(label)
        if not ok:
            fails.append(label)

    async def until(seconds, done):
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            r = done()
            if asyncio.iscoroutine(r):
                r = await r
            if r:
                return True
            await asyncio.sleep(.2)
        return False

    with tempfile.TemporaryDirectory(prefix="zb-silent-") as d:
        tmp = pathlib.Path(d)
        s = Fixture(tmp)
        try:
            await s.start()
            keys = dict(l.split("=", 1) for l in (tmp / f"{s.name}-id" / "operator.store").read_text().splitlines() if "=" in l and not l.startswith("#"))
            account = nkeys.from_seed(keys["ACCOUNT_SEED"].encode()).public_key.decode()
            for w in NAMES:
                (tmp / f"{w}.creds").write_text(mint_client(keys["SK_CLIENT_SEED"], account, w, "soak"))
                s.sql(f"INSERT INTO zebridge_user_tenants VALUES ('{w}', 'soak')")
            await mapped(s, NAMES)
            await s.wait_log("bridge", "for 'soak'/'storm_items'")
            nc = await nats.connect(s.url, user_credentials=s.bridge_creds, max_reconnect_attempts=-1)
            js = nc.jetstream(domain="hub", timeout=5)
            for w, args in (("libzb", [sys.executable, "-c", LIBZB]),
                            ("ts", ["node", "--experimental-strip-types", str(zb.ROOT / "scripts/scenarios/fence_client.mts")])):
                s.spawn(w, [*args, s.url, str(tmp / f"{w}.creds"), str(tmp / f"{w}.db"), w, "storm_items"], dict(os.environ))

            def write(name):
                s.sql(f"INSERT INTO storm_items (id, tenant_id, note, updated_at) VALUES ('{name}', 'soak', 'x', clock_timestamp())")

            def equal():
                want = s.sql(PG_MD5)
                return all(replica_md5(tmp / f"{w}.db") == want for w in NAMES)

            async def consumers():
                return {c.name for c in await js.consumers_info(STREAM)}

            write("first")
            if not await until(40, equal):
                raise SystemExit("a client never got PostgreSQL's rows:\n" + "\n".join(s.log(w)[-600:] for w in NAMES))

            # The seed's own short-lived consumers are reaped by the server; what is left is the tails'.
            asked = collections.Counter()

            async def count(m):
                parts = m.subject.split(".API.", 1)[1].split(".")
                asked[" ".join(parts[:2]) if len(parts) > 1 else "account INFO"] += 1
            sub = await nc.subscribe("$JS.*.API.>", cb=count)
            sub2 = await nc.subscribe("$JS.API.>", cb=count)
            quiet = time.monotonic()
            await asyncio.sleep(18)
            await sub.unsubscribe(), await sub2.unsubscribe()

            # A: silent from before the first check (25 s of quiet) until every client has met it once
            server = s.procs["nats"].pid
            os.kill(server, signal.SIGSTOP)
            try:
                said = await until(35, lambda: all("did not answer for consumer" in s.log(w) for w in NAMES))
            finally:
                os.kill(server, signal.SIGCONT)
            for w in NAMES:
                check("did not answer for consumer" in s.log(w), f"A  {w}: says that NATS did not answer")
            await asyncio.sleep(12)       # the next check, answered
            if keep := os.environ.get("ZB_KEEP_LOGS"):
                for w in NAMES:
                    pathlib.Path(keep, f"{w}.log").write_text(s.log(w))
            for w in NAMES:
                check(said and not GONE.search(s.log(w)), f"A  {w}: does not take the silence for a consumer that is gone")
            tail = re.findall(r"CDC_soak: tail consumer (\S+)", s.log("libzb"))[-1]
            check(tail in await consumers(), "A  libzb: its consumer is still there")
            # zb-client-ts opens new ones here all the same, once NATS answers: its connection check (rtt) failed, so it re-syncs.

            # B
            write("after-silence")
            check(await until(15, equal), "B  a row written after the silence is in both replicas")
            check(re.findall(r"CDC_soak: tail consumer (\S+)", s.log("libzb"))[-1] == tail, "B  libzb: on the same consumer")

            # C
            for name in await consumers():
                await js.delete_consumer(STREAM, name)

            async def replaced():
                return len(await consumers()) >= len(NAMES)
            back = await until(60, replaced)
            write("after-deletion")
            check(back and await until(20, equal), f"C  deleted consumers are replaced ({len(await consumers())}), and the next row arrives")
            print(f"  D  requests in 18 s with both clients quiet: {dict(asked)}")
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
