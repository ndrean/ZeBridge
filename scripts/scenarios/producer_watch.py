#!/usr/bin/env python3
"""Between two rounds, the snapshot producer's watch reads every stream from one list, and still acts on what it sees.

It used to ask NATS for each stream by itself at every scan. Here the tenants' streams are on the list's second page
(JetStream gives 256 a request), and a round comes every 60 s, a scan every 15:

  A  a scan over quiet tenants asks about no stream by itself, and cuts nothing
  B  a stream pruned past its tenant's cut: that tenant gets a new cut from the watch, before the next round; no other

A private stack; needs a PostgreSQL superuser at 127.0.0.1, nats-server and a built bridge.
ZB_BRIDGE_BIN runs another bridge: one from before the change fails A.
"""
import asyncio, os, pathlib, re, sys, tempfile, time

import recreate_recovery as rr
from recreate_recovery import Js, Stack, T, check

TENANTS = [f"t{i:02d}" for i in range(1, 9)]


async def run(s):
    s.start({f"p{t}": t for t in TENANTS})
    s.sql("".join(f"CREATE TABLE {x} (id text PRIMARY KEY, tenant_id text NOT NULL, updated_at timestamptz NOT NULL DEFAULT now(), deleted_at timestamptz);"
                  f"SELECT count(*) FROM zebridge_enable('public.{x}', writable => true, tenant_col => 'tenant_id', version_col => 'updated_at', "
                  f"tombstone_col => 'deleted_at', generations => {g}, publication => 'rr_pub', dry_run => false);" for x, g in ((T, "true"), ("other", "false")))
          + f"INSERT INTO {T} SELECT t || '-1', t, now() - interval '1 hour' FROM unnest(ARRAY{TENANTS}) t;")
    if b := os.environ.get("ZB_BRIDGE_BIN"): s.bridge_bin = b
    s.env["LOG_LEVEL"] = "debug"
    label = s.bridge_up()
    js = await Js().open(s)
    for i in range(300): await js.js.add_stream(name=f"CDC_a{i:03d}", subjects=[f"cdc.a{i:03d}.>"])
    s.bridge_down(label)
    label = s.bridge_up()
    text = lambda: open(s.log(label), errors="replace").read()
    ticks = lambda: text().count("🧬 tick: ")
    gens = lambda: dict(x.split("|") for x in s.sql(f"SELECT tenant, max(gen) FROM zebridge_generations WHERE tbl = '{T}' GROUP BY 1").splitlines())

    async def until(f, seconds):
        end = time.monotonic() + seconds
        while time.monotonic() < end:
            if f(): return True
            await asyncio.sleep(.1)
        return False
    # the first round, then whatever it did not find settled
    check("every tenant has a chain", await until(lambda: ticks() >= 1 and all(t in gens() for t in TENANTS), 60))
    seen, before = len(text()), gens()
    lists = lambda: text()[seen:].count("API.STREAM.LIST")
    check("A: the watch lists the streams", await until(lambda: lists() >= 2, 25))
    asked = re.findall(r"API\.STREAM\.INFO\.CDC_\w+", text()[seen:])
    check(f"A: and asks about none by itself ({len(asked)})", not asked)
    check("A: and cuts nothing", gens() == before)

    n, had = ticks(), (await js.stream("CDC_t05"))["last"]
    s.sql("INSERT INTO other (id, tenant_id) VALUES ('1', 't05'); INSERT INTO other (id, tenant_id) VALUES ('2', 't05')")
    for _ in range(100):
        if (await js.stream("CDC_t05"))["last"] >= had + 2: break
        await asyncio.sleep(.05)
    await js.js.purge_stream("CDC_t05")
    got = await until(lambda: gens().get("t05") != before["t05"], 25)
    after = gens()
    check(f"B: a stream pruned past the cut: the watch cuts again ({before['t05']} -> {after['t05']}), no round in between", got and ticks() == n and "'t05'/'" in text()[seen:] and "cutting early" in text()[seen:])
    check("B: for that tenant only", {t for t in after if after[t] != before.get(t)} == {"t05"})
    await js.close()


def main():
    with tempfile.TemporaryDirectory(prefix="zb-watch-") as d:
        s = Stack(pathlib.Path(d), f"pw{os.getpid()}", 60, {}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
        try: asyncio.run(run(s))
        except Exception as e: check(f"raised: {type(e).__name__}: {str(e)[:600]}", False)
        finally: s.stop()
    print("PASS" if not rr.failed else f"FAIL ({rr.failed})")
    return 1 if rr.failed else 0


if __name__ == "__main__":
    sys.exit(main())
