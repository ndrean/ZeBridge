#!/usr/bin/env python3
"""A round of the snapshot producer costs what changed, not what exists, and it still notices every change.

A visit to one tenant is about 34 round trips to PostgreSQL before it finds that nothing moved: 29 ms away, one
second a tenant, and 2,000 quiet tenants took half an hour. The producer now asks once per table which tenants
changed. What that could break is a change nobody notices, so each kind is made here, on its own tenant:

  A  PostgreSQL 29 ms away, every tenant quiet: a round takes a few seconds, not one a tenant, asks NATS about no
     stream by itself, and builds nothing
  B  one tenant at a time: a row added, updated, deleted; its manifest lost; its snapshot's object, or their whole bucket, lost; its stream
     pruned past its cut. That tenant gets a new generation (a full where its chain is broken), the untouched none
  C  all of them: CDC_PUBLIC pruned past the cut, a reseed, a column added, a row of the open tenant, a TRUNCATE
  D  a policy that hides rows still blocks quiet tenants, and its removal lets them publish again

A private stack; needs a PostgreSQL superuser at 127.0.0.1, nats-server and a built bridge.
ZB_BRIDGE_BIN runs another bridge: one from before the change fails A.
"""
import asyncio, base64, os, pathlib, re, sys, tempfile, time

RTT = float(os.environ.pop("ZB_TEST_PG_DELAY_MS", None) or 29)     # part A only: the bridge of the others is near

import recreate_recovery as rr
import zb
from recreate_recovery import Js, Stack, T, check, note

N, CADENCE = 16, 3      # under the edge watch's shortest interval: what is seen here is the round's own work
TENANTS = [f"t{i:02d}" for i in range(1, N + 1)]


async def run(s):
    s.start({f"p{t}": t for t in TENANTS})
    s.sql(f"CREATE TABLE {T} (id text PRIMARY KEY, tenant_id text NOT NULL, note text, updated_at timestamptz NOT NULL DEFAULT now(), deleted_at timestamptz);"
          f"CREATE TABLE other (id text PRIMARY KEY, tenant_id text NOT NULL, updated_at timestamptz NOT NULL DEFAULT now(), deleted_at timestamptz);"
          # an hour old: a table devices write to is read again for the version tolerance after a write
          f"INSERT INTO {T} SELECT t || '-' || i, t, 'x', now() - interval '1 hour' FROM unnest(ARRAY{TENANTS}) t, generate_series(1, 5) i;"
          + "".join(f"SELECT count(*) FROM zebridge_enable('public.{x}', writable => true, tenant_col => 'tenant_id', version_col => 'updated_at', "
                    f"tombstone_col => 'deleted_at', generations => {g}, publication => 'rr_pub', dry_run => false);" for x, g in ((T, "true"), ("other", "false"))))
    if b := os.environ.get("ZB_BRIDGE_BIN"): s.bridge_bin = b
    s.env["LOG_LEVEL"] = "debug"
    label = s.bridge_up()
    js = await Js().open(s)
    text = lambda: open(s.log(label), errors="replace").read()

    def chains():
        """{tenant: (newest generation, is it a full)}"""
        rows = s.sql(f"SELECT DISTINCT ON (tenant) tenant, gen, has_full FROM zebridge_generations WHERE tbl = '{T}' AND retired_at IS NULL ORDER BY tenant, gen DESC")
        return {t: (int(g), f == "t") for t, g, f in (x.split("|") for x in rows.splitlines()) if t in TENANTS}

    async def rounds(n, budget=90):
        want, end = text().count("🧬 tick: ") + n, time.monotonic() + budget
        while text().count("🧬 tick: ") < want:
            if time.monotonic() > end: raise RuntimeError(f"no round in {budget} s")
            await asyncio.sleep(.02)
        return time.monotonic()

    async def quiet():
        """Until two rounds in a row build nothing."""
        was, same = None, 0
        for _ in range(20):
            await rounds(1)
            now = chains()
            same = same + 1 if now == was and len(now) == N else 0
            was = now
            if same == 2: return True
        return False
    check(f"{N} tenants have a chain, and then nothing moves", await quiet())
    s.bridge_down(label)

    near, far = dict(s.env), None
    os.environ["ZB_TEST_PG_DELAY_MS"] = str(RTT)
    far = s.far_pg_port()
    for k in ("DATABASE_READER_URL", "DATABASE_WRITER_URL"): s.env[k] = s.env[k].replace(f":{s.pg_port}/", f":{far}/")
    label = s.bridge_up()
    await rounds(1)
    before = chains()
    # JetStream lists 256 streams a page, by name: these push the tenants' own to the second page
    for i in range(300): await js.js.add_stream(name=f"CDC_a{i:03d}", subjects=[f"cdc.a{i:03d}.>"])
    await rounds(1)
    seen = len(text())
    t0 = await rounds(1); took = await rounds(1) - t0 - CADENCE
    asked = re.findall(r"API\.STREAM\.INFO\.(\w*_t\d\d|\w*-t\d\d) ", text()[seen:])
    check(f"A: and not one STREAM.INFO about a tenant ({len(asked)}): the streams are listed, 256 a request", not asked)
    check(f"A: PostgreSQL {RTT:.0f} ms away, {N} quiet tenants: a round takes {took:.1f} s", took < 5)
    check("A: and builds nothing", chains() == before)
    s.bridge_down(label)
    s.env = near
    label = s.bridge_up()
    await rounds(1)

    touched = set()     # written to: read again for the version tolerance, so they may build again

    async def one(tenant, what, act, full):
        before = chains()
        r = act()
        if asyncio.iscoroutine(r): await r
        touched.add(tenant)
        await rounds(2)
        now = chains()
        others = [t for t in TENANTS if t not in touched and now[t] != before[t]]
        gens = s.sql(f"SELECT bool_or(has_full) FROM zebridge_generations WHERE tbl = '{T}' AND tenant = '{tenant}' AND gen > {before[tenant][0]}")
        check(f"B: {what}: {tenant} gets a new {'full' if full else 'generation'} ({before[tenant][0]} -> {now[tenant][0]})", now[tenant][0] > before[tenant][0] and (not full or gens == "t"))
        check(f"B: {what}: no other tenant does {others or ''}", not others)
        m = await js.manifest(tenant)
        check(f"B: {what}: and clients are given it", bool(m) and m["gen"] >= before[tenant][0] + 1)

    async def lose_object():
        m = await js.manifest("t05")
        name = base64.urlsafe_b64encode(m["full"]["object"].encode()).decode()
        await js.js.purge_stream("OBJ_gen-t05", subject=f"$O.gen-t05.M.{name}")

    async def prune(stream, statement):
        """Messages past the cut, then none of them left."""
        had = (await js.stream(stream))["last"]
        s.sql(statement)
        for _ in range(200):
            if (await js.stream(stream))["last"] >= had + 2: break
            await asyncio.sleep(.05)
        await js.js.purge_stream(stream)

    await one("t01", "a row added", lambda: s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('new', 't01', 'n')"), False)
    await one("t02", "a row updated", lambda: s.sql(f"UPDATE {T} SET note = 'u', updated_at = now() WHERE id = 't02-1'"), False)
    await one("t03", "a row deleted", lambda: s.sql(f"DELETE FROM {T} WHERE id = 't03-1'"), False)
    await one("t04", "its manifest lost", lambda: js.js.purge_stream(f"KV_{js.gen}", subject=f"$KV.{js.gen}.t04.{T}"), True)
    await one("t05", "its snapshot's object lost", lose_object, True)
    await one("t07", "its snapshots' bucket lost", lambda: js.js.delete_stream("OBJ_gen-t07"), True)
    two = "INSERT INTO other (id, tenant_id) VALUES ('{0}-1', '{0}'); INSERT INTO other (id, tenant_id) VALUES ('{0}-2', '{0}')"
    await one("t06", "its stream pruned past its cut", lambda: prune("CDC_t06", two.format("t06")), False)

    async def every(what, act, full):
        before = chains()
        r = act()
        if asyncio.iscoroutine(r): await r
        await rounds(2)
        now = chains()
        built = dict(x.split("|") for x in s.sql(f"SELECT g.tenant, bool_or(has_full) FROM zebridge_generations g JOIN (VALUES " + ",".join(f"('{t}', {g})" for t, (g, _) in before.items())
                     + f") b(t, g) ON b.t = g.tenant WHERE tbl = '{T}' AND gen > b.g GROUP BY 1").splitlines())
        missing = [t for t in TENANTS if t not in built or (full and built[t] != "t")]
        check(f"C: {what}: every tenant gets a new {'full' if full else 'generation'} {('— not ' + str(missing)) if missing else ''}", not missing)

    open_tenant = zb.TOPOLOGY.get("open_tenant", "_default")
    await every("CDC_PUBLIC pruned past the cut", lambda: prune("CDC_PUBLIC", two.format(open_tenant)), False)
    await every("a reseed", lambda: s.sql(f"SELECT zebridge_reseed('{T}')"), True)
    await every("a column added", lambda: s.sql(f"ALTER TABLE {T} ADD COLUMN extra text"), True)

    # the reader, told to see less
    await rounds(2)
    s.sql(f"CREATE POLICY hide ON {T} AS RESTRICTIVE FOR SELECT USING (note <> 'x')")
    await rounds(2)
    blocked = {t for t in TENANTS if re.search(rf"'{t}'/'{T}': publication BLOCKED", text())}
    check(f"D: a policy hides rows: all {N} tenants are blocked ({len(blocked)})", len(blocked) == N)
    s.sql(f"DROP POLICY hide ON {T}")
    await rounds(2)
    again = {t for t in TENANTS if re.search(rf"'{t}'/'{T}': the reader's read policies verify again", text())}
    check(f"D: the policy gone, all publish again ({len(again)})", len(again) == N)

    await every("a row of the open tenant", lambda: s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('all', '{open_tenant}', 'n')"), False)
    await every("a TRUNCATE", lambda: s.sql(f"TRUNCATE {T}"), True)
    note(f"{text().count('unchanged since')} skips in this bridge's log")
    await js.close()


def main():
    with tempfile.TemporaryDirectory(prefix="zb-quiet-") as d:
        s = Stack(pathlib.Path(d), f"pq{os.getpid()}", CADENCE, {}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
        try: asyncio.run(run(s))
        except Exception as e: check(f"raised: {type(e).__name__}: {str(e)[:600]}", False)
        finally: s.stop()
    print("PASS" if not rr.failed else f"FAIL ({rr.failed})")
    return 1 if rr.failed else 0


if __name__ == "__main__":
    sys.exit(main())
