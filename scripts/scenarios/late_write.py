#!/usr/bin/env python3
"""A write stored long after it was made is in the next snapshot.

A device's write keeps the time it was made (`updated_at`), and waits in its outbox, or in NATS, while something is
down. A delta took the rows with a version at or above the previous cut, so a write made before that cut and stored
after it was in no delta: a replica opened later never had it (measured: 15 of 16 new replicas short of 15 to 36 % of
their rows after an outage). The producer now also takes what was written by a transaction the previous snapshot had
not seen.

  A  an insert, an update and a delete, each ten minutes old, then an ordinary write: the next generation is a delta,
     and a new replica (libzb, zb-client-ts) and one that was away equal PostgreSQL
  B  a late write alone gives its tenant a new generation, and the other tenant none
  C  a chain from before the column may miss one already: it gets a full, once
  D  a database without the column: the bridge says so and stops, instead of running without snapshots

A private stack; needs a PostgreSQL superuser at 127.0.0.1, nats-server and a built bridge.
ZB_BRIDGE_BIN runs another bridge: one from before the change fails A and C.
"""
import asyncio, os, pathlib, sys, tempfile, time

import recreate_recovery as rr
from recreate_recovery import Client, Js, Stack, T, TsClient, check, grade

OLD = "now() - interval '10 minutes'"


async def run(s):
    s.start({f"p{i}{t}": t for t in ("late", "calm") for i in range(4)})
    if b := os.environ.get("ZB_BRIDGE_BIN"): s.bridge_bin = b
    s.create_table({"late": 2000, "calm": 200}, "a-")
    s.sql(f"UPDATE {T} SET updated_at = now() - interval '1 hour'")
    label = s.bridge_up()
    js = await Js().open(s)
    text = lambda name: open(s.log(name), errors="replace").read()

    def gens(tenant, above=0):
        """[(generation, is it a full)]"""
        return [(int(g), f == "t") for g, f in (x.split("|") for x in s.sql(
            f"SELECT gen, has_full FROM zebridge_generations WHERE tbl = '{T}' AND tenant = '{tenant}' AND retired_at IS NULL AND gen > {above} ORDER BY gen").splitlines())]

    async def settled(tenant, above, budget=40):
        end = time.monotonic() + budget
        while time.monotonic() < end and not gens(tenant, above): await asyncio.sleep(.5)
        return gens(tenant, above)

    async def calm():
        """Until no pair builds for three rounds: the version tolerance reads a write twice."""
        was, since = None, time.monotonic()
        for _ in range(120):
            now = gens("late") + gens("calm")
            if now != was: was, since = now, time.monotonic()
            if now and time.monotonic() - since > 3 * s.cadence + 3: return
            await asyncio.sleep(.5)
        raise RuntimeError("the chains never settled")

    await calm()
    away = Client(s, "away", "p0late", "late"); away.start()
    g = grade(s, [away], 40)["away"]
    check(f"a replica seeds {g['rows']} rows, exact", g["exact"])
    away.stop()

    last = gens("late")[-1][0]
    s.sql(f"BEGIN; INSERT INTO {T} (id, tenant_id, note, updated_at) SELECT 'late-' || i, 'late', 'made ten minutes ago', {OLD} FROM generate_series(1, 50) i;"
          f"UPDATE {T} SET note = 'changed ten minutes ago', updated_at = {OLD} WHERE id IN ('a-late-000001', 'a-late-000002');"
          f"UPDATE {T} SET deleted_at = {OLD}, updated_at = {OLD} WHERE id = 'a-late-000003';"
          f"INSERT INTO {T} (id, tenant_id, note) VALUES ('now', 'late', 'an ordinary write'); COMMIT")
    made = await settled("late", last)
    await calm()
    check(f"A: the next generation is a delta, not a full {made[:1]}", bool(made) and not made[0][1])
    new, ts = Client(s, "new", "p1late", "late"), TsClient(s, "newts", "p2late", "late")
    for c in (new, ts, away): c.start()
    for name, g in grade(s, [new, ts, away], 40).items():
        check(f"A: {name}: {g['rows']} of {g['want']} rows, {len(g['missing'])} missing, {len(g['differing'])} differing, {len(g['extra'])} extra", g["exact"])
    for c in (new, ts, away): c.stop()

    last, other = gens("late")[-1][0], gens("calm")[-1][0]
    s.sql(f"INSERT INTO {T} (id, tenant_id, note, updated_at) VALUES ('alone', 'late', 'n', {OLD})")
    made = await settled("late", last)
    check(f"B: a late write alone: a new generation {made}", bool(made))
    await calm()
    check("B: and none for the other tenant", not gens("calm", other))

    last = gens("late")[-1][0]
    s.sql(f"UPDATE zebridge_generations SET snap_xmin = NULL WHERE tbl = '{T}'") if s.sql(
        "SELECT count(*) FROM information_schema.columns WHERE table_name = 'zebridge_generations' AND column_name = 'snap_xmin'") == "1" else None
    made = await settled("late", last)
    check(f"C: a chain that recorded no transaction gets a full {made}", bool(made) and made[0][1])
    await calm()
    full = [g for g, f in gens("late", last) if f]
    check(f"C: once {full}", len(full) == 1)
    await js.close()

    s.bridge_down(label)
    s.sql("ALTER TABLE zebridge_generations DROP COLUMN IF EXISTS snap_xmin")
    said = "FATAL: zebridge_generations has no snap_xmin"
    try: s.bridge_up(said)
    except RuntimeError: pass       # it may be gone before the line is read: the log says
    label = f"bridge{s.bridges}"
    for _ in range(40):
        if s.procs[label].poll() is not None: break
        await asyncio.sleep(.5)
    check(f"D: without the column the bridge says so and stops (exit {s.procs[label].poll()})", s.procs[label].poll() == 1 and said in text(label))


def main():
    with tempfile.TemporaryDirectory(prefix="zb-late-") as d:
        s = Stack(pathlib.Path(d), f"lw{os.getpid()}", 3, {}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
        try: asyncio.run(run(s))
        except Exception as e: check(f"raised: {type(e).__name__}: {str(e)[:600]}", False)
        finally: s.stop()
    print("PASS" if not rr.failed else f"FAIL ({rr.failed})")
    return 1 if rr.failed else 0


if __name__ == "__main__":
    sys.exit(main())
