#!/usr/bin/env python3
"""A power loss on the NATS machine: NATS loses the writes it acknowledged since its last fsync.

nats-server fsyncs every `sync_interval` (default 2 min) and acknowledges a publish before it.
A process crash loses nothing (the page cache survives); a power loss or kernel crash loses what
was acknowledged since the last fsync. PostgreSQL is on another machine and keeps what it was
told: if the bridge confirmed those LSNs, the slot is past them and nothing replays them.

Played here: nats-server is frozen (SIGSTOP) while its store is copied — the last fsync. For
LOSS_S seconds rows are written to two tenants; both witnesses (libzb and zb-client-ts) apply
them. Then bridge and NATS are killed at once, the store is put back as it was at the copy (the
acknowledged writes since are gone, as after a power loss), and both start again. Three kinds of
witness, each in libzb and zb-client-ts: online (applied the lost rows before the loss; frozen
through the restart, so it reconnects only once the stream has grown back past its position and
only the message at that position tells the rewrite: `stream rewritten`), offline (stopped before the window, back after the restart: it never saw
the lost rows), and fresh (first connection after the loss). The contract: each equals PostgreSQL.

More stacks play the positions and cuts that no applied message vouches for: `run_just_seeded` (the
position is a chain's cut), `run_other_table` (an idle client moved to the stream's end over a table it
does not follow) and `run_stale_manifest` (the manifest survived, the messages up to its cut did not).
`run_lost_object`: the manifest survived, the object it names did not.
`run_nats_alone`: the bridge stays up (NATS on its own machine) while NATS loses the end of its streams: back at
once, back after longer than CONFIRM_HOLD_MS, and with the replication connection lost during the outage. The
bridge used to go on counting the hold, confirm the lost changes to PostgreSQL, and nothing replayed them.
`run_quiet`: no loss at all, a stream whose messages expired: nothing may be taken for a rewrite.
`run_leaf`: the clients are connected to a seeding leaf that stays up, so no reconnect tells them.
A part's name as the argument plays it alone.

Needs psql and nats-server, a ReleaseSafe bridge, a ReleaseFast libzb, and a PostgreSQL superuser at
127.0.0.1:${ZB_TEST_PG_PORT:-5432}. Private stack.
"""
import asyncio, os, pathlib, shutil, signal, sys, tempfile, threading, time

import zb  # noqa: F401  (environment checks)
import recreate_recovery as rr
from recreate_recovery import T, T2, Client, Js, Stack, TsClient, check

LOSS_S = float(os.environ.get("ZB_LOSS_S", "3"))   # seconds of acknowledged writes NATS loses


async def until(pred, budget):
    t0 = time.monotonic()
    while time.monotonic() - t0 < budget:
        if pred(): return round(time.monotonic() - t0, 1)
        await asyncio.sleep(0.25)


async def run(tmp):
    s = Stack(tmp, "pl", 20, {}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
    witnesses = []
    conf, store, snap = str(tmp / f"{s.name}.conf"), tmp / f"{s.name}-js", tmp / "js-at-last-fsync"
    slot = s.name + "_slot"

    def nats_up():
        s.spawn("nats", ["nats-server", "-c", conf], dict(os.environ))
        s.wait_log("nats", "Server is ready")

    def confirmed():
        return s.sql(f"SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = '{slot}'").strip()

    want = lambda: dict(l.split("|", 1) for l in s.sql(f"SELECT id, note FROM {T} WHERE tenant_id = 't_a'").splitlines())  # noqa: E731

    try:
        s.start({"dev-a": "t_a", "dev-b": "t_b"})
        s.create_table({"t_a": 50, "t_b": 10}, "a")
        bridge = s.bridge_up()
        js = await Js().open(s)
        check("the tenant mapping is published", await js.tenants_ready(s.creds))
        await js.close()
        for kind, name in ((Client, "libzb"), (TsClient, "ts")):
            for role in ("online", "offline"):
                c = kind(s, f"{name}-{role}", "dev-a", "t_a"); c.start(); witnesses.append((f"{name}-{role}", c))
        first = want()
        for name, c in witnesses:
            check(f"{name}: seeded ({await until(lambda: c.rows() == first, 150)} s)", c.rows() == first)
        offline = [(name, c) for name, c in witnesses if name.endswith("offline")]
        online = [(name, c) for name, c in witnesses if name.endswith("online")]
        for _, c in offline: c.stop()

        # The last fsync: nats-server frozen for the copy, so nobody disconnects; the copy is what a
        # power loss leaves. (A stop and restart instead made the clients reconnect after their random
        # hold, and the "lost" window grew past any real sync_interval.)
        n = s.procs["nats"]
        n.send_signal(signal.SIGSTOP)
        try: shutil.copytree(store, snap)
        finally: n.send_signal(signal.SIGCONT)
        lsn_at_fsync = s.sql("SELECT pg_current_wal_lsn()").strip()

        # LOSS_S seconds of writes NATS acknowledges and will lose; two tenants in one transaction
        # (the multi-lane path) and t_a alone (the one-lane path), in turn.
        t0, i = time.monotonic(), 0
        while time.monotonic() - t0 < LOSS_S:
            i += 1
            rows = f"('lost-{i}', 't_a', 'lost')" + (f", ('lost-b-{i}', 't_b', 'lost')" if i % 2 else "")
            s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES {rows}")
            time.sleep(0.05)
        written = want()
        for name, c in online:
            await until(lambda: c.rows() == written, 20)
        applied = [name for name, c in online if c.rows() == written]
        check(f"{i} transactions in {LOSS_S} s, acknowledged by NATS; applied by {', '.join(applied) or 'no witness'}", len(applied) == len(online))

        # Frozen until the stream has grown back over the lost sequence numbers: a client that
        # reconnects earlier sees a position beyond the stream's end, which the old rule catches.
        for _, c in online: c.p.send_signal(signal.SIGSTOP)
        # Power loss: bridge and NATS die together, NATS comes back with its store at the last fsync.
        at_loss = confirmed()
        for label in (bridge, "nats"):
            p = s.procs.pop(label); p.kill(); p.wait()
        shutil.rmtree(store); shutil.copytree(snap, store)
        print(f"  slot confirmed {at_loss} at the loss; the last fsync was at {lsn_at_fsync}")
        nats_up()
        bridge = s.bridge_up()
        # The restarted bridge publishes well past the old end of the stream before the trucks
        # return: one message per transaction, more than were lost, so the stream's sequence numbers
        # pass the positions those trucks hold and no "stream restarted" check can fire.
        for g in range(40):
            s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('after-{g}', 't_a', 'after')")
            time.sleep(0.2)
        for _, c in online: c.p.send_signal(signal.SIGCONT)
        for _, c in offline: c.start()
        for kind, name in ((Client, "libzb-fresh"), (TsClient, "ts-fresh")):
            c = kind(s, name, "dev-a", "t_a"); c.start(); witnesses.append((name, c))
        final = want()
        for name, c in witnesses:
            secs = await until(lambda: c.rows() == final, 120)
            rows = c.rows() or {}
            missing = sorted(set(final) - set(rows))
            check(f"{name}: after the power loss the replica equals PostgreSQL ({secs} s; "
                  f"{len(missing)} row(s) missing{': ' + ', '.join(missing[:5]) if missing else ''})", secs is not None)
            check(f"{name}: still following", c.exited() is None)
            for line in c.text().splitlines():
                if any(w in line for w in ("gap", "seed", "reset", "predates", "rewind", "behind", "incarnation", "fence", "resync")):
                    print(f"    {name}: {line[:170]}")
    finally:
        for _, c in witnesses: c.stop()
        s.stop()


async def run_just_seeded(tmp):
    """A client whose position is a chain's CUT, not a message it applied: the chain is built inside
    the lost window, the client seeds from it, nothing more arrives, and the power goes."""
    # The window holds a generation build and a seed: longer than 6 s, so the hold is raised with it.
    s = Stack(tmp, "ps", 10, {"CONFIRM_HOLD_MS": "120000", "CDC_MAX_AGE_SECONDS": "3600"}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
    conf, store, snap = str(tmp / f"{s.name}.conf"), tmp / f"{s.name}-js", tmp / "js-before-the-cut"
    want = lambda: dict(l.split("|", 1) for l in s.sql(f"SELECT id, note FROM {T} WHERE tenant_id = 't_a'").splitlines())  # noqa: E731
    try:
        s.start({"dev-a": "t_a", "dev-b": "t_b"})
        s.create_table({"t_a": 50, "t_b": 10}, "a")
        bridge = s.bridge_up()
        js = await Js().open(s)
        check("the tenant mapping is published", await js.tenants_ready(s.creds))
        t0 = time.monotonic()
        while not await js.manifest("t_a") and time.monotonic() - t0 < 60: await asyncio.sleep(0.25)
        s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('kept', 't_a', 'kept')")
        await asyncio.sleep(1)

        n = s.procs["nats"]
        n.send_signal(signal.SIGSTOP)
        try: shutil.copytree(store, snap)
        finally: n.send_signal(signal.SIGCONT)
        kept = (await js.stream("CDC_t_a")).get("last", 0)
        for i in range(20):
            s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('lost-{i}', 't_a', 'lost')" + (f", ('lost-b-{i}', 't_b', 'lost')" if i % 2 else ""))
        cut, last, t0 = -1, 0, time.monotonic()
        while time.monotonic() - t0 < 60:
            last = (await js.stream("CDC_t_a")).get("last", 0)
            cut = ((await js.manifest("t_a")) or {}).get("cutoff_seq", -1)
            if last > kept and cut == last: break
            await asyncio.sleep(0.25)
        check(f"a chain was cut at the end of the lost window (cut {cut}, stream at {last}, {kept} on disk)", cut == last > kept)

        clients = [("libzb-seeded", Client(s, "libzb-seeded", "dev-a", "t_a")), ("ts-seeded", TsClient(s, "ts-seeded", "dev-a", "t_a"))]
        first = want()
        for name, c in clients:
            c.start()
            secs = await until(lambda: c.rows() == first and c.position("CDC_t_a") == cut, 60)
            check(f"{name}: seeded at the cut, no message applied ({secs} s, position {c.position('CDC_t_a')})", secs is not None)
            c.stop()
        await js.close()

        for label in (bridge, "nats"):
            p = s.procs.pop(label); p.kill(); p.wait()
        shutil.rmtree(store); shutil.copytree(snap, store)
        s.spawn("nats", ["nats-server", "-c", conf], dict(os.environ))
        s.wait_log("nats", "Server is ready")
        s.bridge_up()
        # The replay packs the lost transactions into fewer messages, so the numbers no longer match:
        # spaced writes, one message each, carry the stream past the clients' position.
        for g in range(40):
            s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('after-{g}', 't_a', 'after')")
            await asyncio.sleep(0.2)
        js, t0 = await Js().open(s), time.monotonic()
        while (last := (await js.stream("CDC_t_a")).get("last", 0)) <= cut and time.monotonic() - t0 < 30: await asyncio.sleep(0.25)
        await js.close()
        check(f"the stream grew back past the clients' position ({last} > {cut})", last > cut)
        final = want()
        for _, c in clients: c.start()
        for name, c in clients:
            secs = await until(lambda: c.rows() == final, 60)
            missing = sorted(set(final) - set(c.rows() or {}))
            check(f"{name}: after the power loss the replica equals PostgreSQL ({secs} s; "
                  f"{len(missing)} row(s) missing{': ' + ', '.join(missing[:5]) if missing else ''})", secs is not None)
            for line in c.text().splitlines():
                if any(w in line for w in ("gap", "reset", "predates", "rewound", "fence")): print(f"    {name}: {line[:170]}")
    finally:
        s.stop()


def want_of(s, table):
    return dict(l.split("|", 1) for l in s.sql(f"SELECT id, note FROM {table} WHERE tenant_id = 't_a'").splitlines())


def freeze_copy(s, store, snap, nats="nats"):
    """What NATS has on disk at its last fsync."""
    n = s.procs[nats]
    n.send_signal(signal.SIGSTOP)
    try: shutil.copytree(store, snap)
    finally: n.send_signal(signal.SIGCONT)


async def lose_and_regrow(s, tmp, bridge, store, snap, past, only="", nats="nats", conf=None):
    """Bridge and NATS die, the store goes back to `snap` (only the streams named `only`*, when given: each
    stream flushes on its own timer), both restart, and spaced writes carry CDC_t_a past `past`."""
    for label in (bridge, nats):
        p = s.procs.pop(label); p.kill(); p.wait()
    if only:
        for old in snap.glob(f"**/streams/{only}*"):
            live = store / old.relative_to(snap)
            shutil.rmtree(live); shutil.copytree(old, live)
    else:
        shutil.rmtree(store); shutil.copytree(snap, store)
    s.spawn(nats, ["nats-server", "-c", str(conf or tmp / f"{s.name}.conf")], dict(os.environ))
    s.wait_log(nats, "Server is ready")
    s.bridge_up()
    js = await Js().open(s)
    back = (await js.stream("CDC_t_a")).get("last", 0)
    for g in range(40):
        s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('after-{g}', 't_a', 'after')")
        await asyncio.sleep(0.2)
    last = (await js.stream("CDC_t_a")).get("last", 0)
    await js.close()
    check(f"the stream fell back, then grew past {past} ({back} at the restart, {last} now)", back < past < last)


async def equal(clients, s, budget=60):
    final = want_of(s, T)
    for name, c in clients:
        secs = await until(lambda: c.rows() == final, budget)
        missing = sorted(set(final) - set(c.rows() or {}))
        check(f"{name}: the replica equals PostgreSQL ({secs} s; {len(missing)} row(s) missing{': ' + ', '.join(missing[:5]) if missing else ''})", secs is not None)
        for line in c.text().splitlines():
            if any(w in line for w in ("gap", "reset", "predates", "rewritten", "fence")): print(f"    {name}: {line[:170]}")


async def run_other_table(tmp):
    """The clients follow one table; the lost window holds only another's writes. Idle, they move their
    position to the stream's end, over messages they were never sent."""
    s = Stack(tmp, "po", 20, {"CONFIRM_HOLD_MS": "120000", "CDC_MAX_AGE_SECONDS": "3600"}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
    store, snap = tmp / f"{s.name}-js", tmp / "js-at-last-fsync"
    try:
        s.start({"dev-a": "t_a"})
        s.create_table({"t_a": 50}, "a")
        s.sql(f"CREATE TABLE public.{T2} (id text PRIMARY KEY, tenant_id text NOT NULL, note text, updated_at timestamptz NOT NULL DEFAULT now(), deleted_at timestamptz);"
              f"SELECT count(*) FROM zebridge_enable('public.{T2}'::regclass, writable => true, tenant_col => 'tenant_id', version_col => 'updated_at', tombstone_col => 'deleted_at', publication => 'rr_pub', dry_run => false);")
        bridge = s.bridge_up()
        js = await Js().open(s)
        check("the tenant mapping is published", await js.tenants_ready(s.creds))
        clients = [("libzb-one-table", Client(s, "libzb-one-table", "dev-a", "t_a")), ("ts-one-table", TsClient(s, "ts-one-table", "dev-a", "t_a"))]
        first = want_of(s, T)
        for name, c in clients:
            c.start()
            check(f"{name}: seeded ({await until(lambda: c.rows() == first, 60)} s)", c.rows() == first)
        s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('kept', 't_a', 'kept')")
        for _, c in clients: await until(lambda: "kept" in (c.rows() or {}), 20)
        freeze_copy(s, store, snap)
        for i in range(20): s.sql(f"INSERT INTO {T2} (id, tenant_id, note) VALUES ('lost-{i}', 't_a', 'lost')")
        await asyncio.sleep(1)
        end = (await js.stream("CDC_t_a")).get("last", 0)
        await js.close()
        for name, c in clients:
            secs = await until(lambda: c.position("CDC_t_a") == end, 90)
            check(f"{name}: idle, its position moved to the stream's end over the other table's messages ({secs} s, {c.position('CDC_t_a')})", secs is not None)
            c.stop()
        await lose_and_regrow(s, tmp, bridge, store, snap, end)
        for _, c in clients: c.start()
        await equal(clients, s)
    finally:
        s.stop()


async def run_stale_manifest(tmp):
    """NATS lost the end of the CDC stream but kept a manifest cut there: each stream flushes on its own
    timer, and a leaf's mirror keeps what the hub lost. A client that seeds from it must not read on."""
    s = Stack(tmp, "pm", 25, {"CONFIRM_HOLD_MS": "120000", "CDC_MAX_AGE_SECONDS": "3600"}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
    store, snap = tmp / f"{s.name}-js", tmp / "js-at-last-fsync"
    try:
        s.start({"dev-a": "t_a"})
        s.create_table({"t_a": 50}, "a")
        bridge = s.bridge_up()
        js = await Js().open(s)
        check("the tenant mapping is published", await js.tenants_ready(s.creds))
        t0 = time.monotonic()
        while not await js.manifest("t_a") and time.monotonic() - t0 < 60: await asyncio.sleep(0.25)
        s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('kept', 't_a', 'kept')")
        await asyncio.sleep(1)
        freeze_copy(s, store, snap)
        for i in range(20): s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('lost-{i}', 't_a', 'lost')")
        await asyncio.sleep(1)
        end, cut, t0 = (await js.stream("CDC_t_a")).get("last", 0), -1, time.monotonic()
        while cut != end and time.monotonic() - t0 < 60:
            cut = ((await js.manifest("t_a")) or {}).get("cutoff_seq", -1)
            await asyncio.sleep(0.25)
        check(f"a chain was cut at the end of the lost window (cut {cut}, stream at {end})", cut == end)
        await js.close()
        await lose_and_regrow(s, tmp, bridge, store, snap, cut, only="CDC_")
        js = await Js().open(s)
        now = ((await js.manifest("t_a")) or {}).get("cutoff_seq", -1)
        await js.close()
        print(f"  the manifest the fresh clients read: cut {now} ({'the lost one' if now == cut else 'a new one'})")
        clients = [("libzb-after", Client(s, "libzb-after", "dev-a", "t_a")), ("ts-after", TsClient(s, "ts-after", "dev-a", "t_a"))]
        for _, c in clients: c.start()
        await equal(clients, s, 90)
    finally:
        s.stop()


async def run_lost_object(tmp, bridge_dies=True):
    """NATS lost the chain's newest object and kept the manifest that names it, on a table nobody writes to
    any more: PostgreSQL's bookkeeping still lists the object, so only a check of the store can tell."""
    s = Stack(tmp, "po" if bridge_dies else "pq", 26, {"CONFIRM_HOLD_MS": "6000", "CDC_MAX_AGE_SECONDS": "3600"}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
    store, snap = tmp / f"{s.name}-js", tmp / f"{s.name}-at-last-fsync"
    try:
        s.start({"dev-a": "t_a"})
        s.create_table({"t_a": 50}, "a")
        bridge = s.bridge_up()
        js = await Js().open(s)
        check("the tenant mapping is published", await js.tenants_ready(s.creds))
        gen, t0 = 0, time.monotonic()
        while not gen and time.monotonic() - t0 < 60: gen = ((await js.manifest("t_a")) or {}).get("gen", 0); await asyncio.sleep(0.25)
        freeze_copy(s, store, snap)
        s.sql(f"INSERT INTO {T} (id, tenant_id, note) SELECT 'late-' || i, 't_a', 'late' FROM generate_series(1, 20) i")
        last, t0 = gen, time.monotonic()
        while last == gen and time.monotonic() - t0 < 60: last = (await js.manifest("t_a"))["gen"]; await asyncio.sleep(0.25)
        check(f"g{last} carries the late rows; NATS had flushed up to g{gen}", last > gen)
        await js.close()
        for label in ([bridge] if bridge_dies else []) + ["nats"]:
            p = s.procs.pop(label); p.kill(); p.wait()
        for old in snap.glob("**/streams/OBJ_*"):
            live = store / old.relative_to(snap)
            shutil.rmtree(live); shutil.copytree(old, live)
        s.spawn("nats", ["nats-server", "-c", str(tmp / f"{s.name}.conf")], dict(os.environ))
        s.wait_log("nats", "Server is ready")
        if bridge_dies: s.bridge_up()
        js = await Js().open(s)
        check(f"the manifest of g{last} survived its object", ((await js.manifest("t_a")) or {}).get("gen", 0) >= last)
        await js.close()
        clients = [("libzb-after", Client(s, "libzb-after", "dev-a", "t_a")), ("ts-after", TsClient(s, "ts-after", "dev-a", "t_a"))]
        for _, c in clients: c.start()
        await equal(clients, s, 90)
    finally:
        s.stop()


async def run_nats_alone(tmp):
    for case, down, pg_too in (("back at once", 0.2, False), ("away longer than the hold", 9, False), ("PostgreSQL away too", 9, True)):
        # the chain is built once: a second one would hold the lost rows and hide the hole
        s = Stack(tmp, "pn" + str(down)[0] + str(int(pg_too)), 3600, {"CONFIRM_HOLD_MS": "6000"}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
        store, snap = tmp / f"{s.name}-js", tmp / f"{s.name}-at-last-fsync"
        clients = []
        try:
            s.start({"dev-a": "t_a"})
            s.create_table({"t_a": 50}, "a")
            bridge = s.bridge_up()
            js = await Js().open(s)
            check(f"{case}: the tenant mapping is published", await js.tenants_ready(s.creds))
            clients = [(f"{case}: libzb-online", Client(s, "libzb-online", "dev-a", "t_a")), (f"{case}: ts-online", TsClient(s, "ts-online", "dev-a", "t_a"))]
            for _, c in clients: c.start()
            first = want_of(s, T)
            for name, c in clients: check(f"{name}: seeded ({await until(lambda: c.rows() == first, 90)} s)", c.rows() == first)
            freeze_copy(s, store, snap)
            for i in range(20):
                s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('lost-{i}', 't_a', 'lost')")
                await asyncio.sleep(0.1)
            s.sql(f"UPDATE {T} SET note = 'newest', updated_at = now() WHERE id = 'lost-0'")
            final = want_of(s, T)
            for name, c in clients: await until(lambda: c.rows() == final, 20)
            end = (await js.stream("CDC_t_a")).get("last", 0)
            await js.close()
            check(f"{case}: NATS acknowledged the rows it is about to lose", all(c.rows() == final for _, c in clients))
            p = s.procs.pop("nats"); p.kill(); p.wait()
            shutil.rmtree(store); shutil.copytree(snap, store)
            if pg_too:
                await asyncio.sleep(1)
                s.sql(f"SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = '{s.name}_slot'")
            await asyncio.sleep(down)
            s.spawn("nats", ["nats-server", "-c", str(tmp / f"{s.name}.conf")], dict(os.environ))
            s.wait_log("nats", "Server is ready")
            js = await Js().open(s)
            back = (await js.stream("CDC_t_a")).get("last", 0)
            # nobody writes again: only a replay can bring the rows back
            t0, now = time.monotonic(), back
            while now - back < 2 and time.monotonic() - t0 < 40:
                await asyncio.sleep(0.5)
                now = (await js.stream("CDC_t_a")).get("last", 0)
            await js.close()
            check(f"{case}: the bridge, never restarted, sends again what NATS lost (last message {end} before, {back} after the loss, {now} now)", s.procs[bridge].poll() is None and now > back)
            fresh = [(f"{case}: libzb-fresh", Client(s, "libzb-fresh", "dev-a", "t_a")), (f"{case}: ts-fresh", TsClient(s, "ts-fresh", "dev-a", "t_a"))]
            clients += fresh
            for _, c in fresh: c.start()
            await equal(clients, s, 45)
        finally:
            for _, c in clients: c.stop()
            s.stop()


async def run_lost_object_bridge_up(tmp): await run_lost_object(tmp, bridge_dies=False)


async def run_quiet(tmp):
    """No power loss: the stream is quiet for longer than its window, so the message at every client's
    position has expired. A client that comes back, and one whose consumer vanished under it, must open
    their tail there, not take the empty place for a rewrite and wait for the next chain."""
    s = Stack(tmp, "pq", 120, {"CDC_MAX_AGE_SECONDS": "15"}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
    try:
        s.start({"dev-a": "t_a"})
        s.create_table({"t_a": 20}, "a")
        s.bridge_up()
        js = await Js().open(s)
        check("the tenant mapping is published", await js.tenants_ready(s.creds))
        await until(lambda: False, 2)
        back = [("libzb-back", Client(s, "libzb-back", "dev-a", "t_a")), ("ts-back", TsClient(s, "ts-back", "dev-a", "t_a"))]
        online = [("libzb-online", Client(s, "libzb-online", "dev-a", "t_a")), ("ts-online", TsClient(s, "ts-online", "dev-a", "t_a"))]
        first = want_of(s, T)
        for name, c in back + online:
            c.start()
            check(f"{name}: seeded ({await until(lambda: c.rows() == first, 60)} s)", c.rows() == first)
        s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('live', 't_a', 'live')")
        live = want_of(s, T)
        for name, c in back + online: check(f"{name}: applied a live row", await until(lambda: c.rows() == live, 10) is not None)
        for _, c in back: c.stop()
        t0 = time.monotonic()
        while (st := await js.stream("CDC_t_a")).get("messages") != 0 and time.monotonic() - t0 < 60: await asyncio.sleep(0.5)
        check(f"every message expired (first {st.get('first')}, last {st.get('last')})", st.get("messages") == 0)
        for ci in await js.js._jsm.consumers_info("CDC_t_a"): await js.js._jsm.delete_consumer("CDC_t_a", ci.name)
        for _, c in back: c.start()
        await asyncio.sleep(8)   # the clients notice, and open their tails
        s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('after', 't_a', 'after')")
        final = want_of(s, T)
        for name, c in back + online:
            secs = await until(lambda: c.rows() == final, 5)   # NATS tells them: not at the next idle check, 25 s apart
            check(f"{name}: a row written after the quiet time arrives live ({secs} s)", secs is not None)
            n = c.text().count("rewritten")
            check(f"{name}: the expired message is not taken for a rewrite ({n} time(s))", n == 0)
        await js.close()
    finally:
        s.stop()


async def run_leaf(tmp):
    """The hub loses its last writes; a seeding leaf, up throughout, keeps its copies of them: the
    manifest, cut in the lost window, and the objects. The clients connect to the leaf."""
    from leaf_fence import LeafClient, LeafStack, LeafTsClient
    s = LeafStack(tmp, "pf", 25, {"CONFIRM_HOLD_MS": "120000", "CDC_MAX_AGE_SECONDS": "3600"})
    store, snap = None, tmp / "js-at-last-fsync"
    try:
        s.start({"dev-a": "t_a"})
        store = tmp / f"{s.name}-hub-js"
        s.create_table({"t_a": 50}, "a")
        bridge = s.bridge_up()
        js = await Js().open(s)
        check("the tenant mapping is published", await js.tenants_ready(s.creds))

        async def same_cut(want=None, budget=90):
            """The leaf's manifest is the hub's (cut at `want`, when given)."""
            t0, hub, leaf = time.monotonic(), {}, {}
            while time.monotonic() - t0 < budget:
                hub, leaf = await js.manifest("t_a") or {}, await s.leaf_manifest("t_a") or {}
                if hub and hub == leaf and (want is None or hub["cutoff_seq"] == want): return round(time.monotonic() - t0, 1)
                await asyncio.sleep(0.5)
            print(f"  hub g{hub.get('gen')} cut {hub.get('cutoff_seq')}, leaf g{leaf.get('gen')} cut {leaf.get('cutoff_seq')}")

        t0 = time.monotonic()
        while not await js.manifest("t_a") and time.monotonic() - t0 < 60: await asyncio.sleep(0.25)
        await asyncio.sleep(2)   # the open tenant's chain too: the leaf mirrors both buckets
        await s.caches(["t_a"])
        check("the leaf holds the hub's manifest", await same_cut() is not None)
        online = [("libzb-leaf-online", LeafClient(s, "libzb-leaf-online", "dev-a", "t_a")), ("ts-leaf-online", LeafTsClient(s, "ts-leaf-online", "dev-a", "t_a"))]
        first = want_of(s, T)
        for name, c in online:
            c.start()
            check(f"{name}: seeded through the leaf ({await until(lambda: c.rows() == first, 60)} s)", c.rows() == first)
        s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('kept', 't_a', 'kept')")
        await asyncio.sleep(1)
        freeze_copy(s, store, snap, "hub")
        for i in range(20): s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('lost-{i}', 't_a', 'lost')")
        await asyncio.sleep(1)
        end = (await js.stream("CDC_t_a")).get("last", 0)
        check(f"a chain cut at the end of the lost window reached the leaf (cut {end})", await same_cut(end) is not None)
        written = want_of(s, T)
        for name, c in online: check(f"{name}: applied the rows about to be lost", await until(lambda: c.rows() == written, 20) is not None)
        await js.close()
        for _, c in online: c.p.send_signal(signal.SIGSTOP)
        await lose_and_regrow(s, tmp, bridge, store, snap, end, nats="hub", conf=tmp / f"{s.name}-hub.conf")
        js = await Js().open(s)
        leaf = await s.leaf_manifest("t_a") or {}
        check(f"the leaf still holds the lost manifest (cut {leaf.get('cutoff_seq')})", leaf.get("cutoff_seq") == end)
        for _, c in online: c.p.send_signal(signal.SIGCONT)
        fresh = [("libzb-leaf-fresh", LeafClient(s, "libzb-leaf-fresh", "dev-a", "t_a")), ("ts-leaf-fresh", LeafTsClient(s, "ts-leaf-fresh", "dev-a", "t_a"))]
        for _, c in fresh: c.start()
        await equal(online + fresh, s, 90)
        # The leaf's mirrors stand past the hub's new end: do they follow it again?
        for i in range(3):
            s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('round-{i}', 't_a', 'round')")   # an update of every row would repair, and hide, a missed one
            await asyncio.sleep(s.cadence)
        secs = await same_cut(budget=60)
        check(f"three generations later the leaf holds the hub's manifest again ({secs} s)", secs is not None)
        late = [("libzb-leaf-late", LeafClient(s, "libzb-leaf-late", "dev-a", "t_a")), ("ts-leaf-late", LeafTsClient(s, "ts-leaf-late", "dev-a", "t_a"))]
        for _, c in late: c.start()
        await equal(online + fresh + late, s, 90)
        print(f"  late seed from: {'the leaf' if late[0][1].count('\"m\":\"chain\".*\"source\":\"seed\"') else 'the hub'}")
        await js.close()
    finally:
        s.stop()


if __name__ == "__main__":
    for part in (run, run_just_seeded, run_other_table, run_stale_manifest, run_lost_object, run_lost_object_bridge_up, run_nats_alone, run_quiet, run_leaf):
        if len(sys.argv) > 1 and sys.argv[1] != part.__name__: continue
        with tempfile.TemporaryDirectory(prefix="zb-pl-") as d:
            try: asyncio.run(part(pathlib.Path(d)))
            except Exception as e: check(f"raised: {type(e).__name__}: {str(e)[:400]}", False)
    sys.exit(1 if rr.failed else 0)
