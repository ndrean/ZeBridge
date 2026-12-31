#!/usr/bin/env python3
"""NATS loses a client's write it had acknowledged: the write still lands, once.

The device, not NATS, keeps a write until its final verdict (README, "The durability contract"). NATS's store is
put back to an earlier copy, as a power loss before its next flush would leave it. With a libzb and a zb-client-ts
client, each with ten writes:

  A  the write is lost      acknowledged by NATS, gone before the bridge read it: the device sends it again
  B  the verdict is lost    executed, then the write and its verdict both gone before the device heard: it sends
                            again and is answered from the receipt; the write does not run twice

After each: every row is in PostgreSQL, written once, and both outboxes are empty.

Usage:  python scripts/scenarios/mutation_loss.py        (about 40 s)
Needs PostgreSQL (ZB_TEST_PG_PORT, 5432), nats-server, zig-out/bin/bridge, libzb, Node. Private stack.
"""
import asyncio, os, pathlib, shutil, signal, sqlite3, sys, tempfile, time, uuid

import zb
import recreate_recovery as rr
from clients import Lib, Node
from recreate_recovery import Js, Stack, check

N = 10


async def run(tmp):
    s = Stack(tmp, f"ml{os.getpid()}", 3600, {}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
    store, clients = tmp / f"{s.name}-js", {}

    def nats_up():
        s.spawn("nats", ["nats-server", "-c", str(tmp / f"{s.name}.conf")], dict(os.environ))
        s.wait_log("nats", "Server is ready")

    def kill(label): p = s.procs.pop(label); p.kill(); p.wait()

    def bridge_up():
        label = s.bridge_up(); s.wait_log(label, "Ready! Pulling mutations"); return label

    def opened():
        clients["libzb"] = Lib(str(tmp / "lib.db"), ["loss_row"], client_id="dev-lib", principal="dev", creds=s.creds["dev"], nats_url=s.url)
        clients["ts"] = Node(str(tmp / "ts.db"), log=str(tmp / "ts.log"), principal="dev", creds=s.creds["dev"])

    async def queued():
        js = await Js().open(s)
        try: return (await js.stream("MUTATIONS"))["last"]
        finally: await js.close()

    async def until(pred, budget, poll=True):
        end = time.monotonic() + budget
        while time.monotonic() < end:
            if poll: clients["libzb"].poll(100)
            v = pred()
            if (await v if asyncio.iscoroutine(v) else v): return True
            await asyncio.sleep(.1)
        return False

    def write(case):
        ids = {}
        for name, c in clients.items():
            ids[name] = [str(uuid.uuid4()) for _ in range(N)]
            for i in ids[name]: c.mutate("loss_row", "INSERT", {"id": i}, {"note": f"{case} {name}"})
        return ids

    pending = lambda c: c.q("SELECT count(*) FROM _zebridge_outbox")[0][0]  # noqa: E731

    async def settled(case, ids):
        done = await until(lambda: all(pending(c) == 0 for c in clients.values()), 90)
        check(f"{case}: both outboxes are empty ({', '.join(f'{n} {pending(c)}' for n, c in clients.items())} left)", done)
        for name in clients:
            got = s.sql("SELECT count(*), count(DISTINCT id) FROM runs WHERE id IN (" + ",".join(f"'{i}'" for i in ids[name]) + ")")
            rows = s.sql("SELECT count(*) FROM loss_row WHERE id IN (" + ",".join(f"'{i}'" for i in ids[name]) + ")")
            check(f"{case}: {name}: {rows} of {N} rows, each written once ({got})", rows == str(N) and got == f"{N}|{N}")

    try:
        s.start({"dev": "_default"})
        s.sql("CREATE TABLE loss_row (id uuid PRIMARY KEY, note text, updated_at timestamptz NOT NULL DEFAULT now());"
              "CREATE TABLE runs (id uuid); CREATE FUNCTION ran() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = public AS "
              "$$ BEGIN INSERT INTO runs VALUES (NEW.id); RETURN NEW; END $$;"
              "CREATE TRIGGER ran BEFORE INSERT OR UPDATE ON loss_row FOR EACH ROW EXECUTE FUNCTION ran();"
              "SELECT * FROM zebridge_enable('public.loss_row', public_reason => 'loss fixture', writable => true, version_col => 'updated_at', "
              "allow_physical_deletes => true, generations => true, publication => 'rr_pub', dry_run => false);"
              "INSERT INTO loss_row (id, note) VALUES (gen_random_uuid(), 'seed')")
        label = bridge_up()
        zb.nats_server = lambda: s.url
        js = await Js().open(s)
        check("the tenant mapping is published", await js.tenants_ready(s.creds)); await js.close()
        opened()
        check("both clients are seeded", await until(lambda: all(c.q("SELECT count(*) FROM loss_row")[0][0] == 1 for c in clients.values()), 60))

        kill(label); kill("nats"); shutil.copytree(store, tmp / "a"); nats_up()
        base = await queued()
        ids = write("A")
        async def stored(): return await queued() == base + 2 * N
        check(f"A: NATS acknowledged {2 * N} writes, and no bridge runs", await until(stored, 60))
        check("A: the devices still hold them all", all(pending(c) == N for c in clients.values()))
        kill("nats"); shutil.rmtree(store); shutil.copytree(tmp / "a", store); nats_up()
        back = await queued()
        check(f"A: NATS came back without them ({back - base} left)", back == base)
        bridge_up()
        await settled("A", ids)

        n = s.procs["nats"]; n.send_signal(signal.SIGSTOP)
        try: shutil.copytree(store, tmp / "b")
        finally: n.send_signal(signal.SIGCONT)
        # The devices write and are closed before the bridge runs: no verdict reaches them, not even a socket's buffer.
        label = f"bridge{s.bridges}"
        s.procs[label].send_signal(signal.SIGSTOP)
        base = await queued(); ids = write("B")
        check("B: the writes are sent", await until(stored, 60))
        for c in clients.values(): c.close()
        s.procs[label].send_signal(signal.SIGCONT)
        ran = lambda: s.sql("SELECT count(*) FROM loss_row WHERE note LIKE 'B %'") == str(2 * N)  # noqa: E731
        check("B: PostgreSQL has them, the devices do not know", await until(ran, 60, poll=False))
        kill(label); kill("nats"); shutil.rmtree(store); shutil.copytree(tmp / "b", store); nats_up()
        held = [sqlite3.connect(tmp / f).execute("SELECT count(*) FROM _zebridge_outbox").fetchone()[0] for f in ("lib.db", "ts.db")]
        back = await queued()
        check(f"B: the writes and their verdicts are gone from NATS ({back - base} left), the devices hold them ({held})", back == base and held == [N, N])
        opened()
        bridge_up()
        await settled("B", ids)
    finally:
        for c in clients.values():
            try: c.close()
            except Exception: pass
        s.stop()


def main():
    with tempfile.TemporaryDirectory(prefix="zb-mloss-") as d:
        try:
            asyncio.run(run(pathlib.Path(d)))
        except Exception as e:
            check(f"raised: {type(e).__name__}: {str(e)[:600]}", False)
    if rr.failed:
        zb.bad(f"{rr.failed} check(s) failed")
        return 1
    zb.ok("what NATS loses, the device sends again, and PostgreSQL runs it once")
    return 0


if __name__ == "__main__":
    sys.exit(main())
