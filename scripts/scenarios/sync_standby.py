#!/usr/bin/env python3
"""A device is told `accepted` only once the synchronous standby has its write.

The device drops its copy on that answer, so an answer given earlier loses the write if the standby takes over.
PostgreSQL makes COMMIT wait, but the wait can be cut: a cancel then answers success with a mere WARNING, and after a
crash and restart the receipt is visible with nobody left waiting for it. A retry reads that receipt.

Played on a PostgreSQL of its own (a container); the standby is `pg_receivewal --synchronous`, started when wanted.
With no standby, one write and then twenty at once are sent, and the wait is ended:

  A  by a cancel                       no answer, however long the bridge retries
  B  by a crash and restart            the same
  each then: the standby comes, every write is answered `accepted`, and each row was written once

Usage:  python scripts/scenarios/sync_standby.py        (about 90 s)
Needs Docker (postgres:18.7-trixie, or ZB_TEST_PG_IMAGE), nats-server and zig-out/bin/bridge. Private stack.
"""
import asyncio, json, os, pathlib, socket, subprocess, sys, tempfile, time, uuid

import nats
import zb
import recreate_recovery as rr
from recreate_recovery import Stack, check
from hub_fallback_stage2 import write

IMAGE = os.environ.get("ZB_TEST_PG_IMAGE", "postgres:18.7-trixie")
NAME = f"zb-scn-sync-{os.getpid()}"
SILENCE = 6   # seconds without an answer: several retries of the bridge (one a second)


def docker(*a, ok=True):
    r = subprocess.run(["docker", *a], capture_output=True, text=True)
    if ok and r.returncode: raise RuntimeError(f"docker {a[0]}: {r.stderr.strip()[-300:]}")
    return r.stdout.strip()


async def until(fn, timeout):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            if fn(): return True
        except RuntimeError: pass   # PostgreSQL is starting
        await asyncio.sleep(.2)
    return False


async def run(tmp, port):
    docker("run", "-d", "--name", NAME, "-p", f"127.0.0.1:{port}:5432", "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
           IMAGE, "-c", "wal_level=logical", "-c", "max_connections=200")
    s, nc = Stack(tmp, f"syn{port}", 3600, {}, port), None
    ready = lambda: docker("exec", NAME, "pg_isready", "-h", "127.0.0.1", ok=False).endswith("accepting connections")  # noqa: E731

    def standby(on):
        if on: docker("exec", "-d", NAME, "sh", "-c", "mkdir -p /tmp/w; exec pg_receivewal --synchronous -D /tmp/w -d 'user=postgres application_name=standby1'")
        else: docker("exec", NAME, "sh", "-c", "for p in /proc/[0-9]*; do case $(cat $p/comm 2>/dev/null) in pg_receivewal) kill ${p#/proc/};; esac; done", ok=False)
    waiting = lambda: s.sql(f"SELECT pid FROM pg_stat_activity WHERE wait_event = 'SyncRep' AND usename = '{s.name}_w'").split()  # noqa: E731
    try:
        check("PostgreSQL is up", await until(ready, 60))
        s.start({"wp": "_default"})
        s.sql("CREATE TABLE sync_row (id uuid PRIMARY KEY, v int NOT NULL, updated_at timestamptz NOT NULL DEFAULT now());"
              "CREATE TABLE runs (id uuid); CREATE FUNCTION ran() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = public AS "
              "$$ BEGIN INSERT INTO runs VALUES (NEW.id); RETURN NEW; END $$;"
              "CREATE TRIGGER ran BEFORE INSERT OR UPDATE ON sync_row FOR EACH ROW EXECUTE FUNCTION ran();"
              "SELECT * FROM zebridge_enable('public.sync_row', public_reason => 'sync fixture', writable => true, version_col => 'updated_at', "
              "allow_physical_deletes => true, publication => 'rr_pub', dry_run => false)")
        label = s.bridge_up()
        s.wait_log(label, "Ready! Pulling mutations")
        nc = await nats.connect(s.url, user_credentials=s.creds["wp"], inbox_prefix=b"_INBOX.wp")
        js, told = nc.jetstream(), {}

        async def heard(m): told[m.subject.rsplit(".", 1)[-1]] = json.loads(m.data).get("status")
        await nc.subscribe("mutation_ack.wp.*", cb=heard)

        async def send(n):
            ws = [write("sync_row", str(uuid.uuid4()), {"v": i}) for i in range(n)]
            await asyncio.gather(*(js.publish("mutation.wp.sync_row.insert", body, headers={"Nats-Msg-Id": mid}) for mid, body in ws))
            return [mid for mid, _ in ws]
        await asyncio.sleep(2)   # clear of the GC watermark the bridge sets at start
        s.sql("ALTER SYSTEM SET synchronous_standby_names = 'standby1'"); s.sql("SELECT pg_reload_conf()")
        standby(True)
        ids = await send(1)
        check("with its standby, a write is answered", await until(lambda: told.get(ids[0]) == "accepted", 20))

        for case, end in (("A  cancel", "cancel"), ("B  crash", "crash")):
            for n in (1, 20):
                standby(False)
                await until(lambda: s.sql("SELECT count(*) FROM pg_stat_replication WHERE application_name = 'standby1'") == "0", 10)
                ids = await send(n)
                check(f"{case}, {n} write(s): COMMIT waits for the standby", await until(waiting, 20))
                await asyncio.sleep(1)
                check(f"{case}, {n}: nothing is answered while it waits", not any(i in told for i in ids))
                if end == "crash":
                    docker("kill", NAME); docker("start", NAME); await until(ready, 60)
                    await until(lambda: s.sql(f"SELECT count(*) FROM pg_stat_activity WHERE usename = '{s.name}_w'") != "0", 60)
                stop = time.monotonic() + SILENCE + (30 if end == "crash" else 0)
                seen = 0   # receipts committed here and nowhere else
                while time.monotonic() < stop:
                    if end == "cancel":
                        for pid in waiting(): s.sql(f"SELECT pg_cancel_backend({pid})")
                    seen = int(s.sql("SELECT count(*) FROM zebridge_private.receipts WHERE message_id IN (" + ",".join(f"'{i}'" for i in ids) + ")"))
                    if any(i in told for i in ids): break
                    if end == "crash" and seen and waiting(): stop = min(stop, time.monotonic() + SILENCE)
                    await asyncio.sleep(.3)
                early = sum(i in told for i in ids)
                check(f"{case}, {n}: {seen} receipt(s) visible here only, {early} answered", seen > 0 and early == 0)
                standby(True)
                check(f"{case}, {n}: the standby is back, every write is answered accepted", await until(lambda: all(told.get(i) == "accepted" for i in ids), 60))
        rows, runs = s.sql("SELECT count(*) FROM sync_row"), s.sql("SELECT count(*) || ' ' || count(DISTINCT id) FROM runs")
        check(f"43 writes, 43 rows, each written once (rows {rows}, runs {runs})", rows == "43" and runs == "43 43")
        check("the bridge never restarted", s.procs[label].poll() is None)
    finally:
        try:
            if nc is not None: await nc.close()
        finally:
            try: s.sql("ALTER SYSTEM RESET synchronous_standby_names"); s.sql("SELECT pg_reload_conf()")   # or DROP DATABASE waits
            except Exception: pass
            try: s.stop()
            finally: docker("rm", "-f", "-v", NAME, ok=False)


def main():
    with socket.socket() as sk:
        sk.bind(("127.0.0.1", 0)); port = sk.getsockname()[1]
    with tempfile.TemporaryDirectory(prefix="zb-sync-") as d:
        try:
            asyncio.run(run(pathlib.Path(d), port))
        except Exception as e:
            check(f"raised: {type(e).__name__}: {str(e)[:500]}", False)
    if rr.failed:
        zb.bad(f"{rr.failed} check(s) failed")
        return 1
    zb.ok("a write is answered only once the synchronous standby has it")
    return 0


if __name__ == "__main__":
    sys.exit(main())
