#!/usr/bin/env python3
"""The bridge is killed while it holds writes: the next one gets them back at once, before anything newer.

NATS gives a write that was delivered and never acknowledged again only when the consumer's `ack_wait` (10 s) runs out,
and a bridge that starts waits for that. It now asks for them at once (`ack_limit.giveBack`). On a private stack, eight
libzb devices write chains (every write names the one before); the table is locked, so the bridge holds the first half
when it is killed (SIGKILL); the devices write the second half; the bridge starts again:

  1. the writes it held are applied within a few seconds of the start, not ten
  2. none of the newer writes arrived before the one it names (none was parked), and every write lands once
  3. the consumer's `ack_wait` is 10 s again; a start that was interrupted in between (it is left short) is put right

Usage:  python scripts/scenarios/bridge_kill_inflight.py        (about 30 s)
Needs PostgreSQL (ZB_TEST_PG_PORT, 5432), nats-server, zig-out/bin/bridge, libzb. Private stack.
"""
import asyncio, os, pathlib, subprocess, sys, tempfile, time, uuid

import nats
import zb
import recreate_recovery as rr
from clients import Lib
from recreate_recovery import Js, Stack, check

DEVICES, HALF, DURABLE = 8, 10, "bridge_mutations_worker"


async def ack_wait(s, to=None):
    nc = await nats.connect(s.url, user_credentials=s.bridge_creds, inbox_prefix=b"_INBOX.bridge")
    try:
        js = nc.jetstream(domain="hub")
        info = await js.consumer_info("MUTATIONS", DURABLE)
        if to is not None:
            info.config.ack_wait = to
            await js.add_consumer("MUTATIONS", info.config)
        return info.config.ack_wait, info.num_ack_pending
    finally: await nc.close()


async def run(tmp):
    s = Stack(tmp, f"kif{os.getpid()}", 3600, {}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
    names, devices, lock = [f"dev{i:02d}" for i in range(DEVICES)], [], None
    rows = lambda: int(s.sql("SELECT count(*) FROM held_row WHERE note LIKE 'dev%'"))  # noqa: E731

    def more(last):
        for c, name in devices:
            for _ in range(HALF):
                last[name] = c.mutate("held_row", "INSERT", {"id": str(uuid.uuid4())}, {"note": name}, after=last.get(name))["msgId"]
            for _ in range(10): c.poll(20)

    try:
        s.start(dict.fromkeys(names, "_default"))
        s.sql("CREATE TABLE held_row (id uuid PRIMARY KEY, note text, updated_at timestamptz NOT NULL DEFAULT now());"
              "CREATE TABLE parks (at timestamptz); CREATE FUNCTION parked() RETURNS trigger LANGUAGE plpgsql SECURITY DEFINER SET search_path = public AS "
              "$$ BEGIN INSERT INTO parks VALUES (now()); RETURN NEW; END $$;"
              "CREATE TRIGGER parked AFTER INSERT ON zebridge_private.mutation_parked FOR EACH ROW EXECUTE FUNCTION parked();"
              "SELECT * FROM zebridge_enable('public.held_row', public_reason => 'chain fixture', writable => true, version_col => 'updated_at', "
              "allow_physical_deletes => true, generations => true, publication => 'rr_pub', dry_run => false);"
              "INSERT INTO held_row (id, note) VALUES (gen_random_uuid(), 'seed')")
        first = s.bridge_up(); s.wait_log(first, "Ready! Pulling mutations")
        js = await Js().open(s)
        check("the tenant mapping is published", await js.tenants_ready(s.creds)); await js.close()
        for n in names: devices.append((Lib(str(tmp / f"{n}.db"), ["held_row"], client_id=n, principal=n, creds=s.creds[n], nats_url=s.url), n))

        lock = subprocess.Popen([*s.psql, "-d", s.name], stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, text=True)
        lock.stdin.write("BEGIN; LOCK TABLE held_row IN SHARE MODE;\n"); lock.stdin.flush()
        await asyncio.sleep(.5)
        last = {}; more(last)
        _, pending = await ack_wait(s)
        p = s.procs.pop(first); p.kill(); p.wait()
        check(f"the bridge is killed holding {pending} write(s), none applied", pending == DEVICES * HALF and rows() == 0)
        more(last)
        lock.stdin.close(); lock.wait(); lock = None

        second = s.bridge_up(); up = time.monotonic()
        while rows() < DEVICES * HALF and time.monotonic() - up < 20: await asyncio.sleep(.05)
        took = time.monotonic() - up
        check(f"1. what it held is applied {took:.1f} s after the start", took < 4)
        while rows() < 2 * DEVICES * HALF and time.monotonic() - up < 40: await asyncio.sleep(.1)
        n, parks = rows(), int(s.sql("SELECT count(*) FROM parks"))
        check(f"2. {n} of {2 * DEVICES * HALF} writes landed, {parks} arrived before the one they name", n == 2 * DEVICES * HALF and parks == 0)
        now, pending = await ack_wait(s)
        check(f"3. ack_wait is {now:g} s again", now == 10)

        s.bridge_down(second)
        await ack_wait(s, to=0.5)
        third = s.bridge_up(); s.wait_log(third, "Mutation dispatcher: pulling")
        now, _ = await ack_wait(s)
        check(f"3. left at 0.5 s by an interrupted start, the next one starts and sets it to {now:g} s", now == 10)
    finally:
        if lock: lock.kill()
        for c, _ in devices: c.close()
        s.stop()


def main():
    with tempfile.TemporaryDirectory(prefix="zb-inflight-") as d:
        try: asyncio.run(run(pathlib.Path(d)))
        except Exception as e: check(f"raised: {type(e).__name__}: {str(e)[:600]}", False)
    if rr.failed: zb.bad(f"{rr.failed} check(s) failed"); return 1
    zb.ok("a killed bridge's writes come back first, and at once"); return 0


if __name__ == "__main__":
    sys.exit(main())
