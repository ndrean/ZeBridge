#!/usr/bin/env python3
"""A bridge's machine vanishes halfway through a write: its open transaction does not hold up the next bridge.

Nothing closes the session, so PostgreSQL keeps its locks. Found on three machines: the bridge that took over waited 26 s
behind them, until the lost machine came back. Here a session of the writer role locks a row and says nothing more, as a
vanished bridge's does, and a device writes that row:

  1. the write waits for the silent session, then lands once PostgreSQL has dropped it (5 s, a setting of the role)
  2. what the silent session had changed is undone

Usage:  python scripts/scenarios/vanished_writer.py        (about 30 s)
Needs PostgreSQL (ZB_TEST_PG_PORT, 5432), nats-server, zig-out/bin/bridge, libzb. Private stack.
"""
import asyncio, os, pathlib, subprocess, sys, tempfile, time, uuid

import zb
import recreate_recovery as rr
from clients import Lib
from recreate_recovery import Js, Stack, check


async def run(tmp):
    s = Stack(tmp, f"vwr{os.getpid()}", 3600, {}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
    row, device, silent = str(uuid.uuid4()), None, None
    note = lambda: s.sql(f"SELECT note FROM held_row WHERE id = '{row}'")  # noqa: E731
    try:
        s.start({"dev": "_default"})
        s.sql("CREATE TABLE held_row (id uuid PRIMARY KEY, note text, updated_at timestamptz NOT NULL DEFAULT now());"
              "SELECT * FROM zebridge_enable('public.held_row', public_reason => 'fixture', writable => true, version_col => 'updated_at', "
              "allow_physical_deletes => true, generations => true, publication => 'rr_pub', dry_run => false);"
              f"INSERT INTO held_row (id, note) VALUES ('{row}', 'seed')")
        s.wait_log(s.bridge_up(), "Ready! Pulling mutations")
        js = await Js().open(s)
        check("the tenant mapping is published", await js.tenants_ready(s.creds)); await js.close()
        device = Lib(str(tmp / "dev.db"), ["held_row"], client_id="dev", principal="dev", creds=s.creds["dev"], nats_url=s.url)

        silent = subprocess.Popen(["psql", "-XqAt", "-d", s.env["DATABASE_WRITER_URL"]], stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL, text=True)
        silent.stdin.write(f"BEGIN; UPDATE held_row SET note = 'half' WHERE id = '{row}' RETURNING note;\n"); silent.stdin.flush()
        check("a session of the writer role holds the row, then says nothing", silent.stdout.readline().strip() == "half")

        t = time.monotonic()
        device.mutate("held_row", "UPDATE", {"id": row}, {"note": "device"})
        waited = False
        while note() != "device" and time.monotonic() - t < 25:
            waited = waited or s.sql("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock'") != "0"
            device.poll(100)
        took = time.monotonic() - t
        check(f"1. the device's write waited behind it, and landed after {took:.1f} s", waited and note() == "device" and took < 15)
        check("2. no session is left inside a transaction, and its change is undone",
              s.sql("SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state = 'idle in transaction'") == "0" and note() != "half")
    finally:
        if silent: silent.kill()
        if device: device.close()
        s.stop()


def main():
    with tempfile.TemporaryDirectory(prefix="zb-vanished-") as d:
        try: asyncio.run(run(pathlib.Path(d)))
        except Exception as e: check(f"raised: {type(e).__name__}: {str(e)[:600]}", False)
    if rr.failed: zb.bad(f"{rr.failed} check(s) failed"); return 1
    zb.ok("a vanished bridge's open transaction does not hold up the next one"); return 0


if __name__ == "__main__":
    sys.exit(main())
