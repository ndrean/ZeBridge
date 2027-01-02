#!/usr/bin/env python3
"""The NATS machine the bridge is connected to vanishes: the bridge moves to its next address by itself, in seconds.

Nothing closes the connections, and a bridge that fetches writes takes the silence for "no write": with the client
library's default ping (2 minutes, given up at the third) it served nobody for up to six minutes. NATS_URL names two ways
to one server: the first goes through a relay, which is frozen (SIGSTOP) and so goes silent without closing anything. A
device connected directly then writes; no other change is published, which would wake the bridge by its own timeout.

  1. the device's write lands within 30 s

Usage:  python scripts/scenarios/vanished_nats.py        (about 30 s)
Needs PostgreSQL (ZB_TEST_PG_PORT, 5432), nats-server, zig-out/bin/bridge, libzb. Private stack.
"""
import asyncio, os, pathlib, signal, sys, tempfile, time, uuid

import zb
import recreate_recovery as rr
from clients import Lib
from recreate_recovery import Js, Stack, check, port


async def run(tmp):
    s = Stack(tmp, f"vns{os.getpid()}", 3600, {}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
    device = None
    try:
        s.start({"dev": "_default"})
        relay = port()
        s.spawn("relay", [sys.executable, str(zb.ROOT / "scripts/scenarios/netem.py"), "--listen", str(relay), "--to", s.url.removeprefix("nats://")], dict(os.environ))
        s.wait_log("relay", "listening", 10)
        s.env["NATS_URL"] = f"nats://127.0.0.1:{relay},{s.url}"
        s.sql("CREATE TABLE held_row (id uuid PRIMARY KEY, note text, updated_at timestamptz NOT NULL DEFAULT now());"
              "SELECT * FROM zebridge_enable('public.held_row', public_reason => 'fixture', writable => true, version_col => 'updated_at', "
              "allow_physical_deletes => true, generations => true, publication => 'rr_pub', dry_run => false);"
              "INSERT INTO held_row (id, note) VALUES (gen_random_uuid(), 'seed')")
        s.wait_log(s.bridge_up(), "Ready! Pulling mutations")
        js = await Js().open(s)
        check("the tenant mapping is published", await js.tenants_ready(s.creds)); await js.close()
        device = Lib(str(tmp / "dev.db"), ["held_row"], client_id="dev", principal="dev", creds=s.creds["dev"], nats_url=s.url)

        def write(wait):
            t, row = time.monotonic(), str(uuid.uuid4())
            device.mutate("held_row", "INSERT", {"id": row}, {"note": "device"})
            while time.monotonic() - t < wait:
                device.poll(100)
                if s.sql(f"SELECT count(*) FROM held_row WHERE id = '{row}'") == "1": return time.monotonic() - t
            return None

        took = write(10)
        check("before: the device's write lands through the relay", took is not None and open(s.log("relay")).read().count("conn ") > 0)
        os.kill(s.procs["relay"].pid, signal.SIGSTOP)
        took = write(40)
        check(f"1. the relay silent, the write lands after {took:.1f} s" if took else "1. the relay silent, the write has not landed after 40 s", took is not None and took < 30)
    finally:
        if "relay" in s.procs: os.kill(s.procs["relay"].pid, signal.SIGCONT)
        if device: device.close()
        s.stop()


def main():
    with tempfile.TemporaryDirectory(prefix="zb-vanished-nats-") as d:
        try: asyncio.run(run(pathlib.Path(d)))
        except Exception as e: check(f"raised: {type(e).__name__}: {str(e)[:600]}", False)
    if rr.failed: zb.bad(f"{rr.failed} check(s) failed"); return 1
    zb.ok("a silent NATS does not hold the bridge"); return 0


if __name__ == "__main__":
    sys.exit(main())
