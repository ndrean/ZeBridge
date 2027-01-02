#!/usr/bin/env python3
"""The NATS machine the bridge or a client is connected to vanishes: each moves to its next address by itself.

Nothing closes the connections, and a bridge that fetches writes takes the silence for "no write": with the client
library's default ping (2 minutes, given up at the third) it served nobody for up to six minutes. NATS_URL names two ways
to one server: the first goes through a relay, which is frozen (SIGSTOP) and so goes silent without closing anything. A
device connected directly then writes; no other change is published, which would wake the bridge by its own timeout.

  1. the device's write lands within 30 s
  2. a libzb client and a zb-client-ts client behind the same relay get a new row within 60 s
  3. the libzb client's host sees `connected` go false, then true
  4. the other address stops too: false again

Usage:  python scripts/scenarios/vanished_nats.py        (about a minute)
Needs PostgreSQL (ZB_TEST_PG_PORT, 5432), nats-server, zig-out/bin/bridge, libzb, node. Private stack.
"""
import asyncio, os, pathlib, signal, sqlite3, sys, tempfile, time, uuid

import zb
import recreate_recovery as rr
from clients import Lib
from recreate_recovery import Js, Stack, check, port


async def run(tmp):
    s = Stack(tmp, f"vns{os.getpid()}", 3600, {}, int(os.environ.get("ZB_TEST_PG_PORT", "5432")))
    device = None
    try:
        s.start({"dev": "_default", "libzb": "_default", "ts": "_default"})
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

        readers = {"libzb": [sys.executable, "-c", LIBZB], "ts": ["node", "--experimental-strip-types", str(zb.ROOT / "scripts/scenarios/fence_client.mts")]}
        for w, args in readers.items():
            s.spawn(w, [*args, s.env["NATS_URL"], s.creds[w], str(tmp / f"{w}.db"), w, "held_row"], dict(os.environ, PYTHONPATH=str(zb.ROOT / "zb-python/src"), ZB_LIB=str(next((zb.ROOT / "libzb/zig-out/lib").glob("libzbcore.*")))))

        def has(w, note):
            try:
                with sqlite3.connect(f"file:{tmp / w}.db?mode=ro", uri=True) as db: return db.execute("SELECT count(*) FROM held_row WHERE note = ?", (note,)).fetchone()[0] > 0
            except sqlite3.Error: return False

        t = time.monotonic()
        while not all(has(w, "seed") for w in readers) and time.monotonic() - t < 40: time.sleep(.2)
        check("before: both clients have the first row, through the relay", all(has(w, "seed") for w in readers))
        took = write(10)
        check("before: the device's write lands through the relay", took is not None and open(s.log("relay")).read().count("conn ") > 0)
        os.kill(s.procs["relay"].pid, signal.SIGSTOP)
        silent = time.monotonic()
        took = write(40)
        check(f"1. the relay silent, the write lands after {took:.1f} s" if took else "1. the relay silent, the write has not landed after 40 s", took is not None and took < 30)
        s.sql("INSERT INTO held_row (id, note) VALUES (gen_random_uuid(), 'news')")
        got = {}
        while len(got) < 2 and time.monotonic() - silent < 60:
            got |= {w: time.monotonic() - silent for w in readers if w not in got and has(w, "news")}
            time.sleep(.2)
        said = lambda: [l.split(": ")[1] for l in open(s.log("libzb"), errors="replace").read().splitlines() if l.startswith("connected: ")]
        check(f"3. the libzb host is told that NATS does not answer, then that it is back ({said()})", said() == ["False", "True"])
        for w in readers:
            check(f"2. {w}: a new row arrives {got[w]:.0f} s after the silence began" if w in got else f"2. {w}: no new row 60 s after the silence began", w in got)
        s.procs["nats"].kill()
        t = time.monotonic()
        while len(said()) < 3 and time.monotonic() - t < 10: time.sleep(.1)
        check(f"4. no NATS left at all: the host is told after {time.monotonic() - t:.1f} s ({said()})", said() == ["False", "True", "False"])
    finally:
        if "relay" in s.procs: os.kill(s.procs["relay"].pid, signal.SIGCONT)
        if device: device.close()
        s.stop()


# A host that only watches `connected`, as an offline sign would.
LIBZB = '''
import sys, time
from zebridge import ZeBridge
url, creds, db, who, table = sys.argv[1:]
seen = [True]
def change(r):
    if r["connected"] != seen[0]: seen[0] = r["connected"]; print("connected:", r["connected"], flush=True)
ZeBridge(nats_url=url, creds_path=creds, db_path=db, principal=who, js_domain="hub", tables=[table], on_change=change)
time.sleep(3600)
'''


def main():
    with tempfile.TemporaryDirectory(prefix="zb-vanished-nats-") as d:
        try: asyncio.run(run(pathlib.Path(d)))
        except Exception as e: check(f"raised: {type(e).__name__}: {str(e)[:600]}", False)
    if rr.failed: zb.bad(f"{rr.failed} check(s) failed"); return 1
    zb.ok("a silent NATS does not hold the bridge"); return 0


if __name__ == "__main__":
    sys.exit(main())
