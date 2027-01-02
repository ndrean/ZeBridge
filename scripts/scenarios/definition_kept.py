#!/usr/bin/env python3
"""A table's new definition reaches every client, whatever restarts around the migration.

  1. The bridge is killed right after a migration. At its start it publishes the current definition, then the slot
     replays the migration's older steps: `schemas` must never go back to a definition without the new column.
  2. A client's link to NATS is down for 15 s, long enough for NATS to forget its watch on `schemas`, and the table
     is migrated after its return: the client must have the column without being restarted.

Rented machines, 2027-01-02: 682 of 1,000 clients stayed on the old definition, empty, until they restarted. Private stack.
"""
import asyncio
import os
import pathlib
import socket
import subprocess
import sys
import tempfile
import time

import nats
import zb
from recreate_recovery import Client, Stack, T, TsClient

WHO, TENANT = "omar", "acme"


async def stored(s):
    """Every version of the table's definition still in `schemas`, oldest first: the text."""
    nc = await nats.connect(s.url, user_credentials=s.bridge_creds, inbox_prefix=b"_INBOX.bridge")
    try:
        out, js = [], nc.jetstream(domain="hub")
        for seq in range(1, 60):
            try: m = await js.get_msg("KV_schemas", seq)
            except nats.js.errors.NotFoundError: continue
            if m.subject.endswith("." + T):
                out.append(m.data.decode())
        return out
    finally:
        await nc.close()


def wait(what, budget=60):
    end = time.monotonic() + budget
    while time.monotonic() < end:
        if what(): return True
        time.sleep(.3)
    return False


def main():
    s = Stack(pathlib.Path(tempfile.mkdtemp(prefix="zb_def_")), "definition", 5, {}, pg_port=int(os.getenv("ZB_TEST_PG_PORT", "5432")))
    s.bridge_bin = pathlib.Path(os.getenv("ZB_BRIDGE_BIN", s.bridge_bin))
    good, link = [], None

    def check(ok, text):
        (zb.ok if ok else zb.bad)(text); good.append(bool(ok))

    def connect_link():
        p = subprocess.Popen([sys.executable, str(pathlib.Path(__file__).with_name("slowproxy.py")), "--listen", f"127.0.0.1:{far}",
                              "--target", s.url.removeprefix("nats://"), "--mbit", "0", "--delay-ms", "0"], stdout=subprocess.DEVNULL)
        time.sleep(1)
        return p

    try:
        s.start({WHO: TENANT})
        bridge = s.bridge_up()
        s.create_table({TENANT: 5}, "r")
        s.sql(f"ALTER TABLE {T} ADD COLUMN first text")
        has = lambda text: '"first"' in text
        check(wait(lambda: has((asyncio.run(stored(s)) or [""])[-1])), "the migration is published")
        s.procs[bridge].kill(); s.procs.pop(bridge).wait()   # before PostgreSQL hears what was stored
        before = len(asyncio.run(stored(s)))
        bridge = s.bridge_up(); time.sleep(4)
        since = asyncio.run(stored(s))[before:]
        check(since and all(map(has, since)), f"after a kill, {len(since)} definition(s) published, all with the new column: {[has(t) for t in since]}")

        with socket.socket() as free:
            free.bind(("127.0.0.1", 0)); far = free.getsockname()[1]
        link = connect_link()
        clients = {"libzb": Client(s, "watcher", WHO, TENANT, lib=os.getenv("ZB_LIB")), "zb-client-ts": TsClient(s, "watcherts", WHO, TENANT)}
        s.url, direct = f"nats://127.0.0.1:{far}", s.url
        for c in clients.values(): c.start()
        s.url = direct
        for who, c in clients.items():
            check(wait(lambda: len(c.rows() or {}) == 5), f"{who} has the 5 rows")
        link.kill(); link.wait(); time.sleep(15)
        link = connect_link()
        s.sql(f"INSERT INTO {T} (id, tenant_id, note) VALUES ('back', '{TENANT}', 'x')")
        for who, c in clients.items():
            check(wait(lambda: "back" in (c.rows() or {})), f"the link was down for 15 s; {who} is back")
        s.sql(f"ALTER TABLE {T} ADD COLUMN second text DEFAULT 'filled'")
        for who, c in clients.items():
            check(wait(lambda: any(r[1] == "second" for r in c._q(f"PRAGMA table_info({T})") or []), 40), f"a migration after that reaches {who}, without a restart")
        return all(good)
    finally:
        s.stop()
        if link: link.kill()


if __name__ == "__main__":
    sys.exit(0 if main() else 1)
