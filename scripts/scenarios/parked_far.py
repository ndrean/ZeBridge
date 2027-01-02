#!/usr/bin/env python3
"""The answers of writes that waited for a predecessor, when NATS is 6 ms away (a cluster whose leader is on another machine).

A chain of 1,000 writes arrives without its first one: all are parked. The first one comes, and every write must be answered
in a few seconds. Each answer used to wait for the PubAck of the one before: 1,000 x 12 ms, and a cluster that had lost a
machine needed four minutes for a backlog of one (rented machines, 2027-01-02). Private stack.
"""
import asyncio
import os
import pathlib
import socket
import subprocess
import sys
import tempfile
import time

import msgpack
import nats
import zb
from ingress_ordering import C as TABLE, PRINCIPAL, TENANT, ordered_id
from recreate_recovery import Stack

N = 1000
MAX_S = 6


async def main():
    s = Stack(pathlib.Path(tempfile.mkdtemp(prefix="zb_far_")), "parked_far", 120, {"ZB_INGRESS_LANES": "4"}, pg_port=int(os.getenv("ZB_TEST_PG_PORT", "5432")))
    s.bridge_bin = pathlib.Path(os.getenv("ZB_BRIDGE_BIN", s.bridge_bin))
    proxy = nc = None
    try:
        s.start({PRINCIPAL: TENANT})
        s.env["MUTATION_ADMISSION"] = "1"
        s.sql(f"CREATE TABLE {TABLE}(id text PRIMARY KEY, tenant_id text NOT NULL, updated_at timestamptz NOT NULL DEFAULT now(), deleted_at timestamptz)")
        s.sql(f"SELECT count(*) FROM zebridge_enable('public.{TABLE}'::regclass,writable=>true,tenant_col=>'tenant_id',version_col=>'updated_at',tombstone_col=>'deleted_at',publication=>'rr_pub',dry_run=>false)")
        s.spawn("admission", [str(s.bridge_bin), "--mutation-ingress"], s.env)
        s.wait_log("admission", "mutation admission ready")
        with socket.socket() as free:
            free.bind(("127.0.0.1", 0))
            far = free.getsockname()[1]
        proxy = subprocess.Popen([sys.executable, str(pathlib.Path(__file__).with_name("slowproxy.py")), "--listen", f"127.0.0.1:{far}",
                                  "--target", s.url.removeprefix("nats://"), "--mbit", "0", "--delay-ms", "6"], stdout=subprocess.DEVNULL)
        await asyncio.sleep(1)
        s.env["NATS_URL"] = f"nats://127.0.0.1:{far}"
        s.bridge_up()
        nc = await nats.connect(s.url, user_credentials=s.creds[PRINCIPAL], inbox_prefix=f"_INBOX.{PRINCIPAL}".encode())
        js = nc.jetstream(domain="hub")
        version = s.sql("SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')")
        answered = {}

        async def on_verdict(m):
            if not m.subject.endswith(".held"):
                answered.setdefault(m.subject.rsplit(".", 1)[-1], (zb.decode(m.data)["status"], time.monotonic()))

        await nc.subscribe(f"{zb.TOPOLOGY['subjects']['mutation_ack_prefix']}.{PRINCIPAL}.>", cb=on_verdict)
        subject = zb.subject(zb.TOPOLOGY["subjects"]["mutations_prefix"], PRINCIPAL, TABLE) + ".insert"
        chain, before = [], None
        for i in range(N + 1):
            mid = ordered_id(TABLE)
            data = dict(id=f"r{i}", tenant_id=TENANT, updated_at=version)
            chain.append((mid, msgpack.packb(dict(key={"id": f"r{i}"}, data=data, version=version, client_id="one-client", ordering=1, predecessor=before))))
            before = mid

        async def send(w):
            await js.publish(subject, w[1], headers={"Nats-Msg-Id": w[0]}, timeout=10)

        for w in chain[1:]:
            await send(w)
        parked = lambda: int(s.sql("SELECT count(*) FROM zebridge_private.mutation_parked"))
        end = time.monotonic() + 60
        while parked() < N and time.monotonic() < end:
            await asyncio.sleep(.2)
        n = parked()
        (zb.ok if n == N else zb.bad)(f"{n} of {N} writes wait for the one that is missing")
        t = time.monotonic()
        await send(chain[0])
        while any(mid not in answered for mid, _ in chain) and time.monotonic() < t + 60:
            await asyncio.sleep(.05)
        mine = [answered.get(mid, ("none", t + 60)) for mid, _ in chain]
        took = max(at for _, at in mine) - t
        good = sum(status == "accepted" for status, _ in mine)
        rows = int(s.sql(f"SELECT count(*) FROM {TABLE}"))
        (zb.ok if good == rows == N + 1 else zb.bad)(f"{good} accepted, {rows} rows, of {N + 1}")
        (zb.ok if took < MAX_S else zb.bad)(f"all answered in {took:.1f} s (under {MAX_S})")
        return n == N and good == rows == N + 1 and took < MAX_S
    finally:
        if nc:
            await nc.close()
        if proxy:
            proxy.terminate()
        s.stop()


sys.exit(0 if asyncio.run(main()) else 1)
