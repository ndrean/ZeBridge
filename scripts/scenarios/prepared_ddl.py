#!/usr/bin/env python3
"""The bridge's prepared statements outlive a migration of the table they write to.

One client sends 1,500 chained writes while the table gains a column, loses it, and has a column's type changed. PostgreSQL refuses
a prepared statement whose table no longer fits it: every write must still be accepted, once. Private stack.
"""
import asyncio
import os
import pathlib
import sys
import tempfile
import time

import msgpack
import nats
import zb
from ingress_ordering import C as TABLE, PRINCIPAL, TENANT, ordered_id
from recreate_recovery import Stack

N = 1500


async def main():
    s = Stack(pathlib.Path(tempfile.mkdtemp(prefix="zb_ddl_")), "prepared_ddl", 120, {"ZB_INGRESS_LANES": "2"}, pg_port=int(os.getenv("ZB_TEST_PG_PORT", "5432")))
    s.bridge_bin = pathlib.Path(os.getenv("ZB_BRIDGE_BIN", s.bridge_bin))
    nc = None
    try:
        s.start({PRINCIPAL: TENANT})
        s.env["MUTATION_ADMISSION"] = "1"
        s.sql(f"CREATE TABLE {TABLE}(id text PRIMARY KEY, tenant_id text NOT NULL, n int, updated_at timestamptz NOT NULL DEFAULT now(), deleted_at timestamptz)")
        s.sql(f"SELECT count(*) FROM zebridge_enable('public.{TABLE}'::regclass,writable=>true,tenant_col=>'tenant_id',version_col=>'updated_at',tombstone_col=>'deleted_at',publication=>'rr_pub',dry_run=>false)")
        s.spawn("admission", [str(s.bridge_bin), "--mutation-ingress"], s.env)
        s.wait_log("admission", "mutation admission ready")
        label = s.bridge_up()
        nc = await nats.connect(s.url, user_credentials=s.creds[PRINCIPAL], inbox_prefix=f"_INBOX.{PRINCIPAL}".encode())
        js = nc.jetstream(domain="hub")
        version = s.sql("SELECT to_char(clock_timestamp() AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"')")
        answers = {}

        async def on_verdict(m):
            if not m.subject.endswith(".held"): answers.setdefault(m.subject.rsplit(".", 1)[-1], zb.decode(m.data))

        await nc.subscribe(f"{zb.TOPOLOGY['subjects']['mutation_ack_prefix']}.{PRINCIPAL}.>", cb=on_verdict)
        subject = zb.subject(zb.TOPOLOGY["subjects"]["mutations_prefix"], PRINCIPAL, TABLE) + ".insert"
        steps = {300: f"ALTER TABLE {TABLE} ADD COLUMN extra text DEFAULT 'x'", 700: f"ALTER TABLE {TABLE} DROP COLUMN extra", 1100: f"ALTER TABLE {TABLE} ALTER COLUMN n TYPE bigint"}
        ids, before = [], None
        for i in range(N):
            if i in steps: await asyncio.to_thread(s.sql, steps[i])
            mid = ordered_id(TABLE)
            await js.publish(subject, msgpack.packb(dict(key={"id": f"r{i}"}, data=dict(id=f"r{i}", tenant_id=TENANT, n=i, updated_at=version), version=version,
                                                         client_id="one-client", ordering=1, predecessor=before)), headers={"Nats-Msg-Id": mid}, timeout=10)
            ids.append(mid); before = mid
            await asyncio.sleep(.003)
        end = time.monotonic() + 40
        while any(m not in answers for m in ids) and time.monotonic() < end: await asyncio.sleep(.1)
        accepted, rows = sum(answers.get(m, {}).get("status") == "accepted" for m in ids), int(s.sql(f"SELECT count(*) FROM {TABLE} WHERE n::text = substr(id, 2)"))
        for i, m in enumerate(ids):
            if answers.get(m, {}).get("status") != "accepted": zb.bad(f"write {i}: {answers.get(m, 'no answer')}")
        log = open(s.log(label), errors="replace").read()
        (zb.ok if accepted == rows == N else zb.bad)(f"{accepted} accepted, {rows} rows with their value, of {N}, across three migrations")
        zb.ok("statements refused after a migration: %d" % (log.count("must not change result type") + log.count("prepared statement")))
        return accepted == rows == N
    finally:
        if nc: await nc.close()
        s.stop()


if __name__ == "__main__":
    sys.exit(0 if asyncio.run(main()) else 1)
