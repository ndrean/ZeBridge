#!/usr/bin/env python3
"""A slot that sends again what it had not confirmed leaves every replica on the newest value.

A change's message id was its WAL position, table and operation, so JetStream dropped a replayed change as a
repeat. But the bridge groups changes, and a replay is grouped differently: two inserts that had travelled alone
came back in one batch, under a new id, and were stored again, while the update that followed them, alone both
times, was dropped. The insert came last, and every replica went back to it (2026-12-31, 43 rows of 745).

On a private stack with a libzb replica: two inserts 1 s apart, then an update of the first row; then, before the
slot has confirmed them (CONFIRM_HOLD_MS), the replay:

  A  the replication connection is cut          B  the bridge is killed and started again

Each time the replica must equal PostgreSQL, and so must the last message of the stream for that row.

Usage:  python scripts/scenarios/replay_whole.py        (about 40 s)
Needs a PostgreSQL superuser at 127.0.0.1:${ZB_TEST_PG_PORT:-5432}, nats-server, libzb and zig-out/bin/bridge.
"""
import asyncio, os, pathlib, sys, tempfile, time

import zb
import recreate_recovery as rr
from recreate_recovery import Stack, Client, check, T


async def until(fn, timeout):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        v = fn()
        if (await v if asyncio.iscoroutine(v) else v): return True
        await asyncio.sleep(.3)
    return False


async def run(tmp):
    stack, js = Stack(tmp, "rwh", 3600, {}, int(os.environ.get("ZB_TEST_PG_PORT", "5432"))), None
    try:
        stack.start({"wp": "acme"})
        stack.create_table({"acme": 20}, "w-")
        label = stack.bridge_up()
        js = await rr.Js().open(stack)

        async def mapped():
            try: return bool(await js.js.get_last_msg("KV_tenants", "$KV.tenants.wp"))
            except Exception: return False
        check("its principal is mapped", await until(mapped, 30))
        client = Client(stack, "rwh", "wp", "acme")
        client.start()
        check("the replica is seeded", await until(lambda: client.rows() == stack.truth("acme"), 90))

        async def last(): return (await js.js.stream_info("CDC_acme")).state.last_seq

        async def newest(key):
            """The note in the stream's last message for this row."""
            found = None
            for seq in range(first, await last() + 1):
                body = zb.decode((await js.js.get_msg("CDC_acme", seq=seq)).data)
                for e in body if isinstance(body, list) else [body]:
                    if e["data"].get("id") == key: found = e["data"].get("note")
            return found

        for case, what in (("A", "the replication connection cut"), ("B", "the bridge killed")):
            first = await last() + 1
            key = f"{case}-1"
            for sql in (f"INSERT INTO public.{T} (id, tenant_id, note) VALUES ('{key}', 'acme', 'old')",
                        f"INSERT INTO public.{T} (id, tenant_id, note) VALUES ('{case}-2', 'acme', 'other')",
                        f"UPDATE public.{T} SET note = 'new', updated_at = now() WHERE id = '{key}'"):
                stack.sql(sql)
                await asyncio.sleep(1)   # over the publisher's 0.5 s: each travels alone
            before = await last()
            check(f"{case}  the three changes travelled alone ({before - first + 1} messages)", before - first + 1 == 3)
            if case == "A":
                stack.sql(f"SELECT pg_terminate_backend(active_pid) FROM pg_replication_slots WHERE slot_name = '{stack.name}_slot'")
            else:
                stack.procs[label].kill()
                stack.procs.pop(label).wait()
                label = stack.bridge_up()
            check(f"{case}  {what}: the slot sent them again", await until(lambda: replayed(last, before), 30))
            stack.sql(f"INSERT INTO public.{T} (id, tenant_id, note) VALUES ('{case}-3', 'acme', 'marker')")
            check(f"{case}  the replica follows on", await until(lambda: f"{case}-3" in (client.rows() or {}), 60))
            got, truth = client.rows(), stack.truth("acme")
            check(f"{case}  the replica equals PostgreSQL (row {key}: {got.get(key)!r}, PostgreSQL {truth[key]!r})", got == truth)
            n = await newest(key)
            check(f"{case}  the stream's last message for it holds the newest value ({n!r})", n == "new")
    finally:
        try:
            if js is not None: await js.close()
        finally:
            stack.stop()


async def replayed(last, before): return await last() > before


def main():
    with tempfile.TemporaryDirectory(prefix="zb-replay-whole-") as d:
        try:
            asyncio.run(run(pathlib.Path(d)))
        except Exception as e:
            check(f"raised: {type(e).__name__}: {str(e)[:500]}", False)
    if rr.failed:
        zb.bad(f"{rr.failed} check(s) failed")
        return 1
    zb.ok("a replay is kept whole: every replica ends on the newest value")
    return 0


if __name__ == "__main__":
    sys.exit(main())
