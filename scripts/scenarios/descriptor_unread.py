#!/usr/bin/env python3
"""PostgreSQL goes away while the bridge reads a table's descriptor: the published one stands.

A descriptor takes five queries. Until 2026-12-31 only the first was checked: when PostgreSQL was killed
between the columns and the key, the bridge published the table with no key at all, and every client
rebuilt it empty and discarded its queued writes (954 of them, on a rehearsal hub).

On a private stack, with a libzb replica that is online all along:

  1. the bridge restarts, and its connection is really closed after the column query (fault build, ZB_TEST_SCHEMA_LOST_FILE);
  2. $KV.schemas still names the key, the bridge goes on and says what it could not read;
  3. the replica keeps its rows, never re-keyed, and follows the next change;
  4. an ordinary restart publishes the descriptor again, the same key.

Usage:  python scripts/scenarios/descriptor_unread.py
Needs a PostgreSQL superuser at 127.0.0.1:${ZB_TEST_PG_PORT:-5432}, nats-server, libzb, zig-out/bin/bridge and the
fault build:  zig build -Doptimize=ReleaseSafe -Dtest-faults=true -p zig-out-faults
"""
import asyncio, json, os, pathlib, sys, tempfile, time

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
    check("the ordinary build carries no such hook", b"ZB_TEST_SCHEMA_LOST_FILE" not in rr.BRIDGE.read_bytes())
    if not rr.FAULT_BRIDGE.exists():
        check(f"{rr.FAULT_BRIDGE} exists ({rr.FAULT_BRIDGE_BUILD})", False)
        return
    stack, js = Stack(tmp, "dunr", 3600, {}, int(os.environ.get("ZB_TEST_PG_PORT", "5432"))), None
    try:
        stack.start({"wp": "acme"})
        stack.create_table({"acme": 200}, "d-")
        label = stack.bridge_up()
        js = await rr.Js().open(stack)

        async def kv(bucket, key):
            try: return await js.js.get_last_msg(f"KV_{bucket}", f"$KV.{bucket}.{key}")
            except Exception: return None

        async def descriptor():
            m = await kv("schemas", T)
            return (m.seq, json.loads(m.data)) if m else (0, {})
        check("its principal is mapped", await until(lambda: kv("tenants", "wp"), 30))
        client = Client(stack, "dunr", "wp", "acme")
        client.start()
        check("the replica is seeded", await until(lambda: client.rows() == stack.truth("acme"), 90))
        first = await descriptor()
        check(f"its descriptor names the key ({first[1].get('pk_columns')})", first[1].get("pk_columns") == ["id"])
        stack.bridge_down(label)

        lost = tmp / "lost"
        lost.write_text(T)
        ordinary, stack.bridge_bin, env = stack.bridge_bin, rr.FAULT_BRIDGE, stack.env
        stack.env = dict(env, ZB_TEST_SCHEMA_LOST_FILE=str(lost))
        label = stack.bridge_up()
        text = open(stack.log(label), errors="replace").read()
        check("the connection was lost after the column query", "ZB_TEST_SCHEMA_LOST_FILE fired" in text)
        check("the bridge says what it could not read, and goes on", f"Failed to query the key of {T}" in text)
        stack.sql(f"INSERT INTO public.{T} (id, tenant_id, note) VALUES ('after', 'acme', 'after')")
        check("the replica follows the next change, every row still there", await until(lambda: client.rows() == stack.truth("acme"), 60))
        now = await descriptor()
        check(f"the published descriptor still names the key ({now[1].get('pk_columns')})", now[1].get("pk_columns") == ["id"])
        check("the replica was never re-keyed", "key shape changed" not in client.text())
        stack.bridge_down(label)

        stack.bridge_bin, stack.env = ordinary, env
        label = stack.bridge_up()

        async def newer(): return (await descriptor())[0] > now[0]
        await until(newer, 20)
        again = await descriptor()
        check(f"an ordinary restart publishes it again, the same key ({again[1].get('pk_columns')})", again[0] > now[0] and again[1].get("pk_columns") == ["id"])
        check("... and the replica is still never re-keyed", "key shape changed" not in client.text())
    finally:
        try:
            if js is not None: await js.close()
        finally:
            stack.stop()


def main():
    with tempfile.TemporaryDirectory(prefix="zb-descriptor-unread-") as d:
        try:
            asyncio.run(run(pathlib.Path(d)))
        except Exception as e:
            check(f"raised: {type(e).__name__}: {str(e)[:500]}", False)
    if rr.failed:
        zb.bad(f"{rr.failed} check(s) failed")
        return 1
    zb.ok("a descriptor PostgreSQL could not finish answering is not published")
    return 0


if __name__ == "__main__":
    sys.exit(main())
