#!/usr/bin/env python3
"""PostgreSQL comes back on a server that is behind, and the bridge stays up: what a takeover by an asynchronous
standby is, seen from the bridge.

The positions the bridge remembers are then ahead of the server's own. Sent there, as every keepalive did, they
moved the slot past the end of the WAL: what the new server wrote next fell under the slot, and a bridge that
reconnected never got it.

Played on a PostgreSQL of its own (a container and its volume): killed, its disk copied, started again; rows are
written and confirmed; killed, the copy put back, started. Then:

  A  the slot stays within the new server's WAL, past a keepalive (10 s)
  B  rows written while the bridge is stopped reach the stream once it is back

Not played: the rows the old server had and the new one lost. NATS keeps them, and only a standby the bridge never
overtakes prevents it (synchronized_standby_slots).

Usage:  python scripts/scenarios/postgres_behind.py        (about 50 s)
Needs Docker (postgres:18.7-trixie, or ZB_TEST_PG_IMAGE), nats-server and zig-out/bin/bridge. Private stack.
"""
import asyncio, os, pathlib, socket, subprocess, sys, tempfile, time

import zb
import recreate_recovery as rr
from recreate_recovery import Stack, check, T

IMAGE = os.environ.get("ZB_TEST_PG_IMAGE", "postgres:18.7-trixie")
NAME = f"zb-scn-behind-{os.getpid()}"


def docker(*a, ok=True):
    r = subprocess.run(["docker", *a], capture_output=True, text=True)
    if ok and r.returncode: raise RuntimeError(f"docker {a[0]}: {r.stderr.strip()[-300:]}")
    return r.stdout.strip()


async def until(fn, timeout):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        try:
            v = fn()
            if (await v if asyncio.iscoroutine(v) else v): return True
        except RuntimeError: pass   # PostgreSQL is starting
        await asyncio.sleep(.5)
    return False


async def run(tmp, port):
    def copy(a, b):
        docker("run", "--rm", "-v", f"{NAME}-{a}:/a", "-v", f"{NAME}-{b}:/b", "--entrypoint", "sh", IMAGE, "-c", "find /b -mindepth 1 -delete; cp -a /a/. /b/")

    docker("run", "-d", "--name", NAME, "-p", f"127.0.0.1:{port}:5432", "-v", f"{NAME}-data:/var/lib/postgresql", "-e", "POSTGRES_HOST_AUTH_METHOD=trust",
           IMAGE, "-c", "wal_level=logical", "-c", "max_connections=200")
    stack, js = Stack(tmp, "bhd", 3600, {"CONFIRM_HOLD_MS": "2000"}, port), None

    async def up():
        # over TCP: the image's first start answers on its socket before the real server runs
        return await until(lambda: docker("exec", NAME, "pg_isready", "-h", "127.0.0.1", ok=False).endswith("accepting connections"), 60)

    def position(what): return int(stack.sql(f"SELECT ({what} - '0/0')::bigint").strip())
    slot = f"(SELECT confirmed_flush_lsn FROM pg_replication_slots WHERE slot_name = '{stack.name}_slot')"
    streaming = lambda: stack.sql(f"SELECT active FROM pg_replication_slots WHERE slot_name = '{stack.name}_slot'").strip() == "t"  # noqa: E731
    try:
        check("PostgreSQL is up", await up())
        stack.start({"wp": "acme"})
        stack.create_table({"acme": 5}, "w-")
        label = stack.bridge_up()
        js = await rr.Js().open(stack)
        check("the tenant's stream is there", await until(lambda: js.stream("CDC_acme"), 40))
        docker("kill", NAME); copy("data", "copy"); docker("start", NAME); await up()
        check("the bridge is back on it", await until(streaming, 60))

        for k in range(4):
            stack.sql(f"INSERT INTO public.{T} (id, tenant_id, note) SELECT 'gone-{k}-' || i, 'acme', 'gone' FROM generate_series(1, 200) i; SELECT pg_switch_wal()")
        high = position("pg_current_wal_lsn()")
        stack.sql(f"INSERT INTO public.{T} (id, tenant_id, note) VALUES ('gone-last', 'acme', 'gone')")
        check("the bridge confirmed what the standby will not have", await until(lambda: position(slot) > high, 60))

        docker("kill", NAME); copy("copy", "data"); docker("start", NAME); await up()
        low = position("pg_current_wal_lsn()")
        check(f"PostgreSQL is back, {(high - low) >> 20} MB behind", low < high)
        check("the bridge, never restarted, is back on it", await until(streaming, 60) and stack.procs[label].poll() is None)
        await asyncio.sleep(15)
        at, end = position(slot), position("pg_current_wal_lsn()")
        check(f"A  the slot stays within this server's WAL (slot {at:x}, end {end:x})", at <= end)

        stack.procs[label].kill(); stack.procs.pop(label).wait()
        first = (await js.stream("CDC_acme"))["last"] + 1
        stack.sql(f"INSERT INTO public.{T} (id, tenant_id, note) SELECT 'new-' || i, 'acme', 'new' FROM generate_series(1, 5) i")
        stack.bridge_up()

        async def arrived():
            got = set()
            for seq in range(first, (await js.stream("CDC_acme"))["last"] + 1):
                body = zb.decode((await js.js.get_msg("CDC_acme", seq=seq)).data)
                got |= {e["data"].get("id") for e in (body if isinstance(body, list) else [body])}
            return {f"new-{i}" for i in range(1, 6)} <= got
        check("B  rows written while the bridge was stopped reach the stream", await until(arrived, 30))
    finally:
        try:
            if js is not None: await js.close()
        finally:
            try: stack.stop()
            finally:
                docker("rm", "-f", NAME, ok=False)
                docker("volume", "rm", f"{NAME}-data", f"{NAME}-copy", ok=False)


def main():
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0)); port = s.getsockname()[1]
    with tempfile.TemporaryDirectory(prefix="zb-behind-") as d:
        try:
            asyncio.run(run(pathlib.Path(d), port))
        except Exception as e:
            check(f"raised: {type(e).__name__}: {str(e)[:500]}", False)
    if rr.failed:
        zb.bad(f"{rr.failed} check(s) failed")
        return 1
    zb.ok("PostgreSQL on a server that is behind: nothing it writes next is skipped")
    return 0


if __name__ == "__main__":
    sys.exit(main())
