#!/usr/bin/env python3
"""A bridge with more tenants than one event can name, on a private stack (4 KB events: BASE_BUF=12).

  A  600 tenants: the bridge stays up, and starts again. The sweeper is mapped to every one of them, and the
     bridge published that list in one event: `RowTooLarge` ended the process, at every start
  B  one more tenant: its streams are made without asking NATS about the 600 others, and another tenant's
     change does not wait
  C  a principal in too many tenants for one event is named in the log, and the bridge goes on
  D  a tenant leaving the sweeper's list revokes nobody
  E  a readings stream lost while NATS was away is made again when it is back (nobody else would notice: the
     sensors publish to it)
  F  tenants made one by one while the fleet monitor walks the tenant list: each reload frees the list it
     replaces, and the monitor read the freed one (`panic: integer overflow`)
  G  only a tenant declared to have sensors (a `zb_sensors` row) gets a readings stream, live, whether the tenant
     is known already or born with that row

Needs a built bridge, PostgreSQL at 127.0.0.1:5432, nats-server.
"""
import asyncio, os, pathlib, sys, tempfile, time

import nats

import zb
from soak_smoke import Fixture, BRIDGE

N = int(os.environ.get("ZB_MANY_TENANTS", "600"))   # under 450, the old bridge gets as far as B


async def main():
    fails = []

    def check(ok, label):
        (zb.ok if ok else zb.bad)(label)
        if not ok:
            fails.append(label)

    os.environ.update(CDC_MAX_BYTES="4194304", READINGS_MAX_BYTES="4194304", FLEET_POLL_SECONDS="1")
    with tempfile.TemporaryDirectory(prefix="zb-many-") as d:
        tmp = pathlib.Path(d)
        s = Fixture(tmp)

        def log():
            return (tmp / f"{s.name}-bridge.log").read_text()

        async def until(what, seconds=60):
            end = time.monotonic() + seconds
            while time.monotonic() < end:
                try:
                    if await what():
                        return True
                except Exception:
                    pass
                await asyncio.sleep(.02)
            return False

        async def quiet():
            """No new reload for 2 s."""
            seen = -1
            while (n := log().count("catalogue reloaded live")) != seen:
                seen = n
                await asyncio.sleep(2)

        def up():
            return s.procs["bridge"].poll() is None

        try:
            await s.start()
            creds = str(next(tmp.glob("*/creds/bridge.creds")))
            nc = await nats.connect(s.url, user_credentials=creds, max_reconnect_attempts=-1, reconnect_time_wait=.2)
            js = nc.jetstream(timeout=10)

            async def there(stream):
                return bool(await js.stream_info(stream))

            # A
            s.sql(f"INSERT INTO zebridge_user_tenants (principal, tenant_id) SELECT 'p-' || i, 't-' || lpad(i::text, 4, '0') FROM generate_series(1, {N}) AS i")
            mapped = s.sql("SELECT count(*) FROM zebridge_user_tenants WHERE principal = 'zb_sweeper'")
            made = await until(lambda: there(f"CDC_t-{N:04d}"), 90)
            check(made and up() and int(mapped) == N, f"A  {N} tenants, the sweeper in {mapped}: the bridge is up (streams made: {made}, exit {s.procs['bridge'].poll()})")
            if up():
                await quiet()
                s.procs["bridge"].terminate()
                s.procs["bridge"].wait(timeout=30)
            s.spawn("bridge", [str(BRIDGE), "--pub", "hf2_pub", "--slot", s.name + "_slot", "--port", str(s.http)], s.env)
            ready = "Ready! Pulling mutations"
            end = time.monotonic() + 60
            while ready not in log() and up() and time.monotonic() < end:
                await asyncio.sleep(.1)
            await asyncio.sleep(2)
            check(up() and ready in log(), f"A  and it starts again (exit {s.procs['bridge'].poll()})")
            if fails:
                return 1
            await quiet()
            keys = await (await js.key_value("tenants")).keys()
            check("p-1" in keys and "zb_sweeper" not in keys, f"A  {len(keys)} tenant lists published, the sweeper's not among them")

            # B
            mark, before = len(log()), (await js.stream_info("CDC_t-0001")).state.last_seq
            t = time.monotonic()
            s.sql("INSERT INTO zebridge_user_tenants (principal, tenant_id) VALUES ('new', 'newborn'); INSERT INTO storm_items (id, tenant_id, note) VALUES ('b', 't-0001', 'x')")

            async def came():
                return (await js.stream_info("CDC_t-0001")).state.last_seq > before
            arrived = await until(came, 30)
            took = time.monotonic() - t
            made = await until(lambda: there("CDC_newborn"))
            await quiet()
            asked = log()[mark:].count("→ stream CDC_t-")
            check(arrived and made and asked == 0, f"B  a new tenant has its streams, {asked} others were asked about; another tenant's change after {took:.2f} s")

            # F, before C: from C on every tenant counts as mapped, and a replay then stops at the unmapped 'soak' tenant
            mark = len(log())
            for i in range(300):
                s.sql(f"INSERT INTO zebridge_user_tenants (principal, tenant_id) VALUES ('one-{i}', 'single-{i:04d}')")
                if not up():
                    break
            made = up() and await until(lambda: there("CDC_single-0299"), 90)
            reloads = log()[mark:].count("catalogue reloaded live")
            if not (made and up()):
                print("\n".join(log().splitlines()[-25:])); pathlib.Path("/tmp/zb_many_tenants_bridge.log").write_text(log())
            check(made and up() and "panic" not in log(), f"F  300 tenants one by one, {reloads} reloads under the fleet monitor: the bridge is up (exit {s.procs['bridge'].poll()})")

            # C
            s.sql(f"INSERT INTO zebridge_user_tenants (principal, tenant_id) SELECT 'everywhere', 't-' || lpad(i::text, 4, '0') FROM generate_series(1, {N}) AS i")

            async def named():
                return "'everywhere' is mapped to" in log()
            said = await until(named)
            before = (await js.stream_info("CDC_t-0001")).state.last_seq
            s.sql("INSERT INTO storm_items (id, tenant_id, note) VALUES ('c', 't-0001', 'x')")
            check(said and await until(came, 30) and up(), f"C  a principal in {N} tenants is named, and changes still flow (exit {s.procs['bridge'].poll()})")

            # D
            mark = len(log())
            s.sql("DELETE FROM zebridge_user_tenants WHERE principal = 'zb_sweeper' AND tenant_id = 't-0002'; DELETE FROM zebridge_user_tenants WHERE principal = 'p-3'")

            async def revoked():
                return "p-3 purged" in log()[mark:]
            check(await until(revoked, 20) and "zb_sweeper" not in log()[mark:], "D  a device's last mapping is a revocation, the sweeper's is nothing")

            # G
            async def readings():
                return sorted([i.config.name async for i in streams() if i.config.name.startswith("READINGS_")])

            async def streams():
                offset = 0
                while page := await js.streams_info(offset=offset):
                    for i in page:
                        yield i
                    offset += len(page)
            none = await readings()
            s.sql("INSERT INTO zebridge_user_tenants (principal, tenant_id) VALUES ('zb_sensors', 't-0005'), ('zb_sensors', 'sensors-only')")
            await until(lambda: there("READINGS_sensors-only"))
            some = await readings()
            await quiet()
            keys = await (await js.key_value("tenants")).keys()
            check(none == ["READINGS__default"] and some == ["READINGS__default", "READINGS_sensors-only", "READINGS_t-0005"] and await there("CDC_sensors-only") and "zb_sensors" not in keys,
                  f"G  readings streams: {none}, then with two tenants declared {some}; no tenant list for zb_sensors")

            # E
            await js.delete_stream("READINGS_t-0005")
            mark = len(log())
            s.procs["nats"].kill()
            s.procs["nats"].wait()
            s.spawn("nats", ["nats-server", "-c", str(tmp / f"{s.name}.conf")], dict(os.environ))
            back = await until(lambda: there("READINGS_t-0005"), 60)
            check(back and up(), f"E  the lost readings stream is back after NATS is (exit {s.procs['bridge'].poll()})")
            await nc.close()
        finally:
            s.stop()
            print("PASS" if not fails else f"FAIL: {fails}")
    return 1 if fails else 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
